# Allocation per job, M7 (task 7.1, part 3)

**Issue:** [#65](https://github.com/sujanto-gaws/KopiQueue/issues/65) · **Tool:** [`bench/KopiQueue.Benchmarks`](../../bench/KopiQueue.Benchmarks/README.md), command `alloc` · **Requirement:** NFR-PERF-05

NFR-PERF-05 asks for a steady-state allocation of less than 2 KB per job executed, excluding user args, tracked with BenchmarkDotNet. This report has the first measurement (part 3), which found it at the line, and the reduction that followed it ([after part 4](#after-part-4), [#236](https://github.com/sujanto-gaws/KopiQueue/pull/236)).

## Setup

- **What's measured:** a started `KopiClient` works no-op jobs from a fake driver. The driver hands out the same rows again and again: a fetch takes rows from the front of a queue of 20,000, and a completion puts them at the back. So no database client is counted, and no rows are built. The driver's own allocations are the arrays it returns, about 16 bytes a job.
- **What's not:** the client isn't the leader, so no maintenance runs. Maintenance costs per second, not per job.
- **Two counts:**
  - **Directly:** the bytes allocated in the whole process (`GC.GetTotalAllocatedBytes`) over 50,000 jobs, after 25,000 to warm up.
  - **BenchmarkDotNet 0.15.8,** with `[MemoryDiagnoser]`, in process. One operation is one job, from calls of 1,000.

  They agree within 3% on every machine. That also shows BenchmarkDotNet counts the client's own threads, not only the benchmark's.
- **What each allocation was:** sampled from the runtime's allocation-tick events, one each time about 100 KB has been allocated, over the same 50,000 jobs.
- **Cases:**
  - **100 and 1,000 workers:** the workers set how many jobs each fetch takes, and so how far a fetch's cost is shared.
  - **Two kinds of args:** a one-field record (`{"n":1}`), and one of about 60 bytes with two strings.
- **Machines:**
  - **CI:** `bench.yml` on [#235](https://github.com/sujanto-gaws/KopiQueue/pull/235) ([run 47988216531](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47988216531)), .NET 10.0.15 on Linux, AMD EPYC 9V74, 4 vCPUs.
  - **Laptop:** .NET 10.0.15 on Windows, AMD Ryzen 7 4800H.

## Against the target

| Bytes a job | CI, directly | CI, BenchmarkDotNet | Laptop, directly | Laptop, BenchmarkDotNet |
|---|---|---|---|---|
| 100 workers, small args | 2,189 | 2,182 | 2,113 | 2,071 |
| 100 workers, 60-byte args | 2,311 | 2,312 | 2,229 | 2,181 |
| 1,000 workers, small args | 2,208 | 2,204 | 2,033 | 2,012 |
| 1,000 workers, 60-byte args | 2,332 | 2,360 | 2,144 | 2,139 |

**At the line, not under it:**
- **With small args:** 2.0–2.2 KB a job.
- **What the args take:** the 60-byte args added 110–160 bytes more. Deserializing the small ones, a record with a constructor, took about 80–190 bytes in the samples.
- **KopiQueue's own share,** without the args: about 1.9–2.1 KB against a target of less than 2 KB.
- **The number of workers barely matters,** so the fetch's cost, shared over each batch, is small.

## Where it goes

From the samples, 100 workers and small args, grouped by cause. Each figure is an estimate from about 1,000 samples, so small entries are rough:

| | CI | Laptop |
|---|---|---|
| **Cancelling and timing out each job:** a `CancellationTokenSource` for the job's own cancel, one for its timeout with the timeout's timer, and one linking those to the client's stop, with their callback registrations (`Producer.Start`, `JobExecutor`) | 900 | 800 |
| **Tasks:** a `Task<Task>` for each job, with its closure, started on the thread pool and unwrapped (`Producer.Start`), and the executor's own `Task<Outcome>` | 450 | 480 |
| **Recording the outcome:** `JobCompletion`, the `JobSetStateParams` written for it, and the arrays of completed jobs | 410 | 350 |
| **The args:** System.Text.Json's state for a record with a constructor | 80 | 190 |
| **Tracking the job:** its `Job<T>`, its entry in the running-jobs dictionary and the dictionaries' arrays, and its `RunningJob` | 270 | 190 |
| Smaller types | 100 | 110 |

- **Cancellation and timeouts are the biggest part,** about 40%. They are where to look first.
- **The worker's own `Task` doesn't appear.** A synchronous worker returns the cached `Task.CompletedTask`. So DQ-1's question, whether `ValueTask` workers would save an allocation that matters, still has the answer "no" (design §13).

Part 4 reduced these: see [after part 4](#after-part-4).

## With the real drivers

The `e2e` steps of the `postgres` and `sqlserver` commands now report the bytes allocated in the process per job. That includes:
- the database client;
- building each row from the database's;
- starting the clients and their pools;
- the step's own count query, sent every 50 ms.

On CI, in the same run:

| | Bytes a job |
|---|---|
| PostgreSQL 17, one client, 1,000 workers, default fetch settings | 3,283 |
| PostgreSQL 17, with `FetchBatchMax` 2,000 or `FetchCooldown` 50 ms | 3,130–3,253 |
| PostgreSQL 17, three clients | 3,118 |
| SQL Server 2019, 2022 and 2025, one client, 200 workers | 5,357–5,427 |
| SQL Server 2019, 2022 and 2025, one client, 1,000 workers | 5,236–5,252 |

- **Npgsql adds about 1 KB a job** to KopiQueue's own.
- **SqlClient adds about 3 KB.** On SQL Server the driver also writes each batch of completions as JSON and reads the fetched rows' JSON columns.

NFR-PERF-05 is stated without the database client, which KopiQueue doesn't control. These figures are here so that a change to a driver shows up.

## After part 4

[#236](https://github.com/sujanto-gaws/KopiQueue/pull/236) changed what each job allocates:

- **One linked token source, not two.** The worker's token comes from a single source linked to the hard stop and the external cancel. The timeout's timer cancels that source itself and records that it fired, so a timeout is still told apart from the other two. Before, the timeout had its own source, linked with the others into a third.
- **No closure for the timer.** The timer gets its state as an argument, with a static callback.
- **No task for an outcome known at once.** The executor's inner methods return `ValueTask<Outcome>`, so a worker that finishes synchronously costs no task.
- **The completion is built once,** instead of being copied to add its timestamp.
- **No closure for the job's task,** which takes the job as its state. It is unwrapped only when a stop waits for it.
- **No dictionary per completed batch.** The completer finds each stored row by binary search, since the drivers return them in ID order. Rows in another order still go through a dictionary.

The same runs as above. On CI the runner had an AMD EPYC 9V45 this time ([run 47995949358](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47995949358)):

| Bytes a job | CI, directly | CI, BenchmarkDotNet | Laptop, directly | Laptop, BenchmarkDotNet |
|---|---|---|---|---|
| 100 workers, small args | 1,401 (was 2,189) | 1,340 (was 2,182) | 1,311 (was 2,113) | 1,291 (was 2,071) |
| 100 workers, 60-byte args | 1,540 (was 2,311) | 1,516 (was 2,312) | 1,434 (was 2,229) | 1,397 (was 2,181) |
| 1,000 workers, small args | 1,449 (was 2,208) | 1,463 (was 2,204) | 1,260 (was 2,033) | 1,223 (was 2,012) |
| 1,000 workers, 60-byte args | 1,581 (was 2,332) | 1,580 (was 2,360) | 1,391 (was 2,144) | 1,319 (was 2,139) |

- **34–39% less:** 1.2–1.5 KB a job with small args, from 2.0–2.2.
- **NFR-PERF-05 is met.** Without the args, which still take about 180 bytes in the samples, KopiQueue's own share is about 1.0–1.3 KB against less than 2 KB.
- **What is left, from the samples, in bytes a job:**

  | | CI | Laptop |
  |---|---|---|
  | Cancelling and timing out: two token sources, the timer, its state and their registrations | 640 | 540 |
  | Recording the outcome | 270 | 270 |
  | The args | 180 | 180 |
  | Tasks | 110 | 90 |
  | Tracking the job: its `Job<T>`, its work unit, its `RunningJob` and its entry in the running set | 210 | 180 |

**With the real drivers,** in the same run, a job takes 690–800 bytes less:

| | Bytes a job |
|---|---|
| PostgreSQL 17, one client, 1,000 workers, default fetch settings | 2,496 (was 3,283) |
| PostgreSQL 17, with `FetchBatchMax` 2,000 or `FetchCooldown` 50 ms | 2,373–2,502 (was 3,130–3,253) |
| PostgreSQL 17, three clients | 2,314 (was 3,118) |
| SQL Server 2019, 2022 and 2025, one client, 200 workers | 4,636–4,669 (was 5,357–5,427) |
| SQL Server 2019, 2022 and 2025, one client, 1,000 workers | 4,528–4,541 (was 5,236–5,252) |

## Not done here

- **Allocation in the leader's maintenance.** It costs per second, not per job.
- **Middleware, OpenTelemetry and event subscribers.** Each adds its own allocations when configured.

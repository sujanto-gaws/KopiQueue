# SQL Server benchmarks, M7 (task 7.1, part 2)

**Issue:** [#65](https://github.com/sujanto-gaws/KopiQueue/issues/65) · **Tool:** [`bench/KopiQueue.Benchmarks`](../../bench/KopiQueue.Benchmarks/README.md), command `sqlserver` · **Requirements:** NFR-PERF-06, NFR-PERF-07 · **Before:** [M5 baseline](sqlserver-m5.md)

NFR-PERF-07 asks for its SQL Server targets to be validated again on CI hardware in M7. This report does that, and adds SQL Server's count for NFR-PERF-06.

## Setup

- **What's measured:** the M5 steps, through the driver's statements and a working `KopiClient`, in a throwaway database with READ_COMMITTED_SNAPSHOT on. Two things are new:
  - **`idle`:** counts every command an idle client sends, from SqlClient's diagnostic events.
  - **The pickup split:** each pickup is also divided into the wait for the client's next fetch and the time from that fetch to the work starting.
- **Runs:** 15 reports, from five runs of `bench.yml` on SQL Server 2019, 2022 and 2025. Each version runs in a service container on a GitHub runner with 4 vCPUs, with the client on the same machine. The runs:
  - the weekly run of 7 December ([47739769113](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47739769113));
  - two runs on [#233](https://github.com/sujanto-gaws/KopiQueue/pull/233) ([47843501363](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47843501363), [47870756811](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47870756811));
  - two runs on [#234](https://github.com/sujanto-gaws/KopiQueue/pull/234), its pull request ([47951229984](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47951229984), attempts 1 and 2).

  Between the weekly run and the others, only the queue refresh and delete-many changed (#229, #226, #219). The steps reported here don't use either.
- **The runners differ.** The reports now name the processor. The last six runs got four different processors:
  - AMD EPYC 7763 (twice);
  - AMD EPYC 9V74;
  - Intel Xeon Platinum 8370C;
  - Intel Xeon Platinum 8573C (twice).

  The same insert plan, with the same logical reads, took 23–49 ms of server CPU per statement, depending on the run.

## Against the targets

| Requirement | Target | CI, 15 reports | |
|---|---|---|---|
| NFR-PERF-07 | An empty poll ≤ 10 logical reads | 4 reads in every report | Met |
| NFR-PERF-07 | End-to-end no-op throughput ≥ 5,000 jobs/s per client | 5,300–9,800 jobs/s with 1,000 workers | Met |
| NFR-PERF-07 | Cross-process pickup p50 ≤ poll interval / 2 + 30 ms | KopiQueue adds 1.4–2.6 ms (p50) after the poll. 100 ms poll: p50 49–62 ms (target 80). 1 s poll: p50 356–629 ms, scattered around 500 by where each job landed in the poll cycle (below) | Met |
| NFR-PERF-07 | Batched insert ≥ 20,000 jobs/s, 1,000 jobs a statement, args of about 60 bytes, `InsertManyFastAsync` | 12,500–35,700 jobs/s over each step's 50 calls, below 20,000 in 6 of 15 reports. At the median call: 19,500–41,200, below in 2 | **Not reliably met:** see below |
| NFR-PERF-06 | Idle: about 1 query a second per queue, plus maintenance | 1 queue: 2.45–2.47 commands a second. 5 queues: 6.45–6.47. Fetches are exactly 1 a second per queue | Met: the rest is a fixed cost per client (below) |

## Batched insert

The sustained rate over each step's 50 calls of 1,000 jobs, and the rate at the median call:

| | Sustained, jobs/s | At the median call | Server CPU per statement |
|---|---|---|---|
| Range over 15 reports | 12,500–35,700 | 19,500–41,200 | 22.7–49.1 ms |
| Below 20,000 | 6 of 15 | 2 of 15 (19,500 and 19,960) | |
| EPYC 7763 runners, the two reports with the processor named | 17,800 and 19,700 | 19,960 and 20,600 | 49.1 and 44.1 ms |

- **The server's CPU sets the rate.** The statement reads the same 22,950 pages in every report, and its plan is the same. Its server CPU per statement varies twofold, and the median call follows it: it took 0–5 ms more than that CPU.
- **Slow calls pull the sustained rate further down.** The p95 call was 38–278 ms against medians of 24–51 ms: the server and the client share the runner's 4 vCPUs with the runner's own work.
- **So on CI, the target holds on the faster processors, and is right at the line on the slower ones.** The M5 baseline's single CI run had 22,200–40,700, and no processor names.

Where the 23–49 ms go (parsing the JSON, the check constraints or the indexes) hasn't been measured yet. That, and any tuning it points to, is part 4 of task 7.1. A table-valued parameter took half the CPU in DQ-6, but the owner kept OPENJSON ([M5 report](sqlserver-m5.md#dq-6-openjson-or-table-valued-parameters)).

## Pickup latency

Another connection inserts one job at a time into a queue that a client polls. The jobs are 0.5–2 intervals apart, and the time is from the insert's commit to the worker starting. The target sits 30 ms above half the interval, because a job arrives at a random point of the poll cycle and waits for the next fetch.

**Why the 1 s poll's median scattered so widely.** With 60 samples, the median of a wait spread evenly over a second has a standard error of about 65 ms, which is more than the target's 30 ms margin. So the medians ranged from 356 to 629 ms, and were above 530 ms in 6 of 15 reports, without anything being slow.

**The split settles it.** The benchmark now times each fetch the client sends (SqlClient's command events), and divides each pickup in two:

| | 100 ms poll | 1 s poll |
|---|---|---|
| Waiting for the next fetch: mean, six reports | 47.9–55.1 ms; 50.6 ms pooled (half the interval: 50) | 468–579 ms; 507 ms pooled (half: 500) |
| From that fetch to the work starting | p50 1.4–2.4 ms, p95 2.0–25.7 ms, max 318 ms | p50 1.5–2.6 ms, p95 1.8–7.0 ms, max 25 ms |

- **The wait for the fetch is the poll interval's.** It averages half the interval, as a timer must.
- **The pickup itself adds about 2 ms.** That covers the fetch, starting the job and handing it to a worker. The slow tail was all on one runner, the EPYC 9V74: p95 26 ms and max 318 ms at 100 ms, max 25 ms at 1 s.
- **So the median is about half the interval plus 2 ms,** well inside the 30 ms the target allows.

At 100 ms, the plain medians show it too: 49–62 ms against 80, with 100 samples each.

## End to end

One client, 50,000 pre-inserted no-op jobs:

- **With 1,000 workers:** 5,300–9,800 jobs/s.
- **With 200 workers:** 1,620–1,970, against a ceiling of 2,000: one fetch of at most 200 jobs every `FetchCooldown` (100 ms).

The PostgreSQL report explains [the same ceiling](postgres-m7.md#throughput-nfr-perf-03): at most `min(MaxWorkers, FetchBatchMax)` jobs per `FetchCooldown` for each queue on each client, which is 10,000 jobs/s with 1,000 workers.

## Idle client (NFR-PERF-06)

One client with nothing to do, after a 10-second warm-up, counted for a minute. It is the only client, so it is also the leader and runs maintenance. The counts were the same, within one, on all three versions in both runs:

| Commands a second | 1 queue | 5 queues |
|---|---|---|
| Fetch, `job_get_available.sql` (one a second per queue: the poll interval) | 1.00 | 5.00 |
| Pause state, `queue_list.sql` (one a second per client, for all its queues) | 0.98 | 0.98 |
| Leader's lease renewal, `leader_attempt_reelect.sql` (every 5 s) | 0.18–0.20 | 0.18–0.22 |
| Scheduler, `job_schedule.sql` (every 5 s) | 0.20 | 0.18–0.20 |
| Other maintenance: the job cleaner, the rescuer, the queue cleaner and the queue refresh | 0.08 | 0.08 |
| **Total** | **2.45–2.47** | **6.45–6.47** |

- **Each queue adds exactly its poll.**
- **The pause-state read is what PostgreSQL's notifications do.** SQL Server has no notifications, so each client reads its queues' pause state every `FetchPollInterval`, in one statement for all its queues (FR-DB-05). It also asks about cancels, but only while it has jobs running.
- **So an idle SQL Server client sends about one statement a second more than a PostgreSQL one** (1.43–1.48 with one queue, in the [PostgreSQL report](postgres-m7.md#idle-client-nfr-perf-06)), whatever its number of queues.

## Not done here

- **The insert's CPU, by part.** That is task 7.1's part 4, as is any tuning that follows.
- **A larger or dedicated server.** NFR-PERF-07's targets are stated without a reference machine. Every number here is from a shared 4-vCPU runner, with the server and the client on the same machine.
- **Azure SQL Database** is task 7.4.

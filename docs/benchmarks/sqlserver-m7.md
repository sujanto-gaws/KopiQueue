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
| NFR-PERF-07 | Batched insert ≥ 20,000 jobs/s, 1,000 jobs a statement, args of about 60 bytes, `InsertManyFastAsync` | Before part 4: 12,500–35,700 jobs/s over each step's 50 calls, below 20,000 in 6 of 15 reports. After it: 23,100–37,800 in 6 reports, on EPYC 7763 runners too | Met after part 4, [below](#after-part-4-bounded-text) |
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

Part 4 measured where the 23–49 ms go, and removed about a third of it: see the next section. A table-valued parameter took half the CPU in DQ-6, but the owner kept OPENJSON ([M5 report](sqlserver-m5.md#dq-6-openjson-or-table-valued-parameters)).

### Where the server's CPU goes

The `insertcost` step, part 4. It captures the driver's own statement and `@jobs` for 1,000 jobs from SqlClient's events, and sends them again, changed one way at a time. The first four variants take turns in blocks of 8 statements, 5 blocks each, and each is reported at its median block. The last two change the table, so they run after, on their own.

Before part 4, the driver's statement, the first run on [#237](https://github.com/sujanto-gaws/KopiQueue/pull/237) ([run 47998118571](https://github.com/sujanto-gaws/KopiQueue/actions/runs/47998118571), one block of 30 statements each), server CPU per statement:

| Variant | 2019, EPYC 9V45 | 2022, Intel | 2025, Intel | Logical reads |
|---|---|---|---|---|
| The driver's statement | 22.6 ms | 29.4 | 29.7 | 23,000 |
| Without `ORDER BY i.ordinal` | 15.1 | 19.5 | 21.0 | 10,700 |
| `kind` and `queue` read as `nvarchar(128)` | 21.7 | 27.6 | 28.9 | 23,000 |
| Parsing the JSON alone | 4.4 | 5.7 | 6.8 | 0 |
| The table's check constraints off | 17.3 | 23.9 | 24.4 | 23,000 |
| And its secondary indexes disabled | 13.3 | 17.0 | 18.6 | 15,900 |

**The `ORDER BY` cost a third of the CPU and half the reads.** It makes ids follow the input, so a batch runs first in, first out, as `COPY` does on PostgreSQL, and the fast path stays equal to the batch path. So it stays. Its sort carried `args`, `metadata` and `tags` as `nvarchar(max)`, and SQL Server writes such large objects to a work table: about 12 logical reads a job.

### After part 4: bounded text

**The change.** A chunk whose args, metadata and tags each fit in 4,000 characters, and whose kind and queue fit in 128, now goes through a variant of the statement. It reads those columns as `nvarchar(4000)` and `nvarchar(128)`, so its sort carries no large object. Any other chunk goes through the statement as before, so nothing is cut short. The insert, the fast insert and the unique insert all have the variant (design §8.1).

Two runs ([48002232585](https://github.com/sujanto-gaws/KopiQueue/actions/runs/48002232585) and [48003459136](https://github.com/sujanto-gaws/KopiQueue/actions/runs/48003459136)), server CPU per statement at the median block:

| Version, processor | Bounded (the driver now) | `nvarchar(max)` (as before) | Less | Without `ORDER BY` | Parse alone | Check constraints off | And indexes disabled |
|---|---|---|---|---|---|---|---|
| 2019, EPYC 7763 | 29.5 ms | 44.4 | 34% | 28.0 | 5.7 | 22.7 | 14.1 |
| 2022, EPYC 9V74 | 28.7 | 38.5 | 25% | 26.5 | 6.1 | 21.9 | 14.2 |
| 2025, EPYC 7763 | 32.7 | 44.7 | 27% | 32.0 | 6.9 | 24.0 | 16.0 |
| 2019, EPYC 9V74 | 21.2 | 30.4 | 30% | 19.5 | 4.4 | 16.6 | 10.8 |
| 2022, EPYC 9V74 | 22.6 | 30.9 | 27% | 21.0 | 4.7 | 17.3 | 11.2 |
| 2025, Intel | 21.2 | 29.4 | 28% | 19.8 | 4.8 | 16.9 | 11.1 |

- **25–34% less CPU,** and 10,700 logical reads instead of 23,000. The `ORDER BY` now costs 0.7–2.2 ms.
- **The insert rate, `InsertManyFastAsync`,** sustained over 50 calls: 27,400, 28,000 and 23,100 jobs/s in the first run, 36,900, 35,400 and 37,800 in the second. Every report is above 20,000, including the two on EPYC 7763 runners, which were at the line before. Rates on shared runners swing widely, so CPU per statement is the steadier comparison: one run on this branch before the change had 11,800 jobs/s on SQL Server 2019.
- **What's left is spread out.** Of 21–33 ms: the check constraints, mostly the three `ISJSON` checks, take 4–9 ms. The fetch and kind indexes take 6–9 ms. The clustered index, the sort and the parse take the remaining 11–16 ms, of which the parse is 4–7. Nothing stands out the way the sort did.
- **Not done:** turning every check constraint off saved 20–27% more. Most of that is likely the three `ISJSON` checks, the only ones that parse anything, but they weren't measured apart from the others. The two indexes were measured together, and the fetch index is needed, so the kind index's own share is unknown. Dropping either is a schema change that gives something up: the checks guard rows written by other tools. So they're left for the owner to weigh, not made here.
- **Done later (task 7.8):** SQL Server's schema version 2 drops the `ISJSON` checks, by the owner's decision. See [After the JSON checks](#after-the-json-checks).

### After the JSON checks

Task 7.8 drops the `ISJSON` checks in schema version 2 (owner's decision, 2026-12-13). The benchmark ran twice on the branch and on `main` at the same time: [49085770885](https://github.com/sujanto-gaws/KopiQueue/actions/runs/49085770885) and [49085773969](https://github.com/sujanto-gaws/KopiQueue/actions/runs/49085773969), then [49086579195](https://github.com/sujanto-gaws/KopiQueue/actions/runs/49086579195) and [49086582193](https://github.com/sujanto-gaws/KopiQueue/actions/runs/49086582193). Server CPU per statement at the median block, the driver's statement against the same with the check constraints off:

| Version | Checks on `main` cost, first and second run | Checks left on the branch cost |
|---|---|---|
| 2019 | 16.3 ms against 13.1: 20%; 29.5 against 22.7: 23% | 16.5 against 15.8: 4%; 23.1 against 21.6: 6% |
| 2022 | 29.8 against 22.1: 26%; 20.6 against 16.4: 20% | 14.2 against 13.3: 6%; 25.2 against 22.9: 9% |
| 2025 | 25.4 against 18.1: 29%; 16.5 against 13.0: 21% | 19.6 against 18.2: 7%; 19.7 against 18.1: 8% |

- **The `ISJSON` checks were most of the checks' cost.** All the checks cost 20–29% of the statement; the checks left cost 4–9%.
- **2025, the same processor in both runs (EPYC 9V74):** the driver's statement took 19.6 ms instead of 25.4, 23% less. The variants that the change can't affect cost the same in both runs, so the two machines compare: checks off 18.2 and 18.1 ms, parsing alone 4.7 and 4.7, without the secondary indexes 11.5 and 11.6.
- **The second run of the branch** got the same processor for 2025, and took 19.7 ms. Its other runs, and all of the second pair, ran on different processors from their counterpart, so only the shares within each run compare.
- **The fast insert's own section** showed the same CPU per statement on 2025 in both runs, 23.3 ms, and 17,617 jobs/s on the branch. That section times a single run of 50 calls, and the branch's run was disturbed: its median call took 42.7 ms against 27.2 on `main`. The cost section alternates its variants block by block, so it's the one to compare. In the second run, the branch's fast insert reached 23,162, 25,801 and 35,216 jobs/s on 2019, 2022 and 2025, all above NFR-PERF-07's 20,000.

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

- **A larger or dedicated server.** NFR-PERF-07's targets are stated without a reference machine. Every number here is from a shared 4-vCPU runner, with the server and the client on the same machine.
- **Azure SQL Database** is task 7.4.

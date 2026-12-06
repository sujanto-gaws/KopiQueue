# SQL Server: page latches on the job table's indexes (#223)

**Issue:** [#223](https://github.com/sujanto-gaws/KopiQueue/issues/223) · **Tool:** [`bench/KopiQueue.Benchmarks`](../../bench/KopiQueue.Benchmarks/README.md), step `tempdb` · **Design:** §4.4, "Shards of the running and finalised indexes"

## What was wrong

After #219, sessions no longer waited on tempdb, but fetch-and-complete throughput still didn't grow with the number of sessions. Most sessions waited on page latches in the job's own database. The benchmark now names the index and level of each page a session waits on, read when the page is sampled. Over 15 s runs at 32 and 64 producers, on SQL Server 2019 and 2025, the sampled waits fell on these indexes:

| Index | Key | Share of samples, 32 producers | 64 producers |
|---|---|---|---|
| `job_running_idx` | `(attempted_at) WHERE state = 'running'` | 53–54% | 52–53% |
| `job_finalized_idx` | `(state, finalized_at) WHERE finalized_at IS NOT NULL` | 36–38% | 40–42% |
| `job_fetch_idx`, `job_pk` and others | | 7–9% | 4–5% |

Both are indexes that every job adds to at one end. A fetch adds the jobs it takes to the running index, at `attempted_at` = now, and a completion removes them and adds them to the finalised index, at `finalized_at` = now. So every fetch and every completion wrote to the last leaf page of each, and to its parent when the page split. The waits were exclusive latches on those leaves, and both kinds on the parents (level 1). At 32 and 64 producers, SQL Server used about 6 of the 16 processors: the sessions queued on a few pages.

## What was tried

Single runs on the development laptop, from the benchmark with the experiment applied to its database (the job cleaner's statement changed to match where needed). Throughput varies between runs by up to about 20%, sometimes more.

| Change | Result |
|---|---|
| `OPTIMIZE_FOR_SEQUENTIAL_KEY = ON` on both indexes (SQL Server 2019 and later) | Page-latch wait time fell by more than half at 64 producers, but throughput didn't change: the waits moved to `BTREE_INSERT_FLOW_CONTROL`, the option's own queue |
| Dropping the running index (a bound, not a fix: the rescuer needs it) | About 25% more at 64 producers. Completion's waits moved to the finalised index |
| Dropping both indexes, cleaner off (a bound) | The fetch became the limit, and got slower with more producers |
| Both keys led by `shard = id % 8` | 5,887 / 7,052 / 5,615 jobs/s at 8 / 32 / 64 producers, against about 3,400–4,700 for the baseline. The finalised index's waits went, the running index's didn't: only about 1,600 jobs run at once, one page per shard, and each fetch's 25 jobs fell in all 8 shards |
| Both keys led by `shard = (id / 64) % 8` | 5,594 / 6,581 / 6,641 jobs/s. A fetch takes jobs inserted together, mostly with consecutive IDs, so its jobs fall in one or two shards, and it writes to one or two ends |

The last one is version 2 of the SQL Server main line: `shard` is a computed, non-persisted column, leading both keys. The rescuer and the job cleaner seek each of the 8 shards and merge the results, oldest first as before.

## Setup

- **Servers:** SQL Server 2019 Developer (15.0.2210.4) and SQL Server 2025 Standard Developer (17.0.1000.7), on the development laptop with 16 logical processors. The client ran on the same machine.
- **Database:** a throwaway one with READ_COMMITTED_SNAPSHOT on, with 200,000 completed jobs as history at the start.
- **Load:** the `tempdb` step of #219, changed for this issue. 8, 32 and 64 producers fetch 25 jobs and complete them, in a loop, for 15 s; a producer whose fetch finds nothing waits 50 ms. Each run now starts with 100,000 jobs waiting, so the producers never run out: with the 20,000 of #219, a faster version emptied the queue, and the single inserter, not the statements, set the rate. Beside them, as in #219: one session inserting 1,000 jobs at a time, and loops running the scheduler, the job cleaner (retention 1 µs), unique inserts and queue refreshes. The figures are not comparable with #219's.
- **Measurements:** each call's time, the server's waits and CPU (`sys.dm_os_wait_stats`, `sys.dm_os_schedulers`), the jobs the cleaner deleted, and the sessions waiting on page latches, with each page's index. Naming the index makes the sampler slower, so it samples less often than every 20 ms: compare samples between indexes, and totals between runs by the server's wait times.
- **Runs:** before (main with the benchmark changes) and after (version 2), alternating, three of each per server.

## Results

**Throughput**, jobs fetched and completed per second, three runs each:

| | Before | After |
|---|---|---|
| 2019, 8 producers | 3,476; 4,428; 3,816 | 5,381; 6,038; 4,357 |
| 2019, 32 producers | 4,512; 4,594; 4,468 | 7,458; 7,247; 6,864 |
| 2019, 64 producers | 4,505; 4,429; 4,382 | 6,967; 7,129; 6,632 |
| 2025, 8 producers | 4,489; 6,026; 4,924 | 6,677; 6,322; 5,608 |
| 2025, 32 producers | 4,050; 4,289; 4,298 | 6,512; 6,621; 6,379 |
| 2025, 64 producers | 4,231; 4,277; 4,393 | 7,196; 6,495; 7,690 |

At 32 and 64 producers, throughput rose by about 55–65%, on both servers. SQL Server's CPU rose with it, from about 6 processors busy to about 8–9.

**Call times** at 64 producers, median / 95th percentile in ms, ranges over the three runs:

| | 2019 before | 2019 after | 2025 before | 2025 after |
|---|---|---|---|---|
| Fetch 25 | 185–205 / 333–346 | 163–172 / 341–394 | 200–204 / 330–354 | 146–179 / 307–392 |
| Complete 25 | 165–184 / 277–280 | 32–36 / 135–148 | 177–189 / 270–289 | 35–40 / 141–151 |

Completion takes a fifth of the time at the median. At 32 producers it went from 72–97 ms to 9–11 ms.

**Where sessions wait now.** The running and finalised indexes' share of the sampled waits fell from about 90% to 12–24%, nearly all of it on the running index, which stays small. The rest moved to the fetch: the first leaf pages of the fetch index (34–58%), which every producer of the queue reads and changes, and the clustered index's pages above the jobs being fetched, mostly at level 1 (28–44%). The server's total page-latch wait time at 64 producers fell only a little (857,000–894,000 ms per run before, 788,000–818,000 after): the sessions that waited at the two indexes' ends now wait at the head of the queue. That is a limit of one queue, not of the table: each queue has its own head.

## The job cleaner and the rescuer

**Their statements** seek each of the 8 shards, so they read more of their index. Measured without load, on 2019, in a table with 220,000 finished jobs due and 20,000 stuck running ones, six calls each, the first left out:

| | Version 1 | Version 2 |
|---|---|---|
| Cleaner, deleting 1,000 | 27,200 logical reads, 58–74 ms | 29,500 logical reads, 69–79 ms |
| Rescuer, listing 1,000 | 3,200 logical reads, 31–36 ms | 3,260 logical reads, 34–46 ms |

The rescuer reads only the index in each shard, then the final 1,000 rows. The cleaner's delete costs more than its reads: SQL Server can't maintain an index keyed on a non-persisted computed column inside the clustered delete, so it deletes from the two sharded indexes in separate steps, with spools.

**Under the load**, the cleaner (one session, retention 1 µs) deleted, per second:

| | Before | After |
|---|---|---|
| 2019, 8 producers, draining the 200,000 of history | 16,996 | 16,934 |
| 2019, 32 / 64 producers | 4,415 / 4,285, keeping up | 7,085 / 5,609 |
| 2025, 8 producers, draining | 18,104 | 11,393 |
| 2025, 32 / 64 producers | 4,245 / 4,287, keeping up | 7,136 / 7,330 |

After the change, the cleaner kept up at 32 producers on 2019. At 64 producers on 2019 it fell 15,000 jobs behind in 15 s. On 2025 it hadn't finished the history when the 32- and 64-producer runs started, and at 64 producers that backlog grew. Before, completions at 32 and 64 producers never came faster than about 4,600 jobs/s, so the cleaner wasn't tested at these rates. Deleting 5,600–7,300 jobs/s is about 480–630 million a day: a deployment that sustains more than that would see finished jobs build up while it lasts.

## A measured option: persisting the shard

With `shard` persisted, SQL Server maintains both indexes inside the clustered delete again (checked on the cleaner's plan). One run per server:

| | 8 producers | 32 | 64 | Cleaner, per second (8 / 32 / 64) |
|---|---|---|---|---|
| 2019 | 5,205 | 7,887 | 8,227 | 16,464 / 9,394 / 7,454 |
| 2025 | 5,554 | 6,931 | 8,262 | 13,782 / 8,967 / 7,993 |

In these single runs, that is about 5–25% more than the non-persisted column's runs at 32 and 64 producers, and a faster cleaner. But the migration then writes every row. On a table of 1,000,000 jobs (950,000 finished) on 2019, version 2 took:

| | Time | Log written | Blocks |
|---|---|---|---|
| Computed, not persisted (as built) | 3.5 s | about 35 MB | writes to the job table, while the two indexes are built |
| Persisted | 9.1 s | about 237 MB | every access to the job table, while every row is rewritten |

Version 2 keeps the lighter migration. Persisting the column can follow as a version of its own if the owner wants it.

## Upgrading

Statements of earlier KopiQueue versions name the old keys in `FORCESEEK` hints, which SQL Server refuses to compile against the new ones (error 362). So once version 2 is applied, earlier clients still fetch, complete and insert, but their rescuer and job cleaner fail. Upgrade every client, or migrate down to version 1 first, which puts the old indexes back.

## Checks

- **Oldest first across shards:** `SqlServerMaintenanceTests` fills all 8 shards with shuffled times and checks that the rescuer and the cleaner take the oldest jobs, not the oldest of one shard. It fails if the rescuer reads one shard only.
- **Down to version 1:** `SqlServerMainLineTests` checks that the down migration puts back version 1's indexes and columns and keeps the jobs, and that the shard is the block of 64 IDs modulo 8.
- **Plans:** `SqlServerPlanShapeTests` passes on 2019 and 2025: every statement seeks the job table, and no lock escalates.

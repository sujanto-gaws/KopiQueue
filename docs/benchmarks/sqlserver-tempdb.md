# SQL Server: tempdb and table variables (#219)

**Issue:** [#219](https://github.com/sujanto-gaws/KopiQueue/issues/219) · **Tool:** [`bench/KopiQueue.Benchmarks`](../../bench/KopiQueue.Benchmarks/README.md), step `tempdb` · **Design:** §8.1 rule 6

## What was wrong

Seven of the driver's SQL Server statements declared table variables. The driver sends parameterised batches, not stored procedures, and SQL Server caches temporary objects only for stored procedures, triggers and functions. So each run created a table in tempdb and dropped it again. This applied even when the `DECLARE` sat in an `IF` branch that didn't run: on SQL Server 2019 and 2025, 100 runs of such a batch created 100 temporary tables. Concurrent creations contend on tempdb's system pages. While investigating #195, a watchdog saw the scheduler waiting on `PAGELATCH_EX` on tempdb page 2:1:116.

None does now:

| Statement | Table variables | Now |
|---|---|---|
| Storing results (`job_set_state_if_running_many.sql`) | `@changed` | Returns the changed rows only. The executor reads the given jobs that didn't change (`job_get_by_id_many.sql`), only when there are any |
| Scheduler (`job_schedule.sql`) | `@due`, `@conflicting` | The locked due rows and the conflicts are kept in `nvarchar(max)` variables (`FOR JSON`), and the entering keys in one string (`STRING_AGG`) |
| Job cleaner (`job_delete_finalized.sql`) | `@expired` | Finds and deletes in one statement, with the found ids in a derived table |
| Queue refresh (`queue_create_or_set_updated_at_many.sql`) | `@names_table` | Reads `@names` with `OPENJSON` in each statement. The executor sends the names in ordinal order, so clients still lock shared queues in the same order |
| Unique-key locks (`job_unique_lock.sql`) | `@unique_keys` | The sorted keys are kept in one string (`STRING_AGG`) |
| Unique insert (`job_insert_unique.sql`) | `@holders` | One read of the unique index splits the batch into the jobs to insert and the holders' ids, both kept as JSON arrays |
| Delete-many, an admin call (`job_delete_many.sql`) | `@matched` | The found ids are kept in an `nvarchar(max)` variable (`FOR JSON`) and joined back with `OPENJSON` (#232) |

A unit test checks that no statement declares a table variable or uses a temporary table. Delete-many changed last, and the load below doesn't run it; it was measured on its own (see Other checks).

## Setup

- **Servers:** SQL Server 2019 Developer (15.0.2210.4) and SQL Server 2025 Standard Developer (17.0.1000.7), on the development laptop with 16 logical processors. The client ran on the same machine. Memory-optimised tempdb metadata was off; tempdb had 8 data files.
- **Database:** a throwaway one with READ_COMMITTED_SNAPSHOT on.
- **Load:** see the [README](../../bench/KopiQueue.Benchmarks/README.md). 8, 32 and 64 producers fetch 25 jobs and complete them, in a loop, for 15 s. Beside them, one session inserts 1,000 jobs at a time, a fifth of them due scheduled jobs. One loop each runs the scheduler, the job cleaner and unique inserts of 10 jobs without pauses. Another refreshes the queues every 100 ms.
- **Measurements:**
  - Each call's time, as the client sees it.
  - The server's count of temporary tables created (`Temp Tables Creation Rate` in `sys.dm_os_performance_counters`, a running total).
  - The sessions seen waiting on a page latch, sampled every 20 ms from `sys.dm_os_waiting_tasks`, split by database.
- **Runs:** before (main with the benchmark step) and after (this change), alternating, two of each per server. The numbers vary between runs by up to about 20%.

## Results

**Temporary tables and tempdb latches.** Totals per 15 s run:

| | Temporary tables created, before | After | Sessions seen waiting on a tempdb page latch, before | After |
|---|---|---|---|---|
| 2019, 8 producers | 7,170; 7,278 | 0; 0 | 667; 482 | 0; 0 |
| 2019, 32 producers | 8,806; 7,607 | 0; 0 | 1,270; 1,289 | 0; 0 |
| 2019, 64 producers | 6,889; 6,331 | 0; 0 | 3,351; 3,442 | 0; 0 |
| 2025, 8 producers | 7,330; 8,521 | 0; 0 | 675; 441 | 0; 0 |
| 2025, 32 producers | 7,867; 7,743 | 0; 0 | 1,701; 1,681 | 0; 0 |
| 2025, 64 producers | 6,446; 6,750 | 0; 0 | 3,186; 3,001 | 0; 0 |

Before, the pages waited on most were 2:1:116 (as in #219), 2:9:11 and 2:9:345 on 2019, and 2:1:16, 2:1:116 and 2:1:189 on 2025.

**Call times** of the statements that changed, median and 95th percentile in ms (two runs: before → after):

| Statement | 2019, 8 | 2019, 32 | 2019, 64 | 2025, 8 | 2025, 32 | 2025, 64 |
|---|---|---|---|---|---|---|
| Scheduler | 7 / 51–58 → 3 / 9–14 | 7–9 / 39–71 → 3–4 / 9–10 | 9 / 57–97 → 3–4 / 14 | 6–8 / 29–35 → 2–3 / 8–13 | 7 / 48–51 → 3 / 7–10 | 8 / 64–74 → 3 / 12–13 |
| Unique insert, 10 jobs | 9 / 34–40 → 4 / 17–25 | 9–10 / 33–37 → 4 / 12–15 | 10 / 55–65 → 4 / 15–16 | 8–9 / 34 → 4–5 / 17–19 | 9–10 / 42–52 → 4 / 12–13 | 9 / 65–67 → 4–5 / 17 |
| Queue refresh | 6–9 / 36–38 → 2–3 / 8–9 | 7–8 / 44–46 → 2 / 7–9 | 11 / 89–97 → 2 / 9–10 | 5 / 26–35 → 2 / 8 | 7 / 55–57 → 2 / 6–8 | 13 / 104–114 → 2 / 8–11 |
| Job cleaner, 1,000 jobs | 35–41 / 73–120 → 28–36 / 69–81 | 9–11 / 53–66 → 5–7 / 34–42 | 15–19 / 120–157 → 5–10 / 48–109 | 30–37 / 59–79 → 30–40 / 61–180 | 8–12 / 61–72 → 4–6 / 24–78 | 10–15 / 113–117 → 6 / 49–92 |
| Storing 25 results | 13–17 / 49–60 → 6–9 / 30–60 | 67–83 / 140–160 → 73–75 / 150–158 | 181–184 / 305–313 → 163–164 / 252–279 | 9–18 / 30–73 → 5–6 / 27–35 | 82–93 / 167–176 → 69–82 / 145–151 | 197–198 / 314–344 → 165–185 / 293–310 |

The scheduler, unique insert and queue refresh take half the time or less at the median. At the 95th percentile they take between half (unique insert, 8 producers) and a tenth (queue refresh, 64 producers). Their loops, which don't pause, ran 2–4 times as many calls. Storing results gained most with few producers. With many, its time is dominated by the job table's own page latches (below).

**Throughput was unchanged**, within the runs' noise. Jobs fetched and completed per second, before → after:

| | 8 producers | 32 | 64 |
|---|---|---|---|
| 2019 | 4,094; 4,457 → 3,856; 5,579 | 5,238; 4,812 → 4,754; 4,484 | 4,920; 4,828 → 4,644; 4,675 |
| 2025 | 3,459; 5,715 → 5,276; 5,456 | 4,380; 4,349 → 4,573; 4,521 | 4,243; 4,349 → 4,630; 4,150 |

Under this load, most latch waits were never in tempdb. Before the change, the benchmark's database had 850–1,700 samples at 8 producers and 23,000–24,200 at 64, against tempdb's 440–3,400. Those pages are the job table's and its indexes', which the fetch and the completer both update. They stayed about the same after the change: 1,200–2,000 at 8 producers, 25,600–26,500 at 64. A fetch took a little longer after the change (for example 145–147 → 180–190 ms at the median with 64 producers on 2019). The maintenance loops finished more passes, so they put more load on the job table. A fetch has no table variable.

## Other checks

- **Unique insert with every key held.** Re-inserting 1,000 unique jobs whose keys were all held, on 2019, median of 10 calls: 75–91 ms before, 60–66 ms after. Inserting 1,000 new unique jobs: 119–141 ms before, 117–129 ms after. A first version that skipped held keys with `NOT IN (SELECT … FROM OPENJSON(@holders))` took 815 ms with every key held: the plan parsed the holders' JSON again for each job. It was replaced before the measurements above.
- **Delete-many** (#232). The statement before and after, alternating, in CI's SQL Server 2019 (15.0.4510.2), 2022 (16.0.4315.2) and 2025 (17.0.5065.9) jobs. Each run deleted the jobs of one kind from a table of about 7,000 and was rolled back. 35 runs of each per size, in each of the job's two test runs (.NET 10 and 11), measured on a server busy with the rest of the suite:

  | | tempdb user-object pages per run | Median, 10 jobs | Median, 1,000 jobs |
  |---|---|---|---|
  | Before | 8, every run: the table variable | 22–72 ms | 81–176 ms |
  | After | **0** | 22–85 ms | 76–175 ms |

  The times are the same within the noise of a shared server; the p95s overlap too. Both versions also allocate tempdb *internal* pages at 1,000 jobs (24–32 per run before, 24 after): work space for the statement, not a table created and dropped.
- **Plans.** `SqlServerPlanShapeTests` passes on 2019 and 2025: every new statement seeks the job table at 10 and 1,000 rows, on a large table and on a small one, and no lock escalates.

## Not done

- **The server setting.** `ALTER SERVER CONFIGURATION SET MEMORY_OPTIMIZED TEMPDB_METADATA = ON` (SQL Server 2019 and later, needs a restart) wasn't measured: it changes the server, and with no tempdb objects left on the hot path, it doesn't matter to KopiQueue any more.
- **The job table's own page latches.** These are what limit throughput under this load, on every version. They need their own look.

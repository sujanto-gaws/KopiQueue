# KopiQueue benchmarks

Macro benchmarks against a real database: what a job costs the server, and how fast KopiQueue goes end to end. And
a BenchmarkDotNet benchmark of what KopiQueue allocates per job, which needs no database. They are the measurements
behind the performance requirements (NFR-PERF-*) and the reports in `docs/benchmarks/`.

## Allocation per job

```sh
dotnet run --project bench/KopiQueue.Benchmarks -c Release -- alloc > report.md
```

NFR-PERF-05: what a client allocates for each job it executes, at steady state. The client works no-op jobs from a
fake driver that hands out the same rows again and again, so no database client is counted. It isn't the leader, so
no maintenance runs. With 100 and with 1,000 workers, and with args of one field and of about 60 bytes, it reports:

- **the bytes allocated in the whole process per job,** counted directly with `GC.GetTotalAllocatedBytes`;
- **which types they were,** sampled from the runtime's allocation-tick events;
- **the same count from BenchmarkDotNet's `[MemoryDiagnoser]`,** run in process. Its progress goes to standard error.

`--quick` takes a fifth of the jobs and fewer iterations. A full run takes about seven minutes. BenchmarkDotNet writes its files to `BenchmarkDotNet.Artifacts`
in the current directory.

The `e2e` steps of the `postgres` and `sqlserver` commands also report the bytes allocated per job with a real driver,
including the database client's share.

## PostgreSQL

```sh
export KOPI_BENCH_PG="Host=localhost;Username=postgres;Password=...;Database=kopi_test"  # or KOPI_TEST_PG
dotnet run --project bench/KopiQueue.Benchmarks -c Release -- postgres > report.md
```

It creates a schema named `kopi_bench_<UTC time>` in that database, migrates it, measures, and drops it. It creates no
database, so it can share the test database. A full run takes about six minutes on a GitHub runner.

Options: `--only insert,e2e,latency,idle`, `--quick` and `--keep`, as for SQL Server (`--keep` keeps the schema).

| Step | What it measures |
|------|------------------|
| `insert` | NFR-PERF-01: `InsertAsync` in an open transaction, against hand-written inserts of the same row with and without `pg_notify`, the driver's statement alone, and `InsertAsync` on a pool with `Max Auto Prepare`; and the round trips per call, counted from Npgsql's command activities. NFR-PERF-02: `InsertManyFastAsync` (binary `COPY`) in calls of 1,000 and 10,000 jobs with args of about 60 bytes, then by layer: the client, the driver alone, a hand-written `COPY`, and that `COPY` into copies of the job table without its GIN indexes and without any index |
| `e2e` | NFR-PERF-03: one client working 100,000 pre-inserted no-op jobs with the default fetch settings, then with each of the two settings that cap one queue's rate (`FetchBatchMax`, `FetchCooldown`) raised; then three clients, each with its own pool, as three processes would have |
| `latency` | NFR-PERF-04: pickup latency on an idle queue through LISTEN/NOTIFY, and polling only every 100 ms and every 1 s, for jobs another client inserts |
| `idle` | NFR-PERF-06: every statement a started client sends with nothing to do, with 1 and with 5 queues, for a minute |

The PostgreSQL steps measure from the client. They don't read `pg_stat_statements`, which a server may not have.

## SQL Server

```sh
export KOPI_BENCH_MSSQL="Server=localhost;Integrated Security=true;TrustServerCertificate=true"  # or KOPI_TEST_MSSQL
dotnet run --project bench/KopiQueue.Benchmarks -c Release -- sqlserver > report.md
```

It creates a database named `kopi_bench_<UTC time>` on that server, migrates it, measures, and drops it. The login
needs `CREATE DATABASE` and `VIEW SERVER STATE`, for the plan-cache statistics. A full run takes about six minutes on a GitHub runner.

Options:

- `--only fetch,insert,e2e,dq6,dq7,latency,idle,tempdb,insertcost`: run only those steps.
- `--quick`: a tenth of the rows and repetitions, for a smoke run.
- `--rcsi off`: READ_COMMITTED_SNAPSHOT off. It is on by default, as on Azure SQL Database.
- `--keep`: keep the database, to look at it afterwards. Drop it yourself.

The steps:

| Step | What it measures |
|------|------------------|
| `fetch` | An empty poll, then fetching 25 jobs at a time from a busy queue and completing them, through the driver |
| `insert` | `JobInsertFastAsync` and `JobInsertManyAsync`, 1,000 jobs a call, args of about 60 bytes (NFR-PERF-07) |
| `e2e` | One client working 50,000 pre-inserted no-op jobs, with 200 and with 1,000 workers |
| `dq6` | Design question 6: the driver's OPENJSON insert against the same insert fed by a table-valued parameter |
| `dq7` | Design question 7: `state` as `varchar(16)` or `tinyint`, on two tables that differ only in that column |
| `latency` | Pickup latency of a client polling every 100 ms and every 1 s, for jobs another connection inserts |
| `idle` | NFR-PERF-06: every command a started client sends with nothing to do, with 1 and with 5 queues, for a minute, counted from SqlClient's diagnostic events |
| `insertcost` | Where the batched insert's server CPU goes: the driver's own command and `@jobs`, captured from SqlClient's events, sent again as they are, with every text column read as `nvarchar(max)` as before task 7.1 part 4, without the `ORDER BY`, as a parse of the JSON alone, and with the job table's check constraints off and then also its secondary indexes disabled. The first four take turns in blocks; each is reported at its median block. It runs last and puts the table back |
| `tempdb` | 8, 32 and 64 sessions fetching and completing jobs at once, from a backlog of 100,000, beside the scheduler, the job cleaner, unique inserts and queue refreshes: each call's time, the temporary tables the server created, the sessions waiting on page latches in tempdb and in the database, by index (#219, #223), how many jobs the cleaner deleted and how many finished jobs it left, the server's longest waits and its CPU, and the statements that read the most. Needs `VIEW SERVER STATE` and SQL Server 2019 or later |

Server costs come from the plan cache (`sys.dm_exec_query_stats`), as deltas over each step: logical reads and CPU per
execution, reads per job, and the plan's operators. During the end-to-end runs, statements recompile as the table
changes and evicted entries take their counts with them, so those tables show where the work goes rather than exact
totals. The fetch and insert steps don't have that problem.

The numbers depend on the machine. Compare runs on the same one, and read the server version and settings at the top
of each report.

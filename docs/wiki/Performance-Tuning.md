The defaults suit most apps. This page is for when they don't: it says what to measure, then which setting changes what. Change one thing at a time, and measure again.

Real jobs are almost always limited by what the worker does, not by KopiQueue. In the benchmarks, one client worked about 9,900 no-op jobs a second on PostgreSQL with the default settings.

## Measure first

| Question | Look at |
|---|---|
| How long do jobs wait? | `kopi.job.queue_latency`, by `queue` and `kind` |
| How long do they run? | `kopi.job.duration`, by `kind` and `outcome` |
| Are the workers all busy? | `kopi.workers.active` against the queue's `MaxWorkers` |
| Are results being saved? | `kopi.completions.oldest_age`, normally well under a second |
| Is maintenance keeping up? | `kopi.maintenance.duration`, by `service` |

[Metrics](Observability#metrics) describes each one. Then pick the section that matches:

| What you see | Section |
|---|---|
| Jobs wait, and every worker is busy | [More jobs at once](#more-jobs-at-once) |
| Jobs wait, and workers are free | [Starting jobs sooner](#starting-jobs-sooner) |
| Inserting is slow | [Faster inserts](#faster-inserts) |
| The database is busy when the queue is idle | [Less load when idle](#less-load-when-idle) |
| Queries get slower over time | [The job table](#the-job-table) |

## More jobs at once

- **Raise `MaxWorkers`** for the queue. It's the number of jobs that one instance runs at once from that queue, from 1 to 10,000. Work that waits on I/O can use far more workers than the machine has cores. CPU-bound work can't.
- **Add instances.** Each one brings its own `MaxWorkers`.
- **Count the connections first.** If each job uses a database connection, 50 workers can use 50 at once, on every instance. Your pool and the server's limit both have to allow it. See [Capacity](Running-in-Production#capacity).
- **Give slow kinds their own queue.** A queue's workers are shared by all its kinds, so one slow kind can fill them and keep quick jobs waiting. A queue of its own, with its own `MaxWorkers`, also caps how much of the database that kind can use.
- **Check the database before adding workers.** If its CPU or I/O is at its limit, more workers make everything slower.

## Starting jobs sooner

How long a job waits before a free worker takes it depends on how the client finds out about it.

| Setting | Default | Effect of lowering it |
|---|---|---|
| `FetchPollInterval` | 1 second | Polled jobs start sooner. More queries when idle |
| `FetchCooldown` | 100 ms | Less wait between two fetches from a queue. More, smaller fetches under load |
| `SchedulerInterval` | 5 seconds | Scheduled jobs and retries become available sooner. More work for the leader |

- **On PostgreSQL, keep notifications on.** A commit wakes the clients, so the poll interval only matters when a notification is missed. With `PollOnly`, every job from another process waits for a poll. See [How quickly jobs start](PostgreSQL#how-quickly-jobs-start).
- **On SQL Server, clients always poll.** Lower `FetchPollInterval` for the queues that need it: 100 ms is fine. A job inserted by the same client outside a transaction starts straight away, and so does one inserted in an EF Core transaction with the [commit interceptor](Inserting-Jobs#start-jobs-sooner-after-a-commit). See [How quickly jobs start](SQL-Server-and-Azure-SQL#how-quickly-jobs-start).
- **Set them for one queue** rather than the whole client, where only some jobs are urgent. See [Fetch settings for one queue](Queues-and-Configuration#fetch-settings-for-one-queue).
- **Priorities aren't a speed setting.** A steady supply of priority 1 jobs keeps a queue's other jobs waiting. For jobs that must not wait behind others, use a separate queue.

## Throughput of one queue

One queue on one instance starts at most `FetchBatchMax` jobs per `FetchCooldown`: 10,000 a second with the defaults, and only if `MaxWorkers` is at least `FetchBatchMax`. For more:

- **Shorten the queue's `FetchCooldown`**, or
- **Raise `FetchBatchMax` and `MaxWorkers` together**, or
- **Run more instances.**

In the [PostgreSQL benchmarks](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/postgres-m7.md#throughput-nfr-perf-03), one client reached about 19,000 no-op jobs a second with `FetchCooldown` at 50 ms and 2,000 workers.

**Keep `CompleterMode` at `Batch`.** It saves results with the fewest writes. `Async` writes each result separately, and `Inline` is mainly for tests.

## Faster inserts

- **Insert many jobs in one call.** `InsertManyAsync` returns every job. `InsertManyFastAsync` returns only a count and is faster, but doesn't support unique jobs. See [Bulk inserts](Inserting-Jobs#bulk-inserts).
- **PostgreSQL: let Npgsql prepare statements** if you insert jobs one at a time. `Max Auto Prepare=20` in the connection string took an insert in a transaction from 0.6–0.9 ms to 0.4–0.5 ms in the benchmarks. See [Performance](PostgreSQL#performance).
- **SQL Server:** `InsertManyFastAsync` sends batches of up to 1,000 jobs, and the server's CPU sets its speed. See [Bulk inserts](SQL-Server-and-Azure-SQL#bulk-inserts).
- **Keep args small.** Store an ID, not the entity. The args are stored with the job, and read and deserialised for every attempt.
- **Unique jobs cost more** than plain ones, and two transactions that insert the same key wait for each other. Use them where you need them. See [Limits](Unique-Jobs#limits).
- **Keep transactions that insert jobs short**, as you would any transaction.

## Less load when idle

- **PostgreSQL:** an idle client with notifications does little, so you can raise `FetchPollInterval`. In `PollOnly` mode, 5 seconds is the recommended interval.
- **SQL Server:** polling grows with instances times queues. Each poll that finds nothing is cheap (4 logical reads in the benchmarks), but fewer queues, or a longer interval on quiet ones, means fewer of them. See [How quickly jobs start](SQL-Server-and-Azure-SQL#how-quickly-jobs-start).
- **Maintenance spans:** the leader creates a trace span for every round of maintenance. Drop them by name in your sampler if they're too many. See [Traces](Observability#traces).

## The job table

The job table keeps finished jobs until their retention ends, and they're usually most of its rows. A bigger table means bigger indexes, more for the database's maintenance to do, and slower searches with `JobListAsync`.

- **Lower the retentions** if you don't need finished jobs for long. At 100 jobs a second, the default 24 hours keeps about 8.6 million completed rows. See [Settings](Queues-and-Configuration#settings).
- **Don't set a retention to `null`** unless you delete old jobs yourself.
- **PostgreSQL: make sure autovacuum keeps up.** Every job is inserted, updated a few times and deleted, so the table produces dead rows quickly. `pg_stat_user_tables` shows the table's dead rows and when it was last vacuumed. If autovacuum falls behind, give the job table its own autovacuum settings.
- **SQL Server:** include the job table in your index and statistics maintenance. Schema version 2 spreads the job table's busiest indexes over shards so that fetching and completing scale with more sessions; [upgrade to it](Upgrading#sql-server) if you're on version 1.
- **SQL Server: consider `READ_COMMITTED_SNAPSHOT`.** With it off, some reads, such as `JobListAsync`, wait for rows that another transaction is changing. It affects the whole database, so read [Isolation](SQL-Server-and-Azure-SQL#isolation) first.

[Database maintenance](Running-in-Production#database-maintenance) has more.

## The benchmark reports

The numbers on this page come from KopiQueue's own benchmarks, run mostly on GitHub's 4-vCPU runners with the database on the same machine and its default settings. Your numbers depend on your server, your network and your jobs.

- [PostgreSQL](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/postgres-m7.md)
- [SQL Server](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/sqlserver-m7.md)
- [Memory allocated per job](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/allocation-m7.md)

The `KopiQueue.SqlServer` package supports SQL Server 2019, 2022 and 2025. The database's compatibility level must be 150 or later.

```csharp
builder.Services.AddKopiQueue(kq => kq.UseSqlServer(connectionString, new SqlServerDriverOptions { Schema = "queue" })
    .AddQueue("default", maxWorkers: 50)
    .AddWorker<SendEmailArgs, SendEmailWorker>());
```

> **Azure SQL Database and Azure SQL Managed Instance haven't been tested yet.** They're supported targets, and testing is planned before 1.0.

## Options

| `SqlServerDriverOptions` | Default | What it does |
|---|---|---|
| `Schema` | `dbo` | The schema for the tables. It must already exist |
| `TablePrefix` | `kopi_` | Goes before every table, constraint and index name |

**Use the same schema and prefix everywhere**, including when you run migrations. SQL Server uses KopiQueue's own schema, which isn't compatible with River.

## How quickly jobs start

On SQL Server, KopiQueue always polls, because it has no equivalent of PostgreSQL's notifications that works everywhere. How long a job waits depends on who inserted it:

| How the job was inserted | When a client with a free worker looks for it |
|---|---|
| By the same client, without your transaction | Straight away |
| By the same client, in an EF Core transaction with the [commit interceptor](Inserting-Jobs#start-jobs-sooner-after-a-commit) | Straight after the commit |
| By the same client, in any other transaction of yours | At its next poll after the commit |
| By another client or process | At its next poll after the commit |

- **Clients poll every second by default.** The real wait also includes the time the query takes, and is longer if every worker is busy. To make it shorter, lower `FetchPollInterval`, for the client or for one queue.
- **On average, a job waits half the interval.** Picking it up after the poll took about 2 ms in KopiQueue's [benchmarks](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/sqlserver-m7.md).
- **An interval of 100 ms is fine.** In the [benchmarks](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/sqlserver-m5.md), a poll that found no jobs used 4 logical reads and about 0.1 ms of CPU. Each client polls each of its queues separately, so the total grows with both.
- **An idle client also reads its queues' pause state** once each `FetchPollInterval`, in one statement for all its queues (see below), and the leader runs maintenance. With one queue and the defaults, that came to about 2.5 statements a second; each more queue added one.
- **Even "straight away" can mean a short wait**, because each queue waits at least `FetchCooldown` (100 ms by default) between fetches.
- **[Scheduled jobs and retries](Inserting-Jobs#options)** also depend on `SchedulerInterval`.
- **`NotificationMode.ListenNotify` isn't supported**, and stops the client from starting. `Auto` and `PollOnly` both poll.

### Pauses and cancels

A pause, resume or cancel reaches other clients within the client's `FetchPollInterval` (not the queue's own), plus the time of their polling reads before and after it. It can take longer if the database is slow or a read fails. A cancel can also take longer if the client hasn't started the job yet, or another transaction has the job's row locked.

## Isolation

KopiQueue works with `READ_COMMITTED_SNAPSHOT` (RCSI) on or off, and inside your `SNAPSHOT` transactions. CI tests all three on every supported version of SQL Server. KopiQueue's statements run at Read Committed, without changing your connection's isolation level.

- **Clients don't wait for each other to fetch jobs.** Fetching uses `READPAST` and row locks, which skips jobs that another client has locked.
- **With RCSI off, some reads can wait.** For example, `JobListAsync` waits for rows that another transaction is changing. It doesn't wait with RCSI on.
- **Unique jobs can make transactions wait** for each other. KopiQueue takes a lock on each key (`sp_getapplock`) and holds it until the transaction ends. The wait is limited by the command timeout, so keep these transactions short.

Azure SQL Database has RCSI on by default, but SQL Server doesn't. This shows whether it's on:

```sql
SELECT is_read_committed_snapshot_on FROM sys.databases WHERE database_id = DB_ID();
```

RCSI affects everything that uses the database, not just KopiQueue. Talk to whoever manages the database before changing it.

## Connections

- **KopiQueue gets its own connection pool.** It adds `Application Name=KopiQueue` to the connection string unless you've set a name. If you set one, make it different from the rest of your app's, so the pools stay separate. The name also helps you find KopiQueue's sessions in monitoring tools.
- **Your transactions use your connection**, so those calls don't use KopiQueue's pool.
- **Keep SqlClient's default session settings.** The tables need `ANSI_NULLS`, `ANSI_PADDING`, `ANSI_WARNINGS`, `CONCAT_NULL_YIELDS_NULL` and `QUOTED_IDENTIFIER` on, and `NUMERIC_ROUNDABORT` off. If one is wrong, KopiQueue throws a `KopiQueueConfigurationException` that names it. Look for code that changes it with a `SET` statement.

## Permissions

Use separate database users for migrations and for your app, so the app can't change the schema.

> KopiQueue's tests check these permissions on every change: they migrate as a user with only the migration user's permissions, and run every database operation, and a client that works jobs and leads, as a user with only the app's. The examples use a `queue` schema, the `kopi_` prefix, and users named `kopi_migrator` and `kopi_app`.

**The migration user** creates the tables and records each migration:

```sql
GRANT CREATE TABLE TO kopi_migrator;
GRANT ALTER, SELECT, INSERT, UPDATE, DELETE ON SCHEMA::queue TO kopi_migrator;
```

**The app's user** reads and writes the jobs. Run this after the migrations:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON queue.kopi_job TO kopi_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON queue.kopi_leader TO kopi_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON queue.kopi_queue TO kopi_app;
```

- **Use a separate schema for KopiQueue**, such as `queue`. The migration user's permissions cover everything in the schema, so in `dbo` they'd probably include your app's own tables.
- **Locks:** `sp_getapplock` doesn't need any extra permissions.
- **To check the schema** with `kopi validate`, the user also needs `SELECT` on `queue.kopi_migration`.
- **Compatibility level:** if a user can't see the database in `sys.databases`, KopiQueue skips this check. Make sure the level is at least 150.
- **After upgrading**, check whether a new migration added anything that the app needs access to.
- **With `MigrateOnStartup`**, the app's user also needs the migration user's permissions.

## Bulk inserts

`InsertManyFastAsync` sends JSON batches of up to 1,000 jobs. It doesn't use `SqlBulkCopy`, because that takes page locks, which can block other inserts. Each call is still all or nothing, however many batches it takes.

The server's CPU sets how fast it goes. On GitHub's 4-vCPU runners, with small args and the server on the same machine, a batch of 1,000 took 24–51 ms at the median: about 19,500–41,000 jobs a second, depending on the runner's processor.

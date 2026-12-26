The `KopiQueue.Npgsql` package supports PostgreSQL 14 to 18.

```csharp
builder.Services.AddSingleton(NpgsqlDataSource.Create(connectionString));
builder.Services.AddKopiQueue(kq => kq.UseNpgsql(new NpgsqlDriverOptions { Schema = "queue" })
    .AddQueue("default", maxWorkers: 50)
    .AddWorker<SendEmailArgs, SendEmailWorker>());
```

`UseNpgsql()` uses the `NpgsqlDataSource` from dependency injection, so KopiQueue shares your app's connection pool. You can also pass it a data source, or use `UseKeyedNpgsql` for a keyed one.

## Options

| `NpgsqlDriverOptions` | Default | What it does |
|---|---|---|
| `Schema` | The connection's `search_path` | The schema for the tables. It must already exist |
| `TablePrefix` | `river_` | Goes before every table, type, function and index name |
| `NotifierConnectionString` | Based on the data source | A separate connection for notifications. See [PgBouncer](#pgbouncer) |
| `NotifierKeepAlive` | 5 seconds | How often to check the notification connection. A dead connection is found in about twice this time |

**Use the same schema and prefix everywhere**, including when you run migrations.

## How quickly jobs start

By default, each client that works jobs keeps one extra connection open for PostgreSQL notifications (`LISTEN`). It isn't part of the connection pool, so allow for it in your connection limits.

- **When an insert commits**, PostgreSQL notifies the clients, and those working that queue fetch jobs straight away. If you roll back, no notification is sent.
- **Several inserts close together can share a fetch**, because each queue waits at least `FetchCooldown` (100 ms by default) between fetches.
- **Clients also poll** every `FetchPollInterval` (1 second by default, and queues can have their own), so a missed notification only causes a delay.
- **If the notification connection drops**, the client keeps polling while it reconnects. It then checks for anything it missed.
- **Cancels, pauses and resumes** use notifications too, and polling when notifications aren't available.

If you set `NotificationMode` to `PollOnly`, new jobs usually wait for the next poll. The exception is a client's own inserts outside a transaction, which wake it straight away. A poll interval of 5 seconds is recommended in this mode. A longer interval means fewer queries, but jobs, pauses and cancels can take longer.

[Scheduled jobs and retries](Inserting-Jobs#options) also depend on `SchedulerInterval`.

## Performance

- **Let Npgsql prepare statements** if your app inserts jobs one at a time. Add `Max Auto Prepare=20` to the data source's connection string, so PostgreSQL plans KopiQueue's statements once per connection rather than on every call. In the [benchmarks](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/postgres-m7.md#single-insert-nfr-perf-01), an `InsertAsync` in a transaction took 0.4–0.5 ms instead of 0.6–0.9 ms. Behind [PgBouncer in transaction mode](#pgbouncer), this needs PgBouncer 1.21 or later with `max_prepared_statements` set.
- **Insert many jobs with `InsertManyFastAsync`**, which uses binary `COPY`. Most of its time goes on updating the job table's indexes, which River's schema defines, so its speed depends mostly on the server.
- **How many jobs a queue starts** is limited by its fetch settings. See [Settings](Queues-and-Configuration#settings).

## Isolation

**Read Committed, PostgreSQL's default, is the simplest choice for your transactions.** At Repeatable Read or Serializable, PostgreSQL can fail a statement with a serialization error (`40001`). That can include inserting a unique job. As with any transaction at those levels, be ready to run the whole transaction again.

- **Clients don't wait for each other to fetch jobs.** Fetching uses `FOR UPDATE SKIP LOCKED`, which skips jobs that another client has locked.
- **After any error, PostgreSQL aborts the transaction.** If a KopiQueue call fails in your transaction, roll it back.
- **Unique jobs can make transactions wait** for each other. See [Unique jobs](Unique-Jobs#limits).

## Permissions

Use separate database users for migrations and for your app, so the app can't change the schema.

> KopiQueue's tests check these permissions on every change: they migrate as a user with only the migration user's permissions, and run every database operation, and a client that works jobs and leads, as a user with only the app's. The examples use a `queue` schema, the `river_` prefix, and users named `kopi_migrator` and `kopi_app`. Both users also need permission to connect to the database.

**The migration user** creates and owns the tables:

```sql
GRANT USAGE, CREATE ON SCHEMA queue TO kopi_migrator;
```

Use the same migration user each time, because later migrations change objects that it owns.

**The app's user** reads and writes the jobs. Run this after the migrations:

```sql
GRANT USAGE ON SCHEMA queue TO kopi_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON queue.river_job, queue.river_leader, queue.river_queue TO kopi_app;
GRANT USAGE ON SEQUENCE queue.river_job_id_seq TO kopi_app;
```

- **Types and functions:** by default, PostgreSQL lets every user use KopiQueue's job state type and its `river_job_state_in_bitmask` function. If you've removed those defaults, grant `USAGE` on the type and `EXECUTE` on the function.
- **Notifications** don't need any extra permissions.
- **To check the schema** with `kopi validate`, the user also needs `SELECT` on `river_migration`.
- **After upgrading**, check whether a new migration added anything that the app needs access to.
- **With `MigrateOnStartup`**, the app's user also needs the migration user's permissions, and has to own any existing KopiQueue tables.

## PgBouncer

| PgBouncer mode | What works |
|---|---|
| Session | Everything |
| Transaction | Inserting and working jobs. Notifications and migrations need a different connection |

In transaction mode:

1. Set `No Reset On Close=true` in the data source's connection string.
2. Choose how clients find new jobs:
   - **With notifications:** set `NotifierConnectionString` to a connection that goes straight to PostgreSQL.
   - **Without them:** set `NotificationMode` to `PollOnly`.
3. **Run migrations through a direct or session-mode connection.** They use a session-level lock, which transaction mode doesn't support.

CI tests both modes on every supported PostgreSQL version.

## Failover

After a failover to a standby, KopiQueue pauses its maintenance work (scheduled and retried jobs becoming available, rescues, clean-up) for one `LeaderTtl`, 15 seconds by default. Jobs that are already available keep running.

- **Why:** the table that records which client leads is unlogged, as in River's schema, so the standby doesn't have it. The client that led before the failover may still think it leads for a few seconds. The pause keeps a second client from leading alongside it.
- **Fence the old primary.** This only works if clients can't reach the old primary after the failover. If they can, a client that still talks to it keeps leading there, and jobs can be worked from both servers. Stop the old primary or cut its connections before clients move to the new one. Patroni, repmgr, pg_auto_failover and managed services do this when set up as their docs say.
- **Tested** on PostgreSQL 14 to 18 by promoting a streaming standby. Failover of managed services hasn't been tested yet.

## Managed services

KopiQueue aims to support services such as Amazon RDS and Aurora, Azure Database for PostgreSQL, Cloud SQL, Supabase and Neon. **None has been tested yet.** That's planned before 1.0. If a service's proxy doesn't support `LISTEN`, use the transaction-mode setup above.

## River compatibility

With the default `river_` prefix, KopiQueue uses the same schema as [River](https://riverqueue.com) v0.51.2 (version 8 of its `main` migration line). It's designed so that River and KopiQueue clients can share the same tables.

- **How it's tested:** CI compares KopiQueue's schema with a recording of River's after every migration, on every supported PostgreSQL version. Unique keys are also checked against recorded examples. **The tests don't run River itself**, so test your own setup before using both in production.
- **Use separate queues for .NET and Go workers.** A client fetches every kind of job in its queues. If it has no worker for one, that attempt fails.
- **Any client can become the leader**, whether it uses River or KopiQueue. Keep settings such as retention the same on both. **The leader only inserts its own periodic jobs**, so KopiQueue's aren't inserted while a River client leads, or the other way round.
- **Unique keys:** keep the default `UniqueArgsEncoding`. Both sides also need the same kind, JSON property names and unique options.
- **Other River versions** might use a different schema, so check before upgrading River.

With any other prefix, the tables are separate from River's.

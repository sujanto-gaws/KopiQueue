Each release lists its changes in the [changelog](https://github.com/sujanto-gaws/KopiQueue/blob/main/CHANGELOG.md). **Read its upgrade notes first**: they say what you need to do, and what might stop your app starting.

## How to upgrade

1. **Update every KopiQueue package to the same version**, in every app that uses KopiQueue.
2. **Back up the database** if the release has a new schema version. The [schema versions](#schema-versions) below say which releases have one.
3. **Migrate the schema before you deploy the new version**, with the [method you already use](Schema-Migrations). The new version's statements can need what the new schema adds.
4. **Deploy the new version.** You can usually replace instances one at a time. [Rolling deploys](#rolling-deploys) explains what to look out for.
5. **Check the schema** with `kopi validate`, or the `ValidateAsync` method of the migrator, if you want a deployment check.

## Rolling deploys

While you deploy, old and new clients share the same tables.

- **Jobs of a new kind** can be fetched by an old instance, which has no worker for them. That attempt fails, and the job is retried later, until an instance with the worker takes it. Each of those attempts uses one up, so finish the deploy soon after the first new instance starts inserting them.
- **Args must stay readable.** Jobs inserted by old clients are run by new ones, and the other way round. Give new properties a default value, and don't remove a property while old jobs might still need it.
- **A new schema version can affect old clients.** Each version's notes below say how.
- **Fixes apply only on upgraded clients.** For example, a bug fixed in the leader's election stays possible while an old client leads.

## Going back

To go back to an earlier KopiQueue version:

- **If the newer release had no new schema version**, deploy the earlier version.
- **If it had one**, migrate down to the earlier release's schema version first, then deploy. For example, `kopi migrate down --provider sqlserver --target 1`. A down migration can lose data, so check its notes, and back up first.

With [`MigrateOnStartup`](Schema-Migrations#when-the-app-starts), an app whose schema is newer than it knows logs a warning and starts without changing the schema. It doesn't migrate down for you.

## Schema versions

### SQL Server

| Version | Since | What it changes | While it runs |
|---|---|---|---|
| 1 | 0.5.0-beta.1 | Creates the job, leader, queue and migration tables | — |
| 2 | 1.0 | Spreads two of the job table's indexes over 8 shards, so that fetching and completing jobs scale with more sessions. Removes the checks that JSON columns hold valid JSON, which makes inserts cheaper | Rebuilds the two indexes. This reads every running and finished job, and **blocks writes to the job table** until it's done. Removing the checks is quick |

**Version 2 and older clients:** a client older than 1.0 still fetches, completes and inserts jobs, but if it's the leader, its rescuer and job cleaner fail. Upgrade every client soon after migrating. To go back to 0.6, migrate down to version 1 first. That adds the JSON checks back, so it fails if another tool has stored invalid JSON in the job or queue tables.

#### Migrating SQL Server to version 2, step by step

Version 2 blocks writes to the job table while it rebuilds two indexes, and older clients can't do all of a leader's work on it. So do the migration and the deploy together, at a quiet time:

1. **Back up the database.**
2. **Test it on a copy first**, to see how long the rebuild takes with your number of jobs. It reads every running and finished job. Fewer finished jobs make it faster, so you can delete old ones first with [`JobDeleteManyAsync`](Managing-Jobs#delete-jobs).
3. **Stop inserting if you can.** While the indexes are rebuilt, an insert waits, and fails if it waits for longer than its command timeout. Fetching and saving results wait too. Clients try those again by themselves, but your own inserts get the error.
4. **Migrate:** `kopi migrate up --provider sqlserver`, with your `--schema` and `--table-prefix`.
5. **Deploy 1.0 to every instance straight away.** Until then, an instance from 0.6 that leads can't rescue stuck jobs or delete finished ones. It still fetches, completes and inserts.
6. **Check:** `kopi validate --provider sqlserver`, and that the [health checks](Observability#health-checks) are healthy.

To go back to 0.6:

1. **Stop the 1.0 instances.**
2. **Migrate down:** `kopi migrate down --provider sqlserver --target 1`. It rebuilds the indexes again, so it blocks writes as before. It also adds the JSON checks back, and fails if another tool has stored invalid JSON in the job or queue tables.
3. **Deploy 0.6.**

### PostgreSQL

Every KopiQueue release has had all 8 versions, so **you only need this table if River created your schema at an earlier version**. The versions are River's `main` line, so River and KopiQueue can each continue a schema the other created. See [River compatibility](PostgreSQL#river-compatibility).

| Version | What it changes | While it runs |
|---|---|---|
| 1 | Creates the migration table | — |
| 2 | Creates the job and leader tables, the job state type, and a trigger that notifies on insert | — |
| 3 | Makes the job's `tags` required, with an empty default | Updates jobs without tags, then **locks the job table** while it checks every row |
| 4 | Adds the `pending` state and the queue table, makes `args` and `metadata` required, and removes the insert trigger | Updates jobs without them, then **locks the job table** while it checks every row. **It must be committed before version 6 runs**, which matters if [another tool runs the scripts](Schema-Migrations#create-sql-scripts) |
| 5 | Adds the migration line, the job's `unique_key` and its index, and two client tables | Builds a unique index, which **blocks writes to the job table** until it's done |
| 6 | Adds `unique_states`, the function that reads it, and a new unique index that replaces version 5's | Builds a unique index, which **blocks writes to the job table** until it's done |
| 7 | Removes the client tables, adds a notification table that KopiQueue doesn't use, and changes two defaults | Quick |
| 8 | Nothing: it keeps the numbers the same as River's | Quick |

## Upgrading from 0.6 to 1.0

The [changelog](https://github.com/sujanto-gaws/KopiQueue/blob/main/CHANGELOG.md) has the full list. These need attention:

- **SQL Server:** migrate to [schema version 2](#sql-server), which blocks writes to the job table while it runs. On PostgreSQL, the schema hasn't changed.
- **Settings now have limits.** An app with a value over its limit doesn't start, even if the value worked before:
  - `JobTimeout` (unless it's infinite), `SoftStopTimeout`, `HardStopGrace`, `FetchPollInterval` and `FetchCooldown`: 49 days
  - `SchedulerInterval`: 45 days; `LeaderTtl`: 74 days; `ElectInterval`: 37 days
  - `RescueStuckJobsAfter`, `QueueRetention` and the three job retentions: 24,855 days on SQL Server, and 2,191,500 days on PostgreSQL
- **Stored errors are shorter.** Messages are cut to 2,000 characters and stack traces to 8,000. An [error handler](Errors-Retries-and-Cancellation#whats-stored) can now redact them.
- **`StopAsync` finishes every step before it throws.** If part of stopping fails, it still stores results and resigns, and then throws the error. See [Shutdown](Queues-and-Configuration#shutdown).
- **Custom drivers** (the experimental `KopiQueue.Drivers` API) must apply an outcome only to the attempt in `JobSetStateParams.RanAttempt` and the run in `JobSetStateParams.RanAttemptedAt`, and can state their longest duration in `DriverCapabilities.MaxDuration`. The changelog explains both.

## Earlier versions

The changelog's notes for 0.5 and 0.6 list their breaking changes. If you skip releases, read the notes of each one you skip. Migrating the schema once, to the latest version, applies every version in between.

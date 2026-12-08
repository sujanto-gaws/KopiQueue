# Changelog

All notable changes to KopiQueue are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- A stress and chaos suite for both databases (NFR-REL-05). Several client processes work a mixed workload. Their processes and database sessions are killed at random, and a run fails if a job runs on two clients at once, is lost, or ends in the wrong state; if two clients lead at once; if a unique key is held twice; or if a client crashes. CI runs it nightly on PostgreSQL and on SQL Server, with READ_COMMITTED_SNAPSHOT off and on. ([#66](https://github.com/sujanto-gaws/KopiQueue/issues/66))
- Performance notes in the docs, from the M7 benchmarks (NFR-PERF-01..07; [#65](https://github.com/sujanto-gaws/KopiQueue/issues/65)):
  - **PostgreSQL:** preparing statements for single inserts, what limits bulk inserts, and the most jobs one queue starts a second on each client with its fetch settings.
  - **SQL Server:** what an idle client sends, how long a polled job waits, and how fast bulk inserts go.

  The benchmark tool has a `postgres` command, which CI runs weekly on PostgreSQL 17. Its `sqlserver` command now also counts an idle client's statements, and its reports name the runner's processor. A new `alloc` command measures what KopiQueue allocates per job, with BenchmarkDotNet and without a database (NFR-PERF-05), and the end-to-end steps report it with each driver.
- An [API reference](https://sujanto-gaws.github.io/KopiQueue/) that covers every public type and member in the latest release (NFR-API-03). The user guide links to it.
- Queues can have their own poll interval and fetch cooldown (FR-QUE-06): `FetchPollInterval` and `FetchCooldown` on `QueueOptions`, and on `QueueSettings` for configuration. A queue without its own uses the client's. Polling for pauses and cancels always uses the client's `FetchPollInterval`.

### Changed

- **SQL Server:** no statement creates a table in tempdb on every run any more: storing job results, the scheduler, the job cleaner, unique inserts, the queue refresh and admin `JobDeleteManyAsync` did. Under concurrent load, sessions waited on tempdb's system pages for each other, and on other applications that use tempdb. ([#219](https://github.com/sujanto-gaws/KopiQueue/issues/219))
- **SQL Server:** schema version 2 spreads the two job indexes that every fetch and every completion adds to over 8 shards. Before, all of them wrote to the last pages of these indexes, so under concurrent load sessions waited on each other there, and fetching and completing didn't get faster with more sessions. On the development laptop, throughput at 32 and 64 producers rose from about 4,000–4,600 jobs/s to about 6,400–7,700, on SQL Server 2019 and 2025. ([#223](https://github.com/sujanto-gaws/KopiQueue/issues/223))
  - **When upgrading:** run the SQL Server migration to version 2 (`kopi migrate up`, or `AddKopiQueueSchema(version: 2, fromVersion: 1)` in EF Core). It rebuilds two indexes, which reads every running and finished job and blocks writes to the job table meanwhile. Clients of earlier versions can still fetch, complete and insert against version 2, but their rescuer and job cleaner fail, so upgrade every client. To go back to an earlier version, migrate down to version 1 first.
- A client allocates about a third less memory per job it runs: about 1.2–1.5 KB, from 2.0–2.2 KB, with a worker that does nothing, not counting the database client (NFR-PERF-05). Each job now has one cancellation token source fewer, and its timeout, its task and its completion allocate less. ([#65](https://github.com/sujanto-gaws/KopiQueue/issues/65))
- **SQL Server:** batched inserts take about a quarter to a third less of the server's CPU when each job's args, metadata and tags are at most 4,000 characters, and its kind and queue at most 128. To keep jobs in the order given, the insert sorts them, and that sort no longer carries these columns as large objects, which SQL Server wrote to a work table. On CI, `InsertManyFastAsync` now inserts 23,000–38,000 jobs a second, against a target of 20,000. ([#65](https://github.com/sujanto-gaws/KopiQueue/issues/65))

### Fixed

- **SQL Server:** a client creating or refreshing its queues no longer stops the queue cleaner from deleting other queues. The refresh locked every row of the queue table until it committed. If the leader's queue cleaner ran then, it skipped every queue and deleted none until its next run, a minute later. A refresh now locks only its own queues' rows. ([#226](https://github.com/sujanto-gaws/KopiQueue/issues/226))
- **SQL Server:** clients that create or refresh their queues at the same time, for example when several start together, no longer deadlock. Before, one of them could fail with error 1205, chosen as the deadlock victim. The client logged the failure and tried again at its next poll. Refreshes of one queue table now take turns on a lock. ([#229](https://github.com/sujanto-gaws/KopiQueue/issues/229))
- `FetchPollInterval` and `FetchCooldown` can be at most 49 days, and a longer value is now a configuration error. Before, a poll interval longer than .NET timers allow (about 49.7 days) made a client that works jobs log warnings without pausing, and it stopped polling for jobs, pauses and cancels.
- A job whose timeout is too long for a timer (more than about 49.7 days) now fails with a clear error, and is retried or discarded by the usual rules (FR-EXE-05, FR-EXE-08). This applies to a worker's own `Timeout`; `JobTimeout` also has the startup limit below. Before, the job never ran and stayed `running`, and by default it wasn't rescued until that timeout had passed. ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202))
- These settings now have limits, because .NET timers can't wait longer than about 49.7 days (FR-DEF-04, FR-EXE-05, FR-HST-02, FR-HST-03, FR-MNT-01, FR-MNT-02). `JobTimeout` (unless it's infinite), `SoftStopTimeout` and `HardStopGrace` can be at most 49 days, `SchedulerInterval` 45, `LeaderTtl` 74 and `ElectInterval` 37. A longer value is now a configuration error. Before, values too long for a timer could leave jobs stuck, make stopping fail, or stop leader election or maintenance without an error in the log. `TimeSpan.MaxValue` for `JobTimeout`, `ElectInterval` or `LeaderTtl` threw an `OverflowException` at startup. ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202))
  - **When upgrading:** an app with a value over these limits won't start, even if the value worked before. For hosted apps, that includes apps that only insert jobs.
- If a step of `StopAsync` fails, the other steps now still run (FR-HST-03). Before, for example, if a worker's cancellation callback threw while its job was being cancelled, the client stopped there. It didn't store the job's result or resign as leader. ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202))
  - **Errors:** each error is logged, with event ID 1003. `StopAsync` then throws the error, or an `AggregateException` if several steps failed. Calling it again gives the same error. In a hosted app, the host still stops its other services, and then throws the error.
- Unexpected errors no longer end leader election, maintenance or the storing of results in batches (FR-MNT-01, FR-MNT-07, NFR-REL-04). They're logged, with event IDs 2307, 2404 and 2203, and tried again. Results that weren't stored are kept until they are, or until a hard stop abandons them. Results that were stored are never written again, even if reporting them fails. ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202))
- If the computer's clock moves back, fetching no longer pauses, storing results in batches isn't delayed, `HardStopGrace` doesn't get longer, the client keeps refreshing its queues' rows, and a leader that can't renew its lease still steps down in time. Before, refreshing could stop for about as long as the clock had moved back. A large change could also end leader election or the storing of results in batches. ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202))
- If a custom `TimeProvider` can't start a timer, fetching jobs and polling for pauses and cancels now wait on the system's timers instead (FR-EXE-03, NFR-REL-04). The error is logged, with event IDs 2009 and 2502. Before, these loops logged a failed fetch or read and went round again without waiting, so they never fetched or read again. ([#212](https://github.com/sujanto-gaws/KopiQueue/issues/212))
- If a callback that a worker registered on its cancellation token throws when the job is cancelled with `JobCancelAsync`, the error is now logged, with event ID 2010, and the cancel still works (FR-ERR-06, FR-EXE-08). `JobCancelAsync` returns the job as usual, and polling passes on its other cancels at once. Before, `JobCancelAsync` threw the error on the client running the job, although the cancel had been saved. Polling logged it as a failed read, and other cancels waited for the next poll. ([#210](https://github.com/sujanto-gaws/KopiQueue/issues/210))
- If a callback that a worker registered on its cancellation token throws when the job times out, the error is now logged, with event ID 2113, and the job times out as usual (FR-EXE-05, FR-EXE-08). Before, the error was thrown on a timer thread, which ended the process. ([#211](https://github.com/sujanto-gaws/KopiQueue/issues/211))
- If jobs ignore a hard stop, `StopAsync` now waits `HardStopGrace` for them once (FR-HST-03). Before, it waited again for each queue, one after another, so a stop could take (1 + number of queues) × `HardStopGrace`, and warnings 2003 and 2004 were logged twice for each queue. ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202))
- `RescueStuckJobsAfter`, `QueueRetention` and the three job retentions now have a limit that depends on the database (FR-MNT-03, FR-MNT-04, FR-MNT-05, FR-HST-02): 24,855 days (about 68 years) on SQL Server, and 2,191,500 days (6,000 years) on PostgreSQL. A longer value is now a configuration error when a client that works jobs starts. Before, it passed validation, and then every batch of that clean-up or rescue failed, with warning 2403. One job retention that was too long stopped clean-up for all finished jobs. Drivers state their limit in the new `DriverCapabilities.MaxDuration`. ([#204](https://github.com/sujanto-gaws/KopiQueue/issues/204))
  - **When upgrading:** a client that works jobs with a value over its database's limit won't start, even if the value was accepted before. Values between about 68 and 6,000 years are still valid on PostgreSQL but not on SQL Server.

## [0.6.0-beta.1] - 2026-11-30

Milestone M6: middleware, an error handler, events, metrics, tracing, health checks, `KopiQueue.Testing`, the `kopi` tool, EF Core migrations and a [user guide](https://github.com/sujanto-gaws/KopiQueue/wiki). The public API is now frozen, except for the experimental driver API.

**Upgrading from `0.5.0-beta.1`:**

- **Code:** the API review made breaking changes, listed under "Changed" below. A client that works jobs also checks its workers' args types when it starts, and doesn't start if its JSON serializer can't read one.
- **Database:** neither database's schema has changed, so there's no migration to run.

### Added

- Worker and insert middleware (FR-EXE-09, FR-INS-10):
  - **Worker middleware:** `IWorkerMiddleware.InvokeAsync(JobContext, next, ct)` wraps each attempt. It runs in the job's DI scope, within its timeout, and gets the job row, the deserialised args, the worker's type and the scope's services. What it throws counts as the worker's, so `JobControl.Cancel` and `JobControl.Snooze` work from it. One that doesn't call `next` skips the worker and the job completes.
  - **Insert middleware:** `IJobInsertMiddleware.InvokeAsync(InsertContext, next, ct)` wraps each `InsertAsync`, `InsertManyAsync` and `InsertManyFastAsync`, the EF Core extensions included. It sees the whole batch and the caller's transaction, and may change each job's queue, priority, schedule, attempts, uniqueness, tags and metadata. The jobs are validated and get their unique keys after it runs. The stored rows are in `InsertContext.Results` once `next` returns.
  - **Registration:** `KopiClientOptions.WorkerMiddleware` and `InsertMiddleware`, or `AddWorkerMiddleware` and `AddInsertMiddleware` on the builder, as an instance or as a type created from the application's services. The first registered is the outermost.
  - **Periodic jobs:** insert middleware also wraps the jobs the leader inserts, with `InsertContext.IsPeriodic` set (design DQ-9). A tick stays unique whatever the middleware changes, unless it sets `Unique`. If middleware fails before the insert, the batch is tried again; a failure after the insert is only logged.
  - ([#56](https://github.com/sujanto-gaws/KopiQueue/issues/56))
- Error handler (FR-ERR-05):
  - **`IJobErrorHandler.HandleErrorAsync(JobErrorContext, ct)`** runs once for each failed attempt. The context has the job, the exception, whether it was the last attempt, and its source: the worker (or its middleware), a timeout (as a `TimeoutException`), or setup (no worker for the kind, args that don't deserialise, a worker that can't be created).
  - **Overriding the outcome:** returning `new JobErrorResult { Cancel = true }` cancels the job for good instead of retrying or discarding it. Returning `null` keeps the usual outcome, and so does a handler that throws.
  - **Not called** for completed jobs, `JobControl` cancels and snoozes, external cancels or interrupted attempts.
  - **Registration:** `KopiClientOptions.ErrorHandler`, or `UseErrorHandler` on the builder, as an instance or as a type created from the application's services.
  - ([#57](https://github.com/sujanto-gaws/KopiQueue/issues/57))
- Event subscriptions (FR-OBS-01):
  - **`IKopiClient.Subscribe(params KopiEventKind[])`**, or `Subscribe(KopiSubscriptionOptions)` to set the capacity (default 100). It returns a `KopiEventSubscription` with a `ChannelReader<KopiEvent>`.
  - **Kinds:** `JobCompleted`, `JobFailed` (retry or discard; the row's state says which), `JobCancelled`, `JobSnoozed`, `QueuePaused` and `QueueResumed`.
  - **Job events** are published after the outcome is stored, with the stored row and `Statistics`: queue wait, run and complete durations. They cover only the jobs this client works.
  - **Delivery never slows the client.** A full subscription drops new events and counts them in `Dropped`.
  - **Lifetime:** a subscription ends when it is disposed or the client stops.
  - ([#58](https://github.com/sujanto-gaws/KopiQueue/issues/58))
- Metrics (FR-OBS-03):
  - **The `KopiQueue` meter** (`KopiQueueDiagnostics.MeterName`) counts jobs inserted, started, completed, failed, cancelled, snoozed and discarded, by queue and kind. It also has histograms of job duration, queue latency and completer batch size, and reports active workers and whether this process leads.
  - **`db.system.name`** is on every metric: `postgresql` or `microsoft.sql_server`. Drivers set it with the new `DriverCapabilities.DatabaseSystem` (experimental, `KQ0001`).
  - **Last failures:** `kopi.jobs.failed` counts every failed attempt, and `kopi.jobs.discarded` also counts the last one, so don't add the two together.
  - **`KopiClientOptions.MeterFactory`** sets where the meter comes from. A hosted client uses the application's `IMeterFactory`; otherwise the process shares one meter.
  - ([#59](https://github.com/sujanto-gaws/KopiQueue/issues/59))
- Tracing (FR-OBS-04):
  - **The `KopiQueue` activity source** (`KopiQueueDiagnostics.ActivitySourceName`) has `kopi.insert`, `kopi.process {kind}` and `kopi.maintenance.{service}` spans. They have `db.system.name`, and messaging attributes where those apply.
  - **From insert to execution:** an insert saves its W3C trace context in each job's metadata, as `traceparent` and `tracestate`. Each attempt starts its own trace, with a link to the insert. A job that already has a `traceparent` keeps it. Unique keys don't change.
  - **Metadata:** when there is a current W3C trace, jobs now have these keys in their metadata even if nobody collects KopiQueue's spans.
  - **Failed spans** include the exception's message and stack trace.
  - **Starting the client inside a trace** doesn't make its background work part of that trace.
  - ([#59](https://github.com/sujanto-gaws/KopiQueue/issues/59))
- OpenTelemetry: `KopiQueue.OpenTelemetry` adds `AddKopiQueueInstrumentation()` to `TracerProviderBuilder` and `MeterProviderBuilder`, to collect KopiQueue's spans and metrics. The package now depends on `OpenTelemetry.Api` instead of the whole SDK. ([#60](https://github.com/sujanto-gaws/KopiQueue/issues/60))
- Health checks (FR-OBS-05, NFR-REL-04, NFR-REL-04a): `services.AddHealthChecks().AddKopiQueue()`, with optional tags and a timeout, adds three:
  - **`kopiqueue-database`** is unhealthy when KopiQueue's tables can't be read.
  - **`kopiqueue-producers`** is unhealthy when a queue's jobs can't be fetched, or when a client with queues and workers hasn't started or has stopped. It's degraded while the client stops. Paused queues are healthy.
  - **`kopiqueue-notifier`** is degraded while the notifier isn't connected, because the client still polls. Its data includes the number of reconnects and the time of the last one. Clients that only poll, including all SQL Server clients, are healthy.
  - ([#60](https://github.com/sujanto-gaws/KopiQueue/issues/60))
- Test assertions (FR-TST-01): `KopiQueue.Testing` adds three extension methods on `IKopiClient`, for both databases and any test framework:
  - **`RequireInsertedAsync<TArgs>(predicate)`** requires exactly one job of the kind that matches, and returns it as a `Job<TArgs>`.
  - **`RequireManyInsertedAsync([ExpectedJob.Of<TArgs>(predicate), ...])`** requires exactly the expected jobs, inserted in any order, and no others of their kinds. It returns them in the order expected.
  - **`RequireNotInsertedAsync<TArgs>(predicate)`** requires that no job of the kind matches.
  - **Transactions:** given the caller's `DbTransaction`, they also see its uncommitted jobs.
  - **Failures** throw `KopiAssertionException`, which lists the jobs found.
  - ([#61](https://github.com/sujanto-gaws/KopiQueue/issues/61))
- Worker test harness (FR-TST-02): `TestWorker` in `KopiQueue.Testing` runs one job through a worker as a client would. That includes insert and worker middleware, the DI scope, JSON, timeout, error handler and retry policy:
  - **Creating one:** `TestWorker.Create(worker)`, or `TestWorker.Create<TArgs, TWorker>()` to create the worker with DI. Either takes `KopiClientOptions`, or an `IKopiClient` to use its database and settings.
  - **`WorkAsync(args)`** runs a new job in memory. **`WorkAsync(args, transaction)`** inserts and runs it, and stores its outcome, in the caller's transaction.
  - **`WorkJobAsync(job)`**, also with a transaction, runs an attempt of an existing job, such as the next one after a failure.
  - **The result** has the outcome (completed, failed, cancelled, snoozed or interrupted), the job's row after the attempt, and the exception that failed it.
  - **Drivers:** the new `IKopiExecutor.JobStartAsync` (experimental, `KQ0001`) starts one job by ID. Only the harness uses it.
  - ([#61](https://github.com/sujanto-gaws/KopiQueue/issues/61))
- Fake client (FR-TST-03): `FakeKopiClient` in `KopiQueue.Testing` is an `IKopiClient` for unit tests without a database. It keeps the jobs inserted through it in memory:
  - **Inserts** run through a real client, with its middleware, defaults, validation, JSON and unique jobs. `new FakeKopiClient(options)` takes `KopiClientOptions`.
  - **Checking them:** the test assertions accept a fake. `Inserted` lists its jobs, each with the `DbTransaction` it was given.
  - **Transactions** are only recorded. Any `DbTransaction` works, but the fake can't see a commit or a rollback, so jobs are visible at once and stay after a rollback.
  - **Not supported:** besides the inserts, only `JobGetAsync` and `Subscribe` work, and subscriptions get no events. Other members throw `NotSupportedException`.
  - ([#61](https://github.com/sujanto-gaws/KopiQueue/issues/61))
- The `kopi` tool (FR-MIG-03), for both databases (`--provider postgres|sqlserver`):
  - **`kopi migrate up`, `down` and `list`** run and list the migrations. `up` and `down` have `--dry-run`. `down` needs `--target`, because going down to 0 deletes every job.
  - **`kopi migrate get`** prints the migrations as SQL without connecting, for Flyway, DbUp, SSDT or EF Core. The SQL also records each version, so `kopi` and `KopiMigrator` see the schema as installed. On PostgreSQL, version 4 must be committed before version 6 runs; `get` warns about it.
  - **`kopi validate`** exits with 1 if the schema isn't current.
  - **The connection string** comes from the `KOPI_CONNECTION` environment variable or `--connection`, and is never printed.
  - ([#62](https://github.com/sujanto-gaws/KopiQueue/issues/62))
- EF Core migrations (FR-MIG-04): `migrationBuilder.AddKopiQueueSchema(version: 8)` installs KopiQueue's schema, and `RemoveKopiQueueSchema(version: 8)` removes it, on either database. `fromVersion` and `toVersion` make later upgrades. On PostgreSQL, version 4 runs outside EF Core's transaction, because PostgreSQL needs its new enum value committed before version 6. ([#62](https://github.com/sujanto-gaws/KopiQueue/issues/62))
- Migrate on startup (FR-MIG-07): `KopiQueueOptions.MigrateOnStartup`, off by default, migrates the schema when the host starts, before any hosted service starts. If the migration fails, the host doesn't start. A database newer than the library is left alone with a warning. ([#62](https://github.com/sujanto-gaws/KopiQueue/issues/62))
- Log events keep their IDs, levels and names from release to release (FR-OBS-02). A test now checks this, and the design (§10) lists the ID ranges. No released ID changed. ([#59](https://github.com/sujanto-gaws/KopiQueue/issues/59))
- A [user guide](https://github.com/sujanto-gaws/KopiQueue/wiki) in the GitHub wiki. It has a hello world, guides, pages for PostgreSQL and SQL Server, and a list of the main types. Its source is in `docs/wiki/`. ([#63](https://github.com/sujanto-gaws/KopiQueue/issues/63))

### Changed

- The public API is frozen (NFR-API-01): the stable API only grows until 2.0. The driver API (`KQ0001`) is still experimental and can change. ([#64](https://github.com/sujanto-gaws/KopiQueue/issues/64))
- **Breaking, from the API review** (NFR-API-01). Code written for `0.5.0-beta.1` that uses these needs changes ([#64](https://github.com/sujanto-gaws/KopiQueue/issues/64)):
  - **`JobDeleteManyAsync`** throws `ArgumentException` when no filter is set. Set the new `JobDeleteManyParams.AllJobs` to `true` to allow that. An empty `MetadataContains` doesn't count as a filter, because it matches every job.
  - **`InsertManyAsync` and `InsertManyFastAsync`** have separate overloads with and without a `DbTransaction`, as `InsertAsync` does. A `null` transaction now throws `ArgumentNullException`; before, the jobs were inserted and committed outside any caller's transaction. To insert without a transaction, leave the argument out.
  - **`KopiMigrator.MigrateAsync(MigrationDirection.Down)`** needs a `TargetVersion` (FR-MIG-02). Before, it went down one version, which on SQL Server deletes every job.
  - **`IKopiClient.QueueListAsync`** returns a `QueueListResult`, with the `Queues` and a `NextCursor` to pass as `After`.
  - **`AttemptError`** has `init` properties instead of a positional constructor and `Deconstruct`. `At`, `Attempt` and `Error` are required.
  - **`KopiQueueNotFoundException`** is now `KopiNotFoundException`.
  - **`PeriodicJob.Constructor`** is now `CreateRequest`, and the `PeriodicJob` constructor's parameter `createRequest`.
  - **`JobKindRegistry`:** only the static `GetKind` methods are still public.
  - **`KopiQueueBuilder`:** the `Workers`, `ArgsSerializer`, `RetryPolicy` and `PeriodicJobs` properties are no longer public. The methods that set them haven't changed.
  - **Other implementations of `IKopiClient`** need the new bulk insert overloads and the new `QueueListAsync` result. From 1.0, new methods have a default implementation.
- The requirements and the `QueuePauseAsync` and `JobCancelAsync` docs now describe how pauses and cancels work. Their behaviour hasn't changed ([#64](https://github.com/sujanto-gaws/KopiQueue/issues/64)):
  - **A fetch already in progress** may still take up to one batch of jobs on each client, including jobs inserted after the pause, and they run. This also applies to local pauses (FR-QUE-03).
  - **Without notifications,** a pause, resume or cancel reaches other clients within one poll interval plus the time of their polling reads before and after it (FR-QUE-04, FR-DB-05). The design lists what can add to this.
- A client that works jobs no longer starts if its `SystemTextJsonArgsSerializer` can't read a worker's args type (FR-DEF-06, NFR-COMP-06). Usually the type is missing from the app's `JsonSerializerContext`, or reflection-based JSON is turned off and no context is set. `StartAsync`, or the host's startup, lists every such kind and what to add. Before, the client started, and each of those jobs failed when its args were read. Custom serializers and insert-only clients aren't checked.
- The XML docs of the public API no longer refer to KopiQueue's internal documents, such as `FR-INS-01` or `design §5.6`. ([#63](https://github.com/sujanto-gaws/KopiQueue/issues/63))

### Fixed

- A cancel of a running job is no longer missed if it arrives while the fetch that took the job is still in progress (FR-ERR-06). The job was already running in the database, but the client didn't have it yet and ignored the cancel. With notifications, the worker's `CancellationToken` might then never be cancelled for it. Now it's cancelled before the worker starts.
- SQL Server: on a small jobs table, saving jobs' results no longer affects other jobs. SQL Server could scan the whole table for it, and lock jobs it wasn't changing:
  - **Other transactions could hold it up.** For example, results weren't saved while another transaction had a newly inserted job it hadn't committed.
  - **A fetch at the same moment could skip an available job,** which then waited for another fetch, at the latest the next poll. With a long `FetchPollInterval`, that could take minutes.
  - The statement now always seeks by job ID. So does the rescuer's update, which could also scan, and the scheduler's.

## [0.5.0-beta.1] - 2026-11-28

Milestone M5: the SQL Server driver (`KopiQueue.SqlServer`, SQL Server 2019 or later), which passes the same conformance and integration suites as PostgreSQL. Configuration alone moves both samples between the two databases. PostgreSQL's schema is unchanged, so upgrading needs no migration there. `0.4.0-beta.1` was not published ([#84](https://github.com/sujanto-gaws/KopiQueue/issues/84)), so upgrading from `0.1.0-alpha.1` also brings in the changes listed under it.

### Added

- SQL Server schema and migrations (FR-MIG-01, FR-MIG-02, FR-MIG-05, FR-MIG-06, FR-DB-02), the first part of the SQL Server driver (M5):
  - **Entry point:** `SqlServerDriver(connectionString, SqlServerDriverOptions)` with `CreateMigrator()`, the same `KopiMigrator` as on PostgreSQL. Insert, fetch and the rest of the driver follow in later M5 tasks.
  - **Schema:** the `main` line, version 1, creates `kopi_job`, `kopi_leader`, `kopi_queue` and `kopi_migration` (design §4.4). The schema defaults to `dbo` and the prefix to `kopi_`. Two prefixes can share a schema.
  - **Names compare as on PostgreSQL:** kinds, queues and states are case-sensitive whatever the database's collation.
  - **Concurrent runs:** they serialise on a session-owned `sp_getapplock` lock for the schema and prefix. Each migration runs in its own transaction with its version row.
  - **Batches:** a migration script may hold several batches separated by `GO` lines.
  - **Session check:** every migrator session first checks its SET options and the database's compatibility level (150 or later). It throws `KopiQueueConfigurationException`, naming each wrong setting, instead of failing later on a filtered index.
  - **Application name:** connections get `Application Name=KopiQueue` unless the connection string names an application.
  - ([#47](https://github.com/sujanto-gaws/KopiQueue/issues/47))
- SQL Server driver foundations (FR-DB-02, FR-INS-02):
  - **`SqlServerDriver` is an `IKopiDriver`.** It has no listener, so clients on it poll (FR-DB-04), and it caps statements at 1,000 rows.
  - **Caller transactions:** `GetExecutor(DbTransaction)` takes a `SqlTransaction` and runs in it. Another client's transaction throws `ArgumentException`; a completed one throws `InvalidOperationException`.
  - **Session check:** the executor checks the SET options and compatibility level of the sessions it runs on, as the migrator does.
  - **Rows:** jobs and queues are read with UTC times, and with tags, attempted-by and errors as lists.
  - Only reading a job by ID and a queue by name works so far. The other operations follow in later M5 tasks and throw `NotSupportedException` until then.
  - ([#48](https://github.com/sujanto-gaws/KopiQueue/issues/48))
- SQL Server insert, fetch and complete (FR-INS-04, FR-EXE-01, FR-EXE-02, FR-EXE-06):
  - **Insert:** `JobInsertManyAsync` and `JobInsertFastAsync` insert OPENJSON batches of up to 1,000 rows per statement. Ids follow the input order. A larger batch is split into several statements but stays all-or-nothing. Unique jobs follow in plan task 5.4.
  - **Fetch:** `JobGetAvailableAsync` locks and starts due jobs with `UPDLOCK, READPAST, ROWLOCK, FORCESEEK` (design §8.1), skipping jobs that another transaction holds and uncommitted inserts without waiting. It keeps the newest `MaxAttemptedBy` client IDs.
  - **Complete:** `JobSetStateIfRunningManyAsync` behaves as on PostgreSQL. Only running jobs change, a job asked to cancel is cancelled instead of retried, errors are appended, and metadata is merged at the top level as `jsonb ||` does.
  - ([#49](https://github.com/sujanto-gaws/KopiQueue/issues/49))
- SQL Server unique jobs (FR-UNQ-02, FR-UNQ-03, FR-UNQ-05, ADR-011):
  - **Duplicates:** a unique job whose key another job holds in its unique states returns that job, unchanged and flagged as skipped. Nothing fails, so a caller's transaction stays usable.
  - **Waiting:** a second transaction inserting the same key waits for the first. It gets the job if the first commits, and inserts its own if the first rolls back. Different keys never wait for each other.
  - **Batches:** a batch inserts each key once, keeps the input order for the jobs it inserts, and takes its key locks in key order, so concurrent batches don't deadlock.
  - **SNAPSHOT callers** see the latest committed holder.
  - ([#50](https://github.com/sujanto-gaws/KopiQueue/issues/50))
- SQL Server `InsertManyFastAsync` no longer returns the inserted rows from the database, only their count, which makes it about 15% faster than `InsertManyAsync`. A large insert in an open transaction holds row locks only, so workers fetching from any queue are not blocked (FR-INS-04, ADR-014, [#51](https://github.com/sujanto-gaws/KopiQueue/issues/51)).
- The SQL Server driver now runs leader election, the scheduler, rescuer and cleaners, queue management, and the job admin API: list, cancel, delete, delete many and retry (FR-MNT-*, FR-ADM-*, [#52](https://github.com/sujanto-gaws/KopiQueue/issues/52)).
  - **Metadata filters:** `MetadataContains` matches as PostgreSQL's `@>` does: nested objects, arrays as sets, numbers by value, exact strings and keys.
  - **Statement size:** no maintenance statement touches more than 1,000 rows, so none escalates to a table lock. Larger batches run as several statements in one transaction.
  - **Scheduler batches:** on drivers that limit rows per statement, the scheduler's batches are capped at that limit. A full batch still runs again at once.
  - **Without LISTEN/NOTIFY:** pause, resume, leader resignation and retried jobs reach other SQL Server clients at their next poll.
- SQL Server control paths and the EF Core commit interceptor (FR-DB-04, FR-DB-05, [#53](https://github.com/sujanto-gaws/KopiQueue/issues/53)):
  - **External cancel on SQL Server:** a cancel reaches a job running on another client within its `FetchPollInterval`, as pauses and resumes already did. The SQL Server driver now supports every operation.
  - **`AddKopiQueueCommitInterceptor()`** on `DbContextOptionsBuilder` (`KopiQueue.EntityFrameworkCore`): when a context's transaction with jobs commits through EF Core, the inserting client's producers fetch them at once instead of at their next poll. Inserts, bulk inserts and retries in the transaction count; a rollback wakes nothing. It's the fast path on SQL Server and saves a round trip on PostgreSQL.
- The SQL Server driver passes the driver conformance suite with READ_COMMITTED_SNAPSHOT off and on, and with SNAPSHOT isolation on callers' transactions and on pooled sessions (FR-DB-06, NFR-REL-06, [#54](https://github.com/sujanto-gaws/KopiQueue/issues/54)):
  - **Fixed: update conflicts under SNAPSHOT.** Leader election, queue creation and the other statements that don't use `READPAST` could abort with error 3960 when a pooled session carried SNAPSHOT isolation, which survives SqlClient's pool reset. Every statement now runs at READ COMMITTED for its own batch.
  - **Fixed: locking scans in two deletes.** The job cleaner and `JobDeleteManyAsync` could scan the job table under locks when deleting 1,000 jobs. They now seek.
- **`samples/MinimalApi.EfCore`** ([#54](https://github.com/sujanto-gaws/KopiQueue/issues/54)): an ASP.NET Core minimal API that saves orders with EF Core and inserts their confirmation jobs in the same transaction (FR-INS-03), with the commit interceptor. It runs on PostgreSQL or SQL Server by configuration alone.
- **SQL Server benchmarks** (`bench/KopiQueue.Benchmarks`; NFR-PERF-07, [#55](https://github.com/sujanto-gaws/KopiQueue/issues/55)), run weekly by the new `bench` workflow. Report: `docs/benchmarks/sqlserver-m5.md`. What they found made the SQL Server driver cheaper before its first release:
  - The unique index covers only jobs with a unique key, so other jobs' state changes leave it alone. A fetch costs about 22 logical reads a job instead of 30, and an insert about 11 instead of 14.
  - Completing jobs no longer reads them a second time when every one of them changed, which is the usual case: about 22 reads a job instead of 36.
- **`UseSqlServer`** on `KopiQueueBuilder` (`KopiQueue.SqlServer`; FR-HST-04, FR-DB-03, [#54](https://github.com/sujanto-gaws/KopiQueue/issues/54)): `AddKopiQueue(kq => kq.UseSqlServer(connectionString))`, or `UseSqlServer(sp => ...)` to read the connection string from the application's services. The WorkerService sample runs on SQL Server with `Sample:Database=SqlServer`.
- The SQL Server driver passes the client integration suites, which now run on both drivers: working clients, retries, stopping, leadership, maintenance, pause, cancel, the admin API, periodic and unique jobs (FR-DB-06, [#54](https://github.com/sujanto-gaws/KopiQueue/issues/54)):
  - **Fixed: `StopAsync` could throw on SQL Server.** When stopping cancelled a leader's lease renewal in flight, SqlClient can report the cancelled command as a `SqlException` rather than a cancellation, and the leader election let it escape the stop. Every background loop now treats an error during its own stop as the stop, so a normal shutdown neither throws nor logs failures.

## [0.4.0-beta.1] - 2026-11-27

Milestones M2 to M4: execution, leadership and maintenance, unique and periodic jobs, and the admin API. `0.2.0-alpha.1` and `0.3.0-alpha.1` were not released ([#82](https://github.com/sujanto-gaws/KopiQueue/issues/82), [#83](https://github.com/sujanto-gaws/KopiQueue/issues/83)), so this release lists their changes too. Upgrading from 0.1.0-alpha.1: finalised jobs are now deleted after a retention, see the job cleaner below.

### Added

- Args-level default insert options (FR-DEF-05):
  - An args type implementing `IJobArgsWithInsertOptions` supplies its own queue, priority, attempts, tags, metadata and uniqueness.
  - Each option an insert sets still wins.
  - ([#45](https://github.com/sujanto-gaws/KopiQueue/issues/45))
- Admin API (FR-ADM-01 to FR-ADM-05, FR-ERR-07):
  - **`JobGetAsync`.**
  - **`JobListAsync`:** filters by IDs, kinds, queues, states, priorities and metadata; sorts by ID or one of the job's times, either way; keyset pages through `NextCursor`.
  - **`JobDeleteAsync`:** refuses a running job.
  - **`JobDeleteManyAsync`.**
  - **`JobRetryAsync`:** makes a scheduled, retryable or finalised job available now.
  - **Transaction variants:** every admin call that changes data has an overload taking the caller's transaction, the queue calls included.
  - ([#44](https://github.com/sujanto-gaws/KopiQueue/issues/44))
- Periodic jobs (FR-PER-01 to FR-PER-04):
  - **Schedules:** `PeriodicSchedule.Every(interval)`, or `PeriodicSchedule.Cron(expression, timeZone)` on Cronos (5 or 6 fields, macros, River's `CRON_TZ=` prefix).
  - **Jobs:** `PeriodicJob`, with `RunOnStart` and `Id`.
  - **Registration:** `KopiClientOptions.PeriodicJobs` and `KopiQueueBuilder.AddPeriodicJob`. At runtime, `KopiClient.PeriodicJobs` adds and removes jobs.
  - **Leader only:** only the leader inserts them, each tick once, also across a change of leader. A new leader catches up a recent tick the previous one may have missed.
  - **Metadata:** inserted jobs carry `"periodic": true`.
  - ([#43](https://github.com/sujanto-gaws/KopiQueue/issues/43))
- Unique jobs (FR-UNQ-01 to FR-UNQ-06):
  - **Options:** `InsertOptions.Unique` takes a `UniqueOptions` (`ByArgs`, `ByPeriod`, `ByQueue`, `ByState`, `ExcludeKind`). Options with nothing set enforce nothing, as in River.
  - **Marked members:** `[UniqueKey]` limits `ByArgs` to the marked members, under the JSON names the serialiser writes (`IJobArgsSerializer.GetUniqueMemberNames`).
  - **Encoding:** `KopiClientOptions.UniqueArgsEncoding` chooses how arg values are written into the key.
  - **Duplicates:** a duplicate insert returns the job that holds the key, with `UniqueSkippedAsDuplicate` set, and inserts nothing, singly and in `InsertManyAsync`, including duplicates within one batch.
  - **Enforcement:** PostgreSQL enforces the key with River's partial unique index, so KopiQueue and River producers that share a database dedupe against each other.
  - **Fast insert:** `InsertManyFastAsync` rejects unique jobs.
  - ([#42](https://github.com/sujanto-gaws/KopiQueue/issues/42))
- Unique key builder and unique-states bitmask (FR-UNQ-01, FR-UNQ-04, FR-UNQ-06), the groundwork for unique jobs (M4). It reproduces all 22 unique keys River v0.51.2 computed in spike 0.8. DQ-8 is decided: arg values are re-encoded as Go's `encoding/json` writes them, so the key doesn't depend on how the args were serialised, and .NET and Go producers of the same args share a key. Nothing public changes yet; unique inserts arrive with task 4.2. ([#41](https://github.com/sujanto-gaws/KopiQueue/issues/41), [#79](https://github.com/sujanto-gaws/KopiQueue/issues/79))
- External job cancel (FR-ERR-06, FR-ADM-05, FR-DB-05): `IKopiClient.JobCancelAsync(id)`, and an overload that takes the caller's `DbTransaction`, so the cancel commits or rolls back with it. They return the job's row after the call and throw `KopiQueueNotFoundException` for an unknown id.
  - A job that has not started is cancelled at once and never runs.
  - A running job gets `metadata.cancel_attempted_at`, and the client running it cancels the worker's `CancellationToken`: through a `river_control` notification, or within `FetchPollInterval` without notifications. A worker that then throws, its token's `OperationCanceledException` included, cancels the job for good with that exception as its error. A worker that returns completes it. A retry, snooze or interruption recorded after the cancel becomes `cancelled`.
  - A finalised job is returned as it is.
  - The driver API gains `IKopiExecutor.JobCancelAsync` and `JobListCancelAttemptedAsync` (experimental, `KQ0001`). ([#39](https://github.com/sujanto-gaws/KopiQueue/issues/39))
- Job cleaner (FR-MNT-04): the leader deletes completed, cancelled and discarded jobs once their `finalized_at` is older, by the database's clock, than their state's retention. It runs every 30 seconds, in batches of up to 1,000, oldest first. New options `KopiClientOptions`/`KopiQueueOptions.CompletedJobRetention` (default 24 hours), `CancelledJobRetention` (24 hours) and `DiscardedJobRetention` (7 days). Each is positive, or `null` to keep that state's jobs forever. Jobs in other states are never deleted. Rows another transaction holds are skipped and deleted by a later batch. Deleting a completed unique job frees its unique slot. **Upgrade note:** finalised jobs used to stay forever; with the defaults, the leader now deletes them. Set the retentions to `null` to keep the old behaviour. The driver API gains `IKopiExecutor.JobDeleteFinalizedAsync` and `JobDeleteFinalizedParams` (experimental, `KQ0001`). ([#37](https://github.com/sujanto-gaws/KopiQueue/issues/37))
- Rescuer (FR-MNT-03, NFR-REL-02): the leader rescues jobs left `running` by a client that crashed or lost its connection, every minute in batches of up to 1,000. A job is stuck once its attempt is older, by the database's clock, than `KopiClientOptions.RescueStuckJobsAfter` (default `JobTimeout` + 1 hour, and at least the worker's own timeout). A job with no timeout is never rescued by age. A stuck job with attempts left is retried by the same rules as a failed attempt; one without is discarded. Either way the stuck attempt counts and an error says why. A job whose kind this client has no worker for is rescued with the client's defaults, not discarded. Only a job still running the attempt the rescuer read is changed. Delivery is at least once: the stuck attempt may still be running somewhere, so `RescueStuckJobsAfter` also bounds how long a job may run. The driver API gains `IKopiExecutor.JobListStuckAsync`, `JobRescueManyAsync`, `JobListStuckParams`, `JobListStuckResult` and `JobRescueParams` (experimental, `KQ0001`); `KopiQueueOptions` gains `RescueStuckJobsAfter`. ([#36](https://github.com/sujanto-gaws/KopiQueue/issues/36))
- Scheduler (FR-SCH-01, FR-SCH-02, FR-MNT-02): the leader makes due `scheduled` and `retryable` jobs `available`, by the database's clock, every `KopiClientOptions.SchedulerInterval` (default 5 s, ±10% jitter) in batches of up to 10,000, skipping rows another transaction holds. Each queue that got jobs is notified once, on commit. A retryable unique job whose slot a duplicate took while it waited is discarded, with an error saying why. The executor uses the same interval for retries and snoozes it makes available at once. The driver API gains `IKopiExecutor.JobScheduleAsync`, `JobScheduleParams` and `JobScheduleResult` (experimental, `KQ0001`); `KopiQueueOptions` gains `SchedulerInterval`. ([#35](https://github.com/sujanto-gaws/KopiQueue/issues/35))
- Queues, pause and resume (FR-QUE-02..04, FR-ADM-04, FR-DB-05): clients create the rows of the queues they work and mark them worked every minute. `IKopiClient` gains `QueueGetAsync`, `QueueListAsync`, `QueuePauseAsync`, `QueueResumeAsync` (`"*"` for all queues; `QueuePauseOptions.LocalOnly` for this client only) and `QueueUpdateAsync`, with `QueueRow`, `QueueListParams` and `KopiQueueNotFoundException`. A paused queue fetches nothing while its running jobs finish; the pause reaches other clients at once by notification, or within `FetchPollInterval` without one, and works both ways with River clients on the same schema. The driver API gains the queue operations (experimental, `KQ0001`). `QueueRetention` must now be at least 5 minutes. ([#38](https://github.com/sujanto-gaws/KopiQueue/issues/38))
- Queue cleaner (FR-MNT-05): the leader deletes the queue rows of queues no client has worked for `KopiClientOptions.QueueRetention` (default 24 hours; `null` keeps them), every minute in batches of up to 1,000. Their jobs are not touched. The driver API gains `IKopiExecutor.QueueDeleteExpiredAsync` and `QueueDeleteExpiredParams` (experimental, `KQ0001`); `KopiQueueOptions` gains `QueueRetention`. ([#37](https://github.com/sujanto-gaws/KopiQueue/issues/37))
- Maintenance (FR-MNT-07): the leader runs maintenance services in bounded batches of one statement each, repeating at once while batches are full and otherwise waiting the service's interval with ±10% jitter. They stop, and are waited for, before a leader that loses its lease steps down. The scheduler, rescuer and cleaners that run on it follow. ([#34](https://github.com/sujanto-gaws/KopiQueue/issues/34))
- Leader election (FR-MNT-01): a client that works jobs now competes for the leader lease in `river_leader`, which maintenance will run under from 0.3.0. It tries every `KopiClientOptions.ElectInterval` (default 5 s) and renews a lease of `LeaderTtl` (default 15 s, at least twice the interval). A leader that cannot renew steps down while a third of its lease is left, before another client can take over. On `StopAsync` it resigns and announces it on `<schema>.river_leadership` as River does, so another client, KopiQueue or River, takes over at once. A crashed leader is replaced once its lease expires. The driver API gains `IKopiExecutor.LeaderAttemptElectAsync`, `LeaderAttemptReelectAsync`, `LeaderResignAsync` and `LeaderElectParams` (experimental, `KQ0001`). `ClientId` is now limited to 127 characters. `KopiQueueOptions` gains `ElectInterval` and `LeaderTtl`. ([#33](https://github.com/sujanto-gaws/KopiQueue/issues/33))
- Hosting (FR-HST-01, -02, -04): `services.AddKopiQueue(kq => ...)` in `KopiQueue.Hosting` registers the client (as `KopiClient` and `IKopiClient`) and a hosted service that starts it with the host and stops it gracefully on shutdown. `KopiQueueBuilder` sets the driver, queues, workers (`AddWorker<TArgs, TWorker>()`), args serialiser (`UseJsonContext`) and retry policy; `BindConfiguration("KopiQueue")` binds `KopiQueueOptions` (queues, timeouts, modes) from configuration with source-generated binding, so it works in trimmed and Native AOT apps. An invalid configuration, or a missing driver, fails host startup with every problem listed. `KopiQueue.Npgsql` adds `UseNpgsql()` (the `NpgsqlDataSource` from DI), `UseNpgsql(dataSource)` and `UseKeyedNpgsql(key)`. New sample: `samples/WorkerService`. ([#29](https://github.com/sujanto-gaws/KopiQueue/issues/29))
- Working jobs (FR-HST-03, FR-DEF-06): `KopiClient.StartAsync` and `StopAsync` run the configured queues. `KopiClientOptions` gains `Queues` (with `QueueOptions.MaxWorkers`), `Workers`, `Services`, `LoggerFactory`, `ClientId`, `JobTimeout`, `RetryPolicy`, `FetchPollInterval`, `FetchCooldown`, `FetchBatchMax`, `NotificationMode` (`Auto`, `ListenNotify`, `PollOnly`), `CompleterMode` (`Batch`, `Async`, `Inline`), `SoftStopTimeout` and `HardStopGrace`. An invalid configuration fails `StartAsync` with `KopiQueueConfigurationException` before anything starts. `StopAsync` stops fetching, waits for running jobs until its token fires or `SoftStopTimeout` passes, then cancels them (they run again later without using an attempt), writes the pending outcomes and closes the notifier. A client without queues or workers stays insert-only. Scheduled jobs and later retries wait for the scheduler in 0.3.0. ([#28](https://github.com/sujanto-gaws/KopiQueue/issues/28))
- Completion (FR-EXE-06, NFR-REL-03): the driver API gains `IKopiExecutor.JobSetStateIfRunningManyAsync` and `JobSetStateParams` (experimental, `KQ0001`), River's statement for recording finished attempts: only jobs still running change, and a job whose cancellation was asked for while it ran ends cancelled. The client's internal completer writes outcomes in batches of up to 2,000 every 50 ms by default (or one by one, or inline), retries with backoff while the database is down, slows the producers down when it falls behind, and reports a completion only once it is stored. ([#27](https://github.com/sujanto-gaws/KopiQueue/issues/27))
- Job control and retries (FR-ERR-01..04): `throw JobControl.Cancel(reason)` from a worker cancels its job for good, and `throw JobControl.Snooze(delay)` runs it again later without using an attempt, counting snoozes in the job's `snoozes` metadata as River does. `JobCancelException` and `JobSnoozeException` are recognised even when wrapped. `IRetryPolicy` decides when a failed job runs again; `DefaultRetryPolicy` waits `n^4` seconds ±10% after the `n`th error, at most `MaxDelay` (default 24 hours). ([#26](https://github.com/sujanto-gaws/KopiQueue/issues/26))
- Job execution (FR-DEF-03, FR-EXE-05, FR-EXE-07, FR-EXE-08): the client's internal executor runs each fetched job in a new DI scope, with its args deserialised and its worker resolved there, under the worker's `Timeout` or the client's default of 1 minute. An exception or a timeout fails the attempt: the error is recorded with its message and stack trace, and the job is retried after the worker's `NextRetry` or the default backoff (`n^4` seconds for the `n`th error, ±10%, at most 24 hours) until its attempts run out, when it is discarded; a retry due within 5 s makes the job available at once. A hard stop interrupts the job instead: it runs again without using an attempt. These are River's rules, so jobs move the same way whichever library works them. Nothing a worker throws reaches the host. A job of a kind this client has no worker for is retried the same way, so during a rolling deploy another client can take it (DQ-3). ([#25](https://github.com/sujanto-gaws/KopiQueue/issues/25), [#75](https://github.com/sujanto-gaws/KopiQueue/issues/75))
- Fetching (FR-EXE-01..04): the driver API gains `IKopiExecutor.JobGetAvailableAsync` and `JobGetAvailableParams` (experimental, `KQ0001`). On PostgreSQL it locks due, available jobs of one queue with `FOR UPDATE SKIP LOCKED`, in `priority, scheduled_at, id` order, and starts them for the fetching client, so concurrent clients never get the same job. The client's internal per-queue producer fetches on insert notifications, on its own client's inserts and on a 1 s poll, never runs more than the queue's `MaxWorkers` jobs at once, fetches again at once after a full batch, and on stop waits for running jobs before cancelling them. Producers run jobs once the executor lands. ([#24](https://github.com/sujanto-gaws/KopiQueue/issues/24))
- Notifications (FR-EXE-03, FR-DB-04, NFR-REL-04a): the driver API gains `IKopiDriver.CreateListener()`, `IKopiListener`, `IKopiListenerConnection`, `NotificationTopic` and `KopiNotification` (experimental, `KQ0001`). The PostgreSQL driver listens on the River channels `<schema>.river_insert`, `river_control` and `river_leadership` over its own non-pooled connection, cloned from the data source with its credentials, with a TCP keep-alive that finds a silently dead connection in about twice `NpgsqlDriverOptions.NotifierKeepAlive` (default 5 s). `NpgsqlDriverOptions.NotifierConnectionString` routes that connection around PgBouncer or a proxy. A schema name too long for its channels (over 46 bytes) disables notifications instead of losing them silently. The client's internal notifier reconnects with backoff and wakes every subscriber after each reconnect; pooled inserts also wake the client's own producers directly. Producers start using both with the next task. ([#23](https://github.com/sujanto-gaws/KopiQueue/issues/23))
- Workers (FR-DEF-02, FR-DEF-04, FR-DEF-06): `IWorker<TArgs>` and the `Worker<TArgs>` base class with `WorkAsync(Job<TArgs>, CancellationToken)` and overridable `Timeout` and `NextRetry`; `Job<TArgs>`, the fetched row with its deserialised args; and `WorkerRegistry`, one worker per kind, added as a type created in each job's DI scope (`Add<TArgs, TWorker>()`, or `Add<TWorker>()` outside trimmed and AOT apps) or as a shared instance. Duplicate kinds, missing or invalid kinds and abstract worker types fail at registration with `KopiQueueConfigurationException`. Nothing runs workers yet; the executor follows in 0.2.0-alpha. ([#22](https://github.com/sujanto-gaws/KopiQueue/issues/22))

### Changed

- Clean-room (ADR-008): River is a reference only, and KopiQueue's tests and CI no longer run a River client or River's CLI. The River interop suite (`RiverInteropTests`, `tests/compat/go`), the tests that ran River's CLI against the main line, and the spike 0.8 Go harness are removed, and CI no longer installs Go. The migration tests still compare every version, up and down, with the catalog goldens recorded from River v0.51.2. The state-bitmask check now compares against a recorded truth table.
- Requirements 0.5: a worker no longer sets a `MaxAttempts` default (FR-DEF-04); per-type defaults come from the args type (FR-DEF-05). DQ-1 is closed: `WorkAsync` returns `Task`. ([#22](https://github.com/sujanto-gaws/KopiQueue/issues/22), [#73](https://github.com/sujanto-gaws/KopiQueue/issues/73))

### Fixed

- Concurrent bulk inserts of the same unique jobs in different orders no longer deadlock on PostgreSQL. Rows are inserted in unique-key order, while inserted jobs keep ids in input order. ([#145](https://github.com/sujanto-gaws/KopiQueue/pull/145))

## [0.1.0-alpha.1] - 2026-11-26

First preview (milestone M1, schema and insert): migrate a PostgreSQL database to the River-compatible schema and insert jobs, alone, in bulk, or in the caller's Npgsql or EF Core transaction. Workers and job execution come in 0.2.0-alpha.

### Added

- Driver conformance suite (FR-DB-06, ADR-012): `DriverConformanceTests<TFixture>` holds the insert and migration cases every driver must pass, and the PostgreSQL driver passes them. A new driver adds a fixture and a one-line subclass. ([#21](https://github.com/sujanto-gaws/KopiQueue/issues/21))
- Args serialisation (NFR-COMP-06): `IJobArgsSerializer` and `SystemTextJsonArgsSerializer`, made from a `JsonSerializerContext` for trimmed and Native AOT apps, from `JsonSerializerOptions`, or the reflection-based `Default`; set through the new `KopiClientOptions.ArgsSerializer`. `KopiClientOptions` also takes the `TimeProvider`, which replaces `KopiClient`'s `timeProvider` constructor parameter. ([#20](https://github.com/sujanto-gaws/KopiQueue/issues/20))
- `KopiQueue.EntityFrameworkCore`: `InsertAsync`, `InsertManyAsync` and `InsertManyFastAsync` extension methods that insert jobs in a `DbContext`'s current transaction, so they commit or roll back with its changes. Provider-neutral (EF Core Relational only); a context without a transaction is rejected. ([#19](https://github.com/sujanto-gaws/KopiQueue/issues/19))
- Insert-only use (FR-INS-08): `KopiClient` inserts with no queues, workers or start step, and holds no connection or background work between inserts, so a web front-end can share one client or create one per request. ([#18](https://github.com/sujanto-gaws/KopiQueue/issues/18))
- Bulk insert: `InsertManyAsync` returns the stored jobs in order, and `InsertManyFastAsync` uses PostgreSQL binary `COPY` and returns the count. Both take `InsertRequest(args, options)` items of any job types, validate every job before inserting any, are all-or-nothing, and notify each queue once on commit. ([#17](https://github.com/sujanto-gaws/KopiQueue/issues/17))
- `KopiClient` and `IKopiClient` with `InsertAsync`, on a pooled connection or inside the caller's transaction, returning `InsertResult<TArgs>`. On PostgreSQL the insert notifies `<schema>.river_insert` for each queue with available jobs, in the same transaction, so listeners hear of it only on commit. ([#16](https://github.com/sujanto-gaws/KopiQueue/issues/16))
- Job model: the `IJobArgs` marker and `[JobKind]` attribute; `JobKindRegistry` (kind lookup, duplicate-kind detection); `InsertOptions` (`Queue`, `Priority`, `ScheduledAt`, `MaxAttempts`, `Tags`, `Metadata`) with `InsertDefaults`, validated before insert; `KopiQueueConfigurationException`. ([#15](https://github.com/sujanto-gaws/KopiQueue/issues/15))
- Driver API (experimental, `KQ0001`): `IKopiDriver`, `IKopiExecutor` with `JobInsertManyAsync` and `JobGetByIdAsync`, and `DriverCapabilities`, plus the job model `JobRow`, `JobState` and `AttemptError`. PostgreSQL driver `NpgsqlDriver` with `NpgsqlDriverOptions` (`Schema`, `TablePrefix`), on pooled connections or a caller's transaction. ([#14](https://github.com/sujanto-gaws/KopiQueue/issues/14))
- Migrator API: `KopiMigrator` with `MigrateAsync` (up or down, target version, dry run, lock timeout), `GetVersionsAsync` and `ValidateAsync`. For PostgreSQL, create one with `new NpgsqlDriver(dataSource, options).CreateMigrator()`. ([#13](https://github.com/sujanto-gaws/KopiQueue/issues/13))
- PostgreSQL: the River-compatible migration line `main`, versions 1–8, matching River v0.51.2. Every version leaves the same catalog as River's CLI, up and down, so KopiQueue and River can each continue a schema the other migrated. Works with a custom schema and table prefix. ([#12](https://github.com/sujanto-gaws/KopiQueue/issues/12))
- Migration engine: embedded, versioned up/down SQL per migration line, a lock so concurrent runners apply each version once, and one transaction per migration together with its version row. Failures raise `KopiQueueMigrationException`. ([#11](https://github.com/sujanto-gaws/KopiQueue/issues/11))

[Unreleased]: https://github.com/sujanto-gaws/KopiQueue/compare/v0.6.0-beta.1...HEAD
[0.6.0-beta.1]: https://github.com/sujanto-gaws/KopiQueue/compare/v0.5.0-beta.1...v0.6.0-beta.1
[0.5.0-beta.1]: https://github.com/sujanto-gaws/KopiQueue/compare/v0.4.0-beta.1...v0.5.0-beta.1
[0.4.0-beta.1]: https://github.com/sujanto-gaws/KopiQueue/compare/v0.1.0-alpha.1...v0.4.0-beta.1
[0.1.0-alpha.1]: https://github.com/sujanto-gaws/KopiQueue/releases/tag/v0.1.0-alpha.1

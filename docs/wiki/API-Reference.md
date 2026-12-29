This page lists the main types in each package. **For every type and member, use the [full API reference](https://sujanto-gaws.github.io/KopiQueue/)**, which covers the latest release, or the documentation in your editor, which comes with the packages.

Each package's public API is also listed in the `PublicAPI` files linked below. Entries move from each package's `Unshipped` file to its `Shipped` file when they're frozen.

## `KopiQueue`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue/PublicAPI.Unshipped.txt)

| Types | What they're for | Guide |
|---|---|---|
| `IKopiClient`, `KopiClient`, `KopiClientOptions` | Inserting, managing and working jobs | [Jobs and workers](Jobs-and-Workers) |
| `IJobArgs`, `JobKindAttribute`, `IJobArgsWithInsertOptions` | Defining jobs | [Jobs and workers](Jobs-and-Workers#define-the-args) |
| `IWorker<TArgs>`, `Worker<TArgs>`, `Job<TArgs>`, `WorkerRegistry` | Working jobs | [Jobs and workers](Jobs-and-Workers#write-the-worker) |
| `InsertOptions`, `InsertDefaults`, `InsertRequest`, `InsertResult` | Inserting jobs | [Inserting jobs](Inserting-Jobs) |
| `JobRow`, `JobState`, `AttemptError` | A stored job, its state and its errors | [Job states](Errors-Retries-and-Cancellation#job-states) |
| `JobControl`, `IRetryPolicy`, `DefaultRetryPolicy`, `IJobErrorHandler` | Cancelling, snoozing, retries and errors | [Errors, retries and cancellation](Errors-Retries-and-Cancellation) |
| `UniqueOptions`, `UniqueKeyAttribute`, `UniqueArgsEncoding` | Preventing duplicate jobs | [Unique jobs](Unique-Jobs) |
| `PeriodicJob`, `PeriodicSchedule`, `PeriodicJobBundle` | Jobs that run on a schedule | [Periodic jobs](Periodic-Jobs) |
| `KopiQueueBuilder`, `KopiQueueOptions`, `QueueOptions` | Queues and settings | [Queues and configuration](Queues-and-Configuration) |
| `QueueRow`, `QueueListParams`, `QueueListResult`, `QueuePauseOptions` | Managing queues | [Pause and resume a queue](Queues-and-Configuration#pause-and-resume-a-queue) |
| `JobListParams`, `JobListResult`, `JobDeleteManyParams` | Finding and deleting jobs | [Managing jobs](Managing-Jobs) |
| `IJobInsertMiddleware`, `IWorkerMiddleware` | Running code around inserts and attempts | [Middleware](Middleware) |
| `KopiEvent`, `KopiEventKind`, `KopiEventSubscription`, `KopiQueueDiagnostics` | Events, metrics and traces | [Observability](Observability) |
| `KopiNotFoundException`, `KopiQueueConfigurationException`, `KopiQueueJobRunningException`, `KopiQueueMigrationException` | KopiQueue's errors | |

**In `KopiQueue.Migrations`:** `KopiMigrator`, `MigrationDirection` and `MigrateOptions` are for [schema migrations](Schema-Migrations#in-code).

**In `KopiQueue.Serialization`:** `IJobArgsSerializer` and `SystemTextJsonArgsSerializer` control how args are stored. For trimming and Native AOT, see [Jobs and workers](Jobs-and-Workers#trimming-and-native-aot).

## `KopiQueue.Npgsql`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.Npgsql/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.Npgsql/PublicAPI.Unshipped.txt) · [Guide](PostgreSQL)

`NpgsqlDriver`, `NpgsqlDriverOptions`, `UseNpgsql` and `UseKeyedNpgsql`.

## `KopiQueue.SqlServer`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.SqlServer/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.SqlServer/PublicAPI.Unshipped.txt) · [Guide](SQL-Server-and-Azure-SQL)

`SqlServerDriver`, `SqlServerDriverOptions` and `UseSqlServer`.

## `KopiQueue.Hosting`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.Hosting/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.Hosting/PublicAPI.Unshipped.txt) · [Guide](Queues-and-Configuration)

`AddKopiQueue` (one for the client, and one for [health checks](Observability#health-checks)) and `BindConfiguration`.

## `KopiQueue.EntityFrameworkCore`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.EntityFrameworkCore/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.EntityFrameworkCore/PublicAPI.Unshipped.txt) · [Guide](EF-Core)

- **[Inserting jobs](Inserting-Jobs#with-ef-core):** `InsertAsync`, `InsertManyAsync` and `InsertManyFastAsync` with a `DbContext`, and `AddKopiQueueCommitInterceptor`
- **[Migrations](Schema-Migrations#ef-core-migrations):** `AddKopiQueueSchema` and `RemoveKopiQueueSchema`

## `KopiQueue.OpenTelemetry`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.OpenTelemetry/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.OpenTelemetry/PublicAPI.Unshipped.txt) · [Guide](Observability#opentelemetry)

`AddKopiQueueInstrumentation`, for both tracing and metrics.

## `KopiQueue.Testing`

[Shipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.Testing/PublicAPI.Shipped.txt) · [Unshipped](https://github.com/sujanto-gaws/KopiQueue/blob/main/src/KopiQueue.Testing/PublicAPI.Unshipped.txt) · [Guide](Testing)

`FakeKopiClient`, `FakeInsertedJob`, `KopiClientAssertions`, `ExpectedJob`, `TestWorker`, `TestWorkResult`, `TestWorkOutcome` and `KopiAssertionException`.

## `KopiQueue.Cli`

This is a command-line tool, so it has no public API. See [Schema migrations](Schema-Migrations#the-kopi-tool).

## Driver API

The types in `KopiQueue.Drivers` are for building database drivers. **They're experimental until version 2.0 and can change in any release.** Using them causes a `KQ0001` compiler error unless you suppress it. Apps don't need them, because they only create a driver and pass it to KopiQueue.

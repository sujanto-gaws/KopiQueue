# KopiQueue — Technical Design

**Version:** 0.5 (draft) · **Date:** 2026-11-27 · **Related:** [Requirements](01-requirements.md), [Plan](03-plan.md)

---

## 1. Design principles

1. **The database is the coordinator.** All shared state, including leadership, lives in Postgres. Clients do not talk to each other except through LISTEN/NOTIFY, and notifications are only an optimisation: correctness never depends on them.
2. **Transactions are first-class.** Every operation that writes has a form that runs on a connection or transaction the caller owns.
3. **Small, set-based SQL.** Fetching, completing and maintenance are each one statement working on a batch.
4. **Bounded everything.** Batches, channels, retries and timeouts all have limits. Nothing grows without bound.
5. **Idiomatic .NET.** DI, Options, `ILogger`, `CancellationToken`, `IAsyncDisposable`, `System.Threading.Channels`.
6. **Pluggable at clear seams.** These parts can be replaced: driver, serializer, retry policy, middleware, error handler, clock. Everything else is internal.

## 2. Package layout

```
KopiQueue                      Core: client, options, job model, producers, executor, completer,
                               elector, maintenance, migrations runner, abstractions.
                               Depends on: Microsoft.Extensions.{DI,Logging,Options,Hosting}.Abstractions
KopiQueue.Npgsql               PostgreSQL driver (NpgsqlDataSource, COPY, LISTEN/NOTIFY). River-compatible schema.
KopiQueue.SqlServer            SQL Server / Azure SQL driver (Microsoft.Data.SqlClient, batched OPENJSON). Native KQ schema.
KopiQueue.Hosting              AddKopiQueue(), IHostedService, IConfiguration binding, health checks.
KopiQueue.EntityFrameworkCore  InsertAsync(DbContext ...), commit interceptor (local wake-up), migration helper.
                               Provider-neutral: picks the driver from the DbContext's connection type.
KopiQueue.OpenTelemetry        AddKopiQueueInstrumentation() for TracerProvider/MeterProvider.
KopiQueue.Testing              Assertions, TestWorker harness, fake insert client.
KopiQueue.Cli (dotnet tool)    `kopi migrate ... --provider postgres|sqlserver`, `kopi validate`. (`kopi bench`: not built yet.)
```

Why split Hosting from Core: a console app or an Azure Function that only inserts jobs should not need `Microsoft.Extensions.Hosting`.
Users install `KopiQueue.Hosting` plus exactly one driver package (`KopiQueue.Npgsql` or `KopiQueue.SqlServer`).
`KopiQueue.EntityFrameworkCore` references only the core. It finds the driver at runtime from the registered client,
and for migrations from the EF Core provider's name (§8), so it does not drag in both database clients.
`KopiQueue.Hosting` references only the core too (plan task 2.8). `KopiQueueBuilder`, the object `AddKopiQueue` hands
to its callback, lives in the core, which already depends on the DI abstractions, so each driver package adds its own
`Use…()` method (`UseNpgsql()`) without depending on Hosting, and Hosting never drags in a database client.

### Dependency graph

```mermaid
graph TD
  Hosting[KopiQueue.Hosting] --> Core[KopiQueue]
  Npgsql[KopiQueue.Npgsql] --> Core
  SqlServer[KopiQueue.SqlServer] --> Core
  EF[KopiQueue.EntityFrameworkCore] --> Core
  OTel[KopiQueue.OpenTelemetry] --> Core
  Testing[KopiQueue.Testing] --> Core
  Cli[KopiQueue.Cli] --> Npgsql
  Cli --> SqlServer
```

## 3. Runtime architecture

```mermaid
graph LR
  subgraph App Process
    API[App code / ASP.NET] -- InsertAsync(tx) --> Client
    Client[KopiClient]
    Client --> P1[Producer: queue 'default']
    Client --> P2[Producer: queue 'email']
    P1 --> EX1[Executors x MaxWorkers]
    P2 --> EX2[Executors x MaxWorkers]
    EX1 --> C[BatchCompleter]
    EX2 --> C
    Client --> N[Notifier - 1 LISTEN conn]
    Client --> E[Elector]
    E -- when leader --> M[Maintenance services]
    Client --> EV[Event bus]
  end
  N <-- LISTEN/NOTIFY --> PG[(PostgreSQL)]
  P1 -- fetch SKIP LOCKED --> PG
  C -- batched UPDATE --> PG
  M -- scheduler/rescuer/cleaner/periodic --> PG
  E -- lease UPSERT --> PG
```

### 3.1 Components

| Component | Responsibility | Req |
|-----------|----------------|-----|
| **KopiClient** | Public entry point. Insert/admin API. Owns the lifecycle (`StartAsync`/`StopAsync`) of every component below | FR-INS, FR-ADM, FR-HST |
| **Producer** (one per queue) | Decides when to fetch, fetches up to the number of free slots, sends jobs to executors, reacts to pause/resume/cancel | FR-EXE-01..04, FR-QUE-03 |
| **Executor** | Runs one job: DI scope, deserialise args, middleware pipeline, timeout, result classification | FR-EXE-05..09, FR-ERR |
| **BatchCompleter** | Collects job outcomes and writes them in batches (by size or every 50 ms). Applies back-pressure when saturated | FR-EXE-06 |
| **Notifier** | PostgreSQL: one dedicated **non-pooled** connection (`Pooling=false`, `Keepalive=5`; a pool reset silently drops LISTEN) with `LISTEN` on the insert, control and leadership channels. Fans messages out to subscribers. Reconnects with backoff (100 ms → 30 s, jitter) and, after every (re)connect, **wakes all producers and the elector**, because notifications sent while it was down are lost. Disposes a broken connection in the background with a timeout (spike 0.7). SQL Server: none (poll-only) | FR-EXE-03, FR-INS-07 |
| **LocalWaker** | In-process signal from the inserter to the producers of the same client, sent after the commit is known. Works with every driver. It is the only low-latency path on SQL Server | FR-DB-04 |
| **Elector** | Holds the leader lease. Starts and stops maintenance services on gaining and losing leadership | FR-MNT-01 |
| **Maintenance services** | Scheduler, Rescuer, Cleaner, QueueCleaner, PeriodicEnqueuer, Reindexer. Run only on the leader | FR-MNT, FR-PER, FR-SCH |
| **QueueMaintainer** (every client) | Upserts the queue row (`updated_at`) for each configured queue on an interval, and polls `paused_at` | FR-QUE-02/04 |
| **Event bus** | Bounded in-process channels for subscribers. Never blocks the completer: slow subscribers lose events and a counter records the drop | FR-OBS-01 |
| **Driver** | All SQL and connection handling. Exposes typed operations, so the core never builds SQL | NFR-OPS-01 |

### 3.2 Service lifecycle

Every internal component implements an internal `IStartStopService`:

```csharp
internal interface IStartStopService
{
    Task StartAsync(CancellationToken ct);   // returns once the component is running
    Task StopAsync(CancellationToken ct);    // stops; ct tells it to hurry up
}
```

Each runs a single long-lived loop on `Task.Run`, with its own `CancellationTokenSource`.
The client starts them in this order: notifier → elector → queue maintainer → completer → producers.
It stops them in reverse order. The completer is stopped last among the execution components, so that every result is flushed.

### 3.3 Notifier and LocalWaker (plan task 2.2)

- **Driver contract** (`KopiQueue.Drivers`, experimental): `IKopiDriver.CreateListener()` returns an `IKopiListener`, or `null` exactly when `Capabilities.ListenNotify` is false (a conformance case checks this). `ConnectAsync` opens one connection subscribed to every `NotificationTopic` (`Insert`, `Control`, `Leadership`); its `WaitForNotificationAsync` returns `KopiNotification(topic, payload)`. The listener only connects: reconnecting, backoff and resync belong to the core, so every driver gets the same rules. A `KopiQueueConfigurationException` from `ConnectAsync` means retrying cannot help.
- **Notifier** (internal, one per client that works jobs): runs one loop that connects, raises **resync** on every subscriber, then fans notifications out by topic. A lost connection is reconnected after a delay that starts at 100 ms, doubles per failed attempt, is capped at 30 s, and is then shortened by up to 20% at random, so clients that lost the database together do not reconnect in lockstep, even at the cap; a successful connect resets it. The broken connection is disposed in the background with a 5 s timeout and never delays the reconnect. A configuration error disables the notifier for good (`IsDisabled`), and the client then only polls. Subscriber callbacks run on the loop, must only signal, and are isolated from each other. `Health` holds whether it is connected or disabled, how often it has reconnected and when it last did, all from one moment, for the health checks (§10).
- **PostgreSQL listener:** a connection made with `CloneWithAsync` from the data source, which carries its credentials over although `NpgsqlDataSource.ConnectionString` leaves the password out, with `Pooling=false`, `Keepalive=NotifierKeepAlive` (default 5 s) and `Enlist=false`. `NpgsqlDriverOptions.NotifierConnectionString` replaces the data source for this connection (PgBouncer in transaction mode, proxies). Without a configured schema it reads `current_schema()` after connecting. Every channel is checked against the 63-byte limit before `LISTEN` (schema ≤ 46 bytes), and each `LISTEN` quotes its channel. Measured in `NpgsqlNotifierTests`: a terminated backend is replaced and resynced at once; a black-holed connection with `Keepalive=1` is detected in about 2 s.
- **LocalWaker** (internal, owned by `KopiClient`): after a pooled insert, whose commit the client knows about, it wakes this client's subscribers of each queue that received available jobs. Inserts in a caller's transaction wait for their commit, which the client cannot see itself: they are recorded against the transaction (`TransactionWakes`, held weakly) and woken when a commit hook reports the commit, which the EF Core commit interceptor does (§6.3, task 5.7). Without a hook, PostgreSQL's `pg_notify` still covers them, and on SQL Server the next poll finds them. Skipped duplicates wake nobody.
- **Modes:** `PollOnly` means no notifier; `Auto` means a notifier whenever the driver has a listener; `ListenNotify` requires one. The option arrives with the client options in task 2.7; until then only the mechanics exist.

### 3.4 Producer (plan task 2.3)

- **Driver contract:** `IKopiExecutor.JobGetAvailableAsync(JobGetAvailableParams)` locks and starts up to `Max` due, available jobs of one queue for one client, in fetch order, skipping rows other transactions hold (§5.1). Each returned row is `running`, one attempt further, and records the client in `attempted_by`, which keeps the newest `MaxAttemptedBy` (default 100, as River) entries.
- **Producer** (internal, one per configured queue): one loop, woken by an `Insert` notification naming its queue, a notifier resync, the client's LocalWaker, a freed slot while the queue is full, or the poll interval (default 1 s) passing without any of these. A wake-up is coalescing: any number of signals before a fetch begins are answered by that one fetch. Fetches are at least `FetchCooldown` (default 100 ms) apart, measured with timestamps, so changes to the computer's clock don't affect it (#202). A queue can have its own poll interval and cooldown (FR-QUE-06, task 7.9); otherwise it uses the client's. A fetch asks for the free slots, capped at `FetchBatchMax` (default 1,000) and the driver's `MaxRowsPerStatement`; a full batch asks for another fetch at once. The first fetch happens on start.
- **Slots:** each fetched job runs through the run function (the executor, task 2.4) on its own task, with a token that a hard stop cancels and a token of its own that an external cancel cancels (§5.8), and holds its slot until the function returns. The producer never runs more than `MaxWorkers` at once (FR-EXE-04).
- **Failures:** a failed fetch is logged and tried again at the next wake-up or poll; the loop never ends on an error. A run function that throws is logged and its slot freed.
- **If the wait fails** (task 7.15, [#212](https://github.com/sujanto-gaws/KopiQueue/issues/212)): this can only happen if a custom `TimeProvider` can't start a timer. The error is logged (2009), and the loop waits again on the system's timers, for the poll interval or 1 minute, whichever is shorter. A wake-up still ends that wait, and then the loop fetches as usual. The cooldown also falls back to the system's timers, so it isn't counted as a failed fetch. Before, the loop logged a failed fetch and went round again without waiting.
- **Stop** (§5.9 steps 1–3 for one queue): unsubscribe and stop fetching; a fetch in progress completes, since the database already marked its jobs running. Then wait for the running jobs (soft stop). If the stop token fires first, cancel every job's token and wait at most `HardStopGrace` (default 5 s); jobs still running stay `running` and are rescued later. One timer covers the whole grace period, so changes to the computer's clock don't affect it. If a worker's cancellation callback throws, the producer still waits, and then throws the callback's error (#202).

### 3.5 Executor (plan task 2.4)

- **Run function:** `JobExecutor.ExecuteAsync(row, hardStop)` is what the producer runs for each job. It returns once the completer (`IJobCompleter`, task 2.6) has *accepted* the outcome, which frees the slot.
- **Scope and worker:** a new DI scope per job (FR-DEF-03), in which the args are deserialised and the worker is resolved or created. A client without DI gets an empty service provider, so workers with public constructors still work. Bad args or a worker that cannot be built fail the attempt without running it.
- **Timeout** (FR-EXE-05): the worker's `Timeout(job)`, else the client's `JobTimeout` (default 1 min). Zero means the client's; `Timeout.InfiniteTimeSpan` (any negative value) means none. If it's too long for a timer (more than about 49.7 days), the attempt fails as a `Setup` error before the worker runs, and the usual retry rules apply. A worker's own timeout can't be checked at startup ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202)). The worker's token is cancelled by the timeout or by the client's hard stop. If a callback on it throws at the timeout, the error is logged (2113) and the attempt times out as usual ([#211](https://github.com/sujanto-gaws/KopiQueue/issues/211), §5.2).
- **Outcomes** (FR-EXE-08), as River v0.51.2's `jobexecutor.reportError`, so jobs move the same way whichever library works them (table in §5.2):
  - Returning completes the job.
  - A cancellation caused by the client's hard stop **interrupts** the attempt: the job is made `available` now with `attempt − 1` and no error, so a client stop never uses up an attempt.
  - Any other exception, a timeout included, is an error recorded as `{at, attempt, error, trace}`: `at` is when the attempt started, the message is the error and `Exception.ToString()` the trace. A timeout records "The job did not finish within its timeout of …".
  - An error retries after the worker's `NextRetry(job)` (ignored if it throws or is negative), else the default backoff (§5.4), until `attempt ≥ max_attempts` discards the job. A retry due within the scheduler interval (default 5 s) makes the job `available` at once rather than `retryable`, so short retries are not held up by the scheduler.
- **Unknown kinds** follow DQ-3: an error like any other.
- **Job context** (FR-EXE-07): `Job<TArgs>` carries the ID, attempt, metadata and the rest of the row. A worker of a hosted client gets the client by taking `IKopiClient` in its constructor. 1.0 has no other way to reach it, such as through `Job<TArgs>` (decided in task 6.9).
- **Job control** (task 2.5, FR-ERR-03, FR-ERR-04): `throw JobControl.Cancel(reason)` finalises the job as `cancelled` with the reason in its errors, whatever attempts are left. `throw JobControl.Snooze(delay)` reschedules it without using an attempt: `attempt − 1`, `metadata.snoozes` plus one (read leniently, as River), no error, and `available` at once when due within the scheduler interval. Both are found when wrapped, for example in an `AggregateException` or as an inner exception.
- **Retry policy** (task 2.5, FR-ERR-01, FR-ERR-02): the public `IRetryPolicy`, with `DefaultRetryPolicy` (`n^4` seconds ±10% for the `n`th error, `MaxDelay` default 24 h). The worker's `NextRetry` wins; a policy that throws, or returns a time in the past, falls back to the default policy, as in River. The client option that sets it arrives with the client options in task 2.7.

### 3.6 Completer (plan task 2.6)

- **Driver contract:** `IKopiExecutor.JobSetStateIfRunningManyAsync(JobSetStateParams[])`, River's `JobSetStateIfRunningMany` (§5.3): one statement for a whole batch; a `null` field leaves its column alone. Only a job still `running` changes, so a completion never clobbers a rescue, a cancel or a delete; metadata updates merge either way. With `RanAttempt` and `RanAttemptedAt`, which the completer always gives, a job that has moved on to another attempt, or to another run of the same attempt, doesn't change at all (§5.7, rescuer). A running job with `cancel_attempted_at` whose outcome would run it again becomes `cancelled`, finalised now, with its attempt and schedule kept and the error still appended (§5.8). It returns every given job that exists, changed or not, in ID order. Errors are stored in River's JSON, `{"at", "attempt", "error", "trace"}`, with the time as Go's RFC 3339 in UTC and an empty trace for none.
- **Completers** (internal, `CompleterKind`): `Batch` (default) queues completions in a bounded channel (twice the batch size) and writes a batch when it reaches 2,000 (or the driver's row limit) or 50 ms after its first completion; a full queue makes executors wait, which slows the producers down. `Async` writes each completion on its own, at most 100 at once. `Inline` writes before returning.
- **Failures:** a failed write is retried after 100 ms, doubling to 5 s, until it succeeds or a hard stop abandons it; the jobs then stay `running` and are rescued later. Nothing is dropped or thrown at the executor (NFR-REL-04). An unexpected error doesn't end the batch completer's loop: it's logged (2203), and what was collected is kept and tried again after 100 ms, without waiting for more.
- **An outcome the database refuses:** a write that can never succeed must not hold the other outcomes back, and a batch completer writes one batch at a time, so one such outcome would stop the client storing any.
  - **What the driver says:** each failed write's error goes to `IKopiDriver.ClassifyError`, which answers `Transient`, `Data` or `Unknown`.
    - **`Transient`** is an error that passes: a deadlock, a lock or statement timeout, a lost connection, a server that is stopping or read-only, a full disk or log. The batch is tried again whole, for as long as it takes. Nothing is split or given up, because giving up a stored job's outcome makes the job run again.
    - **`Data`** means the database refuses the data itself: a value it can't store, or one that breaks a constraint. The batch is split at once, without the probe below.
    - **`Unknown`** is everything else, and every error of a driver that doesn't implement the method.
    - **PostgreSQL** sorts by SQLSTATE class: 08, 40, 53, 57, 58, and 55P03, 55006 and 25006 pass; 22, 23 and 54 are data. Npgsql's own exceptions, which are about the connection, pass. **SQL Server** sorts by error number (`SqlServerErrors`), and an error of severity 20 or more passes. When one exception has both kinds, it passes.
  - **Telling an unknown error from an outage:** after every third failure in a row, the completer writes an outcome for job −1 on attempt 0, which changes nothing. If that fails too, the database takes no outcomes (it is down, or the permissions are gone), and the batch is tried again as before, whole and for as long as it takes. If it succeeds, the batch is tried once more, in case the database had just come back.
  - **Finding it:** a batch that still fails is written in two halves (2204), each probed at its first failure, and so on. A batch of 2,000 reaches the one outcome in 11 steps; the rest are stored on the way.
  - **The probe's limit:** it changes no row, so it also succeeds while real writes fail for a reason that passes, such as a lock on one job's row. So one outcome on its own, failing with an unknown error, is given up only after five such rounds in a row, a retry delay apart: 1.5 s with the default delays when it comes from a split batch.
  - **Giving it up:** an outcome with an error is tried once with a fixed message in place of the error's text and no trace, since that text is the part that comes from outside KopiQueue. If that is stored, the job goes on as usual and the log has the text (2205). If that try fails with an error that passes, nothing is decided, and the outcome is tried again. Otherwise the outcome is given up (2206): the job stays `running` until the rescuer takes it, as after a hard stop. A job with no timeout is never rescued by age (§5.7), so 2206 for such a job needs a person.
  - **Known cause:** PostgreSQL refuses U+0000 in a `jsonb` string (22P05), and an exception's message can hold one. The PostgreSQL driver stores it as U+FFFD in errors, so this case no longer reaches the completer's fallback. SQL Server's `nvarchar` takes it. The 50 ms window is measured with timestamps, so changes to the computer's clock don't affect it. A stored batch is never written again, even if reporting it fails and that can't be logged: by then its jobs could be running again, and the old outcomes would end those attempts (#202).
- **Reporting** (NFR-REL-03): `onCompleted` receives each completion with its stored row only after the write committed; this is where events (task 6.x) will hang. The row's state shows what actually happened, for example `cancelled` instead of `retryable`.
- **Stop** (§5.9 step 4): after the producers stop, `StopAsync` writes what is pending; if its token fires first it abandons the rest. The client option that picks the completer arrives with the client options in task 2.7.

### 3.7 Client lifecycle (plan task 2.7)

- **Configuring:** `KopiClientOptions` gains `Queues` (name → `QueueOptions { MaxWorkers, FetchPollInterval?, FetchCooldown? }`), `Workers`, `Services` (the DI root for per-job scopes), `LoggerFactory`, `ClientId`, `JobTimeout`, `RetryPolicy`, `FetchPollInterval`, `FetchCooldown`, `FetchBatchMax`, `NotificationMode`, `CompleterMode`, `SoftStopTimeout` and `HardStopGrace`, with the defaults of §7. Hosting (task 2.8) binds these from configuration.
- **`StartAsync`** checks the configuration before it builds anything (FR-DEF-06): queues and workers go together; each queue name follows the insert rules and has 1–10,000 workers; `WorkerRegistry.ValidateForWork` passes; the built-in serialiser can read every worker's args type (§9); the times are in range; `ListenNotify` needs a driver that can listen. Any failure throws `KopiQueueConfigurationException` and nothing starts. It then starts the completer, the notifier (unless `PollOnly`, or the driver cannot listen) and one producer per queue. A client with no queues and no workers is insert-only: `StartAsync` does nothing and the client still opens no connection (FR-INS-08). A client starts once.
- **`StopAsync(ct)`** follows §5.9 and is idempotent; concurrent callers share one stop. Steps 2–3: the soft stop ends when `ct` fires or `SoftStopTimeout` passes; the hard stop cancels the job tokens, the executor stores interrupted jobs as `available` without using an attempt, and the producers wait at most `HardStopGrace`. Step 4: the completer gets another `HardStopGrace` to write. Step 5: the elector steps down and resigns within another `HardStopGrace` (task 3.1, §5.5). If a step fails, the later steps still run, and the stop then throws (§5.9). Stopping again returns the same result, including any error. Inserting keeps working after a stop.
- **Queues (task 3.6):** a working client also starts a QueueMaintainer, after the elector and before the producers, and stops it once fetching has stopped (step 1). See §3.8.
- **Scheduled jobs (task 3.3):** the leader's scheduler moves `scheduled` and `retryable` jobs to `available` once due (§5.7), every `SchedulerInterval`. The executor takes the same interval, so a retry or snooze due within it is made `available` at once.

### 3.8 Queues, pause and resume (plan task 3.6)

FR-QUE-02..04, FR-ADM-04, FR-DB-05. Every client that works queues runs a **QueueMaintainer** (`Execution/QueueMaintainer`), leader or not:

- **Rows:** when it starts, it creates its queues' rows or marks them worked (`QueueCreateOrSetUpdatedAtManyAsync`: an `INSERT … ON CONFLICT DO UPDATE SET updated_at`, in name order so clients cannot deadlock; on SQL Server, refreshes of one queue table take turns, §8.1), then repeats that every minute, so the queue cleaner (task 3.5) keeps them. It refreshes when either the computer's clock or timestamps show that it's due: the clock can move back, and timestamps might not count time when the computer is suspended (#202). `QueueRetention` must therefore be at least 5 minutes. The first refresh applies the pause state before any producer fetches, so a queue paused while no client ran is never fetched. A failed refresh is logged and retried at the next poll.
- **Pause everywhere:** `QueuePauseAsync(name)` / `QueueResumeAsync(name)`, `"*"` for all, store the state and announce it on `river_control` in one statement (§4.3). They behave as River's did in the black-box runs of tasks 2.10 and 3.6 (since removed, ADR-008): pausing sets `paused_at` and `updated_at` only on a queue not yet paused, resuming clears it only on a paused one, the notification goes out even when nothing changed, and an unknown queue is an error (`KopiNotFoundException`; River's "not found") with no notification.
- **Reaching other clients (FR-QUE-04):** a control notification pauses or resumes the producers at once. While the notifier is not connected, or in poll-only mode, or on a driver without notifications (FR-DB-05), the maintainer reads its queues' `paused_at` every `FetchPollInterval` (1 s) instead, and once after the notifier reconnects. A read that a notification overtook is discarded and repeated, so a stale row cannot undo a newer pause. The calling client applies its own pause at once.
- **Which interval (FR-QUE-06, task 7.9, [#185](https://github.com/sujanto-gaws/KopiQueue/issues/185)):** the maintainer always uses the client's `FetchPollInterval`, even for queues that have their own. A queue's own interval and cooldown only apply to fetching. So a queue that rarely polls for jobs still gets pauses and cancels as soon as the others, and one that polls often doesn't make the maintainer read every queue more often. A resume makes the queue fetch at once, unless its cooldown is still running.
- **How long polling takes (FR-QUE-04, FR-DB-05):** the maintainer waits `FetchPollInterval` after each round of reads, not from its start. A round reads the pause state (or refreshes the queues' rows, once a minute), then checks this client's running jobs for cancels. A pause that just misses one read waits for the rest of that round, then the interval, then the next read. A cancel waits in the same way, and its next read comes after that round's pause read. A failed read is tried again at the next poll, which adds to this. If the pause read or the refresh fails, that round's cancel check is skipped too. §5.8 has two more cases for cancels.
- **If the wait fails** (task 7.15, [#212](https://github.com/sujanto-gaws/KopiQueue/issues/212)): as for a producer (§3.4), the error is logged (2502), and the maintainer waits again on the system's timers, for `FetchPollInterval` or 1 minute, whichever is shorter. A request to read, such as the one after the notifier reconnects, still ends that wait. Then the round runs as usual.
- **Pause locally:** `QueuePauseOptions.LocalOnly` pauses this client's producer only and stores nothing. A producer fetches only while it is resumed both locally and everywhere.
- **Producers** (§3.4) start no new fetches while paused; jobs already running finish. Resuming wakes the producer, which fetches at once.
- **A fetch in progress (FR-QUE-03, decided 2026-11-30 by the owner):** a producer checks for a pause before a fetch, not after it. A fetch that has passed its check may still take jobs, including jobs inserted after the pause, and they run. That is at most one batch per client for each queue, up to its free slots and `FetchBatchMax`. It can happen after a local pause too, and KopiQueue sets no time limit on a fetch. Putting the jobs back would need another write, because the fetch has already marked them running and counted the attempt. Reading `paused_at` in the fetch would slow every fetch, miss local pauses, and still not be a strict cutoff without locking.
- **Admin (FR-ADM-04):** `QueueGetAsync`, `QueueListAsync` (name order, `Limit` up to 10,000, keyset `After`; the result's `NextCursor` is the page's last name, or `null` on the last page, found by reading one row more than the page) and `QueueUpdateAsync(name, metadata)`, which replaces the metadata, sets `updated_at` and announces `{"action": "metadata_changed", "metadata": …, "queue": …}` as River does. Caller-transaction variants come with task 4.4 (FR-ADM-05).

## 4. Data model

> **PostgreSQL (River-compatible, OQ-1 decided):** the table names and columns below MUST match River's schema at the pinned version: **migration line `main`, version 8, as created by River v0.51.2**.
> The exact shape was taken in [spike 0.8](spikes/0.8-river-schema-and-unique-keys.md), which introspects a database migrated by River's own CLI. Since task 1.2, CI checks it on every supported PostgreSQL version: after each version of the main line, up and down, KQ's catalog must equal River's (§4.1.1).
> The prefix is configurable: `river_` (default, compatible) or `kopi_` (no compatibility).
> **SQL Server:** KQ's own schema with the same logical model, see §4.4.

### 4.1 Tables (PostgreSQL)

```sql
CREATE TYPE river_job_state AS ENUM (
  'available', 'cancelled', 'completed', 'discarded',
  'pending', 'retryable', 'running', 'scheduled'
);

CREATE TABLE river_job (
  id            bigserial PRIMARY KEY,
  state         river_job_state NOT NULL DEFAULT 'available',
  attempt       smallint        NOT NULL DEFAULT 0,
  max_attempts  smallint        NOT NULL DEFAULT 25,
  attempted_at  timestamptz,
  created_at    timestamptz     NOT NULL DEFAULT now(),
  finalized_at  timestamptz,
  scheduled_at  timestamptz     NOT NULL DEFAULT now(),
  priority      smallint        NOT NULL DEFAULT 1,
  args          jsonb           NOT NULL,
  attempted_by  text[],
  errors        jsonb[],
  kind          text            NOT NULL,
  metadata      jsonb           NOT NULL DEFAULT '{}',
  queue         text            NOT NULL DEFAULT 'default',
  tags          varchar(255)[]  NOT NULL DEFAULT '{}',
  unique_key    bytea,
  unique_states bit(8),

  CONSTRAINT finalized_or_finalized_at_null CHECK (
    (finalized_at IS NULL AND state NOT IN ('cancelled','completed','discarded')) OR
    (finalized_at IS NOT NULL AND state IN ('cancelled','completed','discarded'))),
  CONSTRAINT max_attempts_is_positive CHECK (max_attempts > 0),
  CONSTRAINT priority_in_range        CHECK (priority BETWEEN 1 AND 4),
  CONSTRAINT queue_length             CHECK (char_length(queue) > 0 AND char_length(queue) < 128),
  CONSTRAINT kind_length              CHECK (char_length(kind)  > 0 AND char_length(kind)  < 128)
);

-- Fetching: the hot path
CREATE INDEX river_job_prioritized_fetching_index
  ON river_job (state, queue, priority, scheduled_at, id);
-- Cleaner
CREATE INDEX river_job_state_and_finalized_at_index
  ON river_job (state, finalized_at) WHERE finalized_at IS NOT NULL;
CREATE INDEX river_job_kind      ON river_job (kind);
CREATE INDEX river_job_args_index     ON river_job USING gin (args);
CREATE INDEX river_job_metadata_index ON river_job USING gin (metadata);

-- Uniqueness, enforced only while the job is in one of its unique_states
CREATE FUNCTION river_job_state_in_bitmask(bitmask bit(8), state river_job_state)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ ... $$;   -- maps state → bit position
CREATE UNIQUE INDEX river_job_unique_idx ON river_job (unique_key)
  WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL
    AND river_job_state_in_bitmask(unique_states, state);

CREATE UNLOGGED TABLE river_leader (
  name       text PRIMARY KEY DEFAULT 'default' CHECK (name = 'default'),
  leader_id  text NOT NULL CONSTRAINT leader_id_length CHECK (char_length(leader_id) > 0 AND char_length(leader_id) < 128),
  elected_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL
);

CREATE TABLE river_queue (
  name       text PRIMARY KEY,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
  paused_at  timestamptz,
  metadata   jsonb NOT NULL DEFAULT '{}'
);

CREATE TABLE river_migration (
  line       text   NOT NULL CONSTRAINT line_length CHECK (char_length(line) > 0 AND char_length(line) < 128),
  version    bigint NOT NULL CONSTRAINT version_gte_1 CHECK (version >= 1),
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT river_migration_pkey1 PRIMARY KEY (line, version)   -- "pkey1" is River's name from version 5 on
);

-- Notification outbox for drivers without LISTEN/NOTIFY. Part of the pinned schema; unused by KQ on PostgreSQL
CREATE TABLE river_notification (
  id         bigserial   PRIMARY KEY,
  created_at timestamptz NOT NULL DEFAULT now(),
  topic      text        NOT NULL CONSTRAINT topic_length CHECK (length(topic) > 0 AND length(topic) < 128),
  payload    text        NOT NULL
);
CREATE INDEX river_notification_created_at_idx ON river_notification (created_at);
CREATE INDEX river_notification_topic_id_idx   ON river_notification (topic, id);
```

The DDL above is a summary. The authoritative definition is the migration SQL in `src/KopiQueue.Npgsql/Migrations/main/`, whose result is compared with River's catalog in CI (§4.1.1): every name, column order, type, default, constraint, index and function signature is identical. For example, `river_leader`'s columns are in the order `elected_at, expires_at, leader_id, name`. The names are kept identical so that later River migrations, which may refer to them, apply cleanly.

Design notes:

- KQ's migrator creates exactly the pinned objects, including `river_notification`, and records versions 1–8 in `river_migration` (line `main`). A later `river migrate-up` from River's CLI then continues from a consistent state.
- `river_leader` is `UNLOGGED`, which avoids WAL writes for frequent lease renewals. A crash of the server empties it, while the leader still believes it leads, so the election waits out a whole lease after the server starts (§5.5).
- `errors jsonb[]` holds one element per failed attempt: `{ "at", "attempt", "error", "trace" }`. KopiQueue cuts the error to `AttemptError.MaxErrorLength` (2,000) characters and the trace to `MaxTraceLength` (8,000), keeping their start and marking the cut with ` [truncated]`, so one error holds at most 10,000 characters of text. An error handler can replace either before the cut, for example to redact it (`JobErrorResult.Error`, `Trace`; NFR-SEC-03, task 7.6).
- `attempted_by` is capped at the last N client IDs so the row does not grow without bound.
- `metadata` holds internal keys under reserved names, for example `cancel_attempted_at`, `snoozes`, `traceparent` and `tracestate`. User keys are free-form.

#### 4.1.1 The main line, version by version (plan task 1.2)

KQ ships all eight versions, not just the final schema, so that it can continue a database River migrated part of the way, and River can continue one KQ migrated. Each version was written clean-room from black-box observation of River v0.51.2's CLI: migrate a scratch schema one version at a time, read its catalog (shape only, no function bodies), and probe how each step treats existing rows.

| Version | Up | Down |
|---------|----|------|
| 1 | `river_migration` in its original shape: `id bigserial`, `created_at`, `version` (unique, `CHECK version >= 1`) | Drop it |
| 2 | `river_job_state` (7 values), `river_job` with its indexes, `river_leader` (UNLOGGED), and an `AFTER INSERT` trigger that calls `pg_notify('river_insert', '{"queue" : "<queue>"}')` for rows inserted as `available` | Drop them |
| 3 | `tags`: NULLs become `{}`, then `DEFAULT '{}' NOT NULL` | Drop the default and NOT NULL |
| 4 | Add enum value `pending`; NULL `args` and `metadata` become `{}`, then NOT NULL; stricter `finalized_or_finalized_at_null`; drop the trigger; add `river_queue`; `river_leader.name` gets `DEFAULT 'default'` and `CHECK (name = 'default')` (fails while a row has another name) | Reverse everything **except** the `pending` value, and also make `metadata` nullable without a default: River's own down leaves that state |
| 5 | Replace the migration table with `(line, version, created_at)`, copying rows as line `main` with their timestamps; add `unique_key` and the unique index on `(kind, unique_key)`; add UNLOGGED `river_client` and `river_client_queue` | Refuse while other lines are recorded; otherwise restore the original table and drop the rest |
| 6 | Add `unique_states bit(8)`, `river_job_state_in_bitmask` and `river_job_unique_idx`; drop the `(kind, unique_key)` index. Existing rows are not backfilled | Reverse; recreating the old index fails while two rows share `(kind, unique_key)` |
| 7 | Drop `river_client*`; add `river_notification`; `max_attempts DEFAULT 25`; `river_queue.updated_at DEFAULT CURRENT_TIMESTAMP` | Reverse |
| 8 | Nothing on PostgreSQL: the catalog is identical before and after it (in River the version matters for other databases) | Nothing |

- **Migration table shapes.** Versions 1–4 use the original table, which can only record the `main` line. The driver detects the shape each time it reads or writes a version, so any other line needs `main` at version 5 or later.
- **Bitmask function.** `river_job_state_in_bitmask(bitmask, state)` returns the bit for `state`. From left to right the bits are scheduled, running, retryable, pending, discarded, completed, cancelled, available. A NULL bitmask gives NULL and a NULL state gives false. Tests check all 2,048 inputs against River's function.
- **Goldens and checks.** `tests/KopiQueue.Npgsql.Tests/Migrations/River/v0.51.2/` holds River's catalog after each up version, plus the two down states that differ (versions 2 and 3). The tests compare KQ against them at every version, up and down. `state-bitmask.txt` holds `river_job_state_in_bitmask`'s result for every mask and state. Since task 7.3 the folder also holds the unique-key vectors, notification payloads, job rows and queue rows (§11, the folder's README). The goldens were recorded from River's CLI, and CI checked them against it until 36f3d90; KQ's tests no longer run River (ADR-008), so they are fixed data. A new pinned version needs its goldens derived from River's documentation and changelog.
- **Prefix.** With another prefix, for example `kopi_`, the same objects are created with that prefix and can coexist with `river_` objects in one schema. Trigger, channel and column names that are fixed in River (for example `river_insert` and `river_client_id`) stay as they are.

### 4.2 Job state machine

```mermaid
stateDiagram-v2
  [*] --> available : insert (scheduled_at <= now)
  [*] --> scheduled : insert (scheduled_at > now)
  [*] --> pending   : reserved (future: workflows)
  scheduled --> available : scheduler (due)
  retryable --> available : scheduler (due)
  available --> running   : producer fetch (attempt++)
  running --> completed   : success
  running --> retryable   : error and attempt < max_attempts
  running --> discarded   : error and attempt >= max_attempts
  running --> cancelled   : JobCancel from worker / external cancel
  running --> scheduled   : snooze (attempt--)
  running --> retryable   : rescuer (stuck, attempts left)
  running --> discarded   : rescuer (stuck, no attempts left)
  available --> cancelled : external cancel
  scheduled --> cancelled : external cancel
  retryable --> cancelled : external cancel
  completed --> available : JobRetry
  discarded --> available : JobRetry
  cancelled --> available : JobRetry
  completed --> [*] : cleaner
  cancelled --> [*] : cleaner
  discarded --> [*] : cleaner
```

Invariant (DB-enforced): `finalized_at IS NOT NULL ⇔ state ∈ {completed, cancelled, discarded}`.

### 4.3 Notification channels

| Channel | Payload (JSON) | Sender | Consumer |
|---------|----------------|--------|----------|
| `"<schema>.river_insert"` | `{"queue":"email"}` | Inserter (inside the caller's tx, via `pg_notify`), scheduler | Producer for that queue → fetch now |
| `"<schema>.river_control"` | `{"action":"cancel","job_id":123,"queue":"email"}` / `{"action":"pause"\|"resume","queue":"*"\|"email"}` | Admin API | Producers |
| `"<schema>.river_leadership"` | `{"action":"resigned","leader_id":"..."}` | Elector | Electors → try to win immediately |

Channel rules (spikes 0.7 and 0.8):

- Channels are **schema-qualified** (River uses `public.river_insert` for the default schema) and are always **quoted** in `LISTEN`. Unquoted, the dot is a syntax error.
- `LISTEN` silently truncates names over 63 bytes, while `pg_notify` rejects them. With notifications enabled, the schema name must therefore be **≤ 46 bytes**; this is validated at startup.
- Payloads are parsed as JSON, never compared as strings: River sends jsonb text such as `{"queue": "default"}`. The limit is 7,999 bytes.
- Commit-to-delivery latency was p50 0.22 ms locally. Postgres collapses identical channel + payload pairs within one transaction, and delivers nothing on rollback or for a rolled-back savepoint.

Because `pg_notify` is called inside the caller's transaction, Postgres delivers the notification only on commit. This satisfies FR-INS-07 for free.

Observed with a running River v0.51.2 client in the black-box interop suite of plan task 2.10 (removed when KQ stopped running River, ADR-008; these notes stay as the reference):

- **Inserts:** an insert-only River client does notify on `"<schema>.river_insert"`, but only **once per queue for a burst**. Three `Insert` calls in quick succession gave one notification; a later insert and an insert into another queue each gave one. One `InsertMany` is one transaction and one notification. So a KopiQueue producer woken by River's first notification can miss the rest of a River burst until its next poll (`FetchPollInterval`, 1 s by default). Open question for M3: refetch once shortly after a notification-driven fetch.
- **Leadership:** a running River client holds the `river_leader` row while it leads and deletes it when it stops, sending `{"leader_id": "...", "action": "resigned"}` on `"<schema>.river_leadership"`. Nothing is sent when a client is elected. The elector (task 3.1) matches this, and the two interoperate: neither takes the other's unexpired lease, a KopiQueue follower takes over as soon as River resigns, and a River follower took over about 30 ms after KopiQueue resigned, so River reacts to KopiQueue's announcement.
- **Control:** nothing was sent on `"<schema>.river_control"` during a client's life without admin actions. River's `QueuePause`, `QueueResume` and `QueueUpdate` (task 3.6) send `{"action":"pause"|"resume","queue":"<name>"|"*"}` and `{"action":"metadata_changed","metadata":{…},"queue":"<name>"}`, also when nothing changed; an unknown queue fails with "not found" and sends nothing. A starting River worker creates its queue's row. KopiQueue does the same, step for step, and each library stops fetching a queue the other paused: a River worker fetched about 80 ms after KopiQueue resumed its queue (§3.8).

**Behind PgBouncer (plan task 2.11, NFR-COMP-04), checked in CI by `NpgsqlPgBouncerTests`:**

- **Transaction mode:** fetching, completing and every way of inserting (single, batch, `COPY`, in the caller's transaction) work. Inserts still notify on commit, because `pg_notify` runs inside the transaction. `LISTEN` does not work through it, so either run the client in `PollOnly` mode or point `NpgsqlDriverOptions.NotifierConnectionString` at PostgreSQL directly, which keeps notification-driven pick-up. Set `No Reset On Close=true` on the data source, as Npgsql advises for PgBouncer.
- **Migrations** take a session-level advisory lock (FR-MIG-06), so run them directly or through session mode, never through transaction mode.
- **Session mode** behaves like a direct connection: migrations, `LISTEN` and everything else work.

How the PostgreSQL driver sends it (plan task 1.6):

- `JobInsertManyAsync` sends the `INSERT` and one `pg_notify` statement as a single Npgsql batch. Without a caller transaction, PostgreSQL runs a batch as one implicit transaction, so a pooled insert and its notification also commit or fail together.
- It notifies each queue that received `available` jobs once per call; scheduled jobs are announced later by the scheduler.
- The payload is `jsonb_build_object('queue', ...)::text`, that is `{"queue": "email"}`, the same text River sends.
- With no schema configured, the channel uses `current_schema()`, as River's `public.river_insert` does.
- A channel over 63 bytes is skipped rather than failing the insert. The notifier refuses such a schema when it connects (§3.3), which disables notifications for that client.
Insert notifications are **debounced** per queue: at most one per queue per transaction, and producers coalesce wake-ups within the fetch cooldown.

On SQL Server none of these channels exist. Each one is replaced as follows (FR-DB-04/05):

| PostgreSQL channel | SQL Server replacement |
|--------------------|------------------------|
| `river_insert` | LocalWaker for inserts from the same process, plus the producer poll (the queue's `FetchPollInterval`, or the client's: default 1 s) |
| `river_control` cancel | Each client asks which of its running jobs carry `cancel_attempted_at` every `FetchPollInterval` while it has no connected notifier (design §5.8 step 4) |
| `river_control` pause/resume | QueueMaintainer polls `kopi_queue.paused_at` (default every 1 s on SQL Server) |
| `river_leadership` resigned | Electors retry at the normal elect interval. A graceful resign deletes the row, so the next attempt wins at once |

### 4.4 Tables (SQL Server)

Same logical model as §4.1. Mapping:

| Concept | PostgreSQL | SQL Server |
|---------|------------|------------|
| Job id | `bigserial` | `bigint IDENTITY`, clustered PK |
| State | enum `river_job_state` | `varchar(16)` + `CHECK (state IN (...))` |
| Timestamps | `timestamptz` | `datetime2(6)` holding **UTC**, set with `SYSUTCDATETIME()` |
| args / metadata | `jsonb` | `nvarchar(max)`, not checked by the database since version 2 (plan task 7.8). Native `json` on SQL Server 2025 / Azure SQL behind a feature check (OQ-7) |
| tags / attempted_by / errors | arrays | `nvarchar(max)` holding a JSON array |
| unique_states | `bit(8)` | `tinyint` bitmask (same bit mapping in code for both drivers) |
| Leader table | `UNLOGGED` | Ordinary table. One row, written every 5 s, so write cost is negligible |
| GIN indexes on args/metadata | yes | none. Admin filters on JSON content scan the table; documented |

```sql
CREATE TABLE kopi_job (
  id            bigint IDENTITY(1,1) NOT NULL,                       -- kopi_job_pk: PRIMARY KEY CLUSTERED (id)
  state         varchar(16)   COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT 'available',
  attempt       smallint      NOT NULL DEFAULT 0,
  max_attempts  smallint      NOT NULL DEFAULT 25,
  attempted_at  datetime2(6)  NULL,
  created_at    datetime2(6)  NOT NULL DEFAULT SYSUTCDATETIME(),
  finalized_at  datetime2(6)  NULL,
  scheduled_at  datetime2(6)  NOT NULL DEFAULT SYSUTCDATETIME(),
  priority      smallint      NOT NULL DEFAULT 1,
  args          nvarchar(max) NOT NULL,
  attempted_by  nvarchar(max) NULL,
  errors        nvarchar(max) NULL,
  kind          nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
  metadata      nvarchar(max) NOT NULL DEFAULT N'{}',
  queue         nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT N'default',
  tags          nvarchar(max) NOT NULL DEFAULT N'[]',
  unique_key    varbinary(32) NULL,
  unique_states tinyint       NULL,
  -- 0 while the job "occupies" its unique slot, otherwise its own id (see ADR-011)
  unique_slot AS CAST(CASE
      WHEN unique_key IS NOT NULL AND unique_states IS NOT NULL
       AND (unique_states & CASE state
             WHEN 'available' THEN 1   WHEN 'cancelled' THEN 2  WHEN 'completed' THEN 4
             WHEN 'discarded' THEN 8   WHEN 'pending'   THEN 16 WHEN 'retryable' THEN 32
             WHEN 'running'   THEN 64  WHEN 'scheduled' THEN 128 END) <> 0
      THEN 0 ELSE id END AS bigint) PERSISTED NOT NULL,
  -- Version 2 (#223): the block of 64 IDs, modulo 8, that leads the running and finalised indexes' keys
  shard AS CAST((id / 64) % 8 AS tinyint),

  CONSTRAINT kopi_job_state_valid CHECK (state IN
    ('available','cancelled','completed','discarded','pending','retryable','running','scheduled')),
  CONSTRAINT kopi_job_finalized_or_finalized_at_null CHECK (
    (finalized_at IS NULL     AND state NOT IN ('cancelled','completed','discarded')) OR
    (finalized_at IS NOT NULL AND state     IN ('cancelled','completed','discarded'))),
  CONSTRAINT kopi_job_max_attempts_is_positive CHECK (max_attempts > 0),
  CONSTRAINT kopi_job_priority_in_range        CHECK (priority BETWEEN 1 AND 4),
  CONSTRAINT kopi_job_kind_length   CHECK (LEN(kind)  BETWEEN 1 AND 127),
  CONSTRAINT kopi_job_queue_length  CHECK (LEN(queue) BETWEEN 1 AND 127)
  -- Version 1 also checked ISJSON(args), ISJSON(metadata) and ISJSON(tags); version 2 drops them (plan task 7.8)
);

-- Hot fetch path: filtered to available rows only, so it stays small
CREATE INDEX kopi_job_fetch_idx     ON kopi_job (queue, priority, scheduled_at, id) WHERE state = 'available';
-- Scheduler
CREATE INDEX kopi_job_schedule_idx  ON kopi_job (scheduled_at) INCLUDE (queue) WHERE state IN ('scheduled','retryable');
-- Rescuer, in 8 shards (version 2)
CREATE INDEX kopi_job_running_idx   ON kopi_job (shard, attempted_at) WHERE state = 'running';
-- Cleaner, in 8 shards (version 2)
CREATE INDEX kopi_job_finalized_idx ON kopi_job (state, shard, finalized_at) WHERE finalized_at IS NOT NULL;
CREATE INDEX kopi_job_kind_idx      ON kopi_job (kind);
-- Uniqueness: rows outside their unique states get unique_slot = id. Filtered to jobs with a key, so a state change of
-- any other job leaves the index alone (plan task 5.9: about 6 logical reads a job saved on every fetch and complete)
CREATE UNIQUE INDEX kopi_job_unique_idx ON kopi_job (unique_key, unique_slot) WHERE unique_key IS NOT NULL;

CREATE TABLE kopi_leader (
  name       varchar(16)   COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT 'default',  -- kopi_leader_pk; CHECK (name = 'default')
  leader_id  nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,                    -- CHECK (LEN(leader_id) BETWEEN 1 AND 127)
  elected_at datetime2(6)  NOT NULL,
  expires_at datetime2(6)  NOT NULL
);

CREATE TABLE kopi_queue (
  name       nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,  -- kopi_queue_pk; CHECK (LEN(name) BETWEEN 1 AND 127)
  created_at datetime2(6)  NOT NULL DEFAULT SYSUTCDATETIME(),
  updated_at datetime2(6)  NOT NULL DEFAULT SYSUTCDATETIME(),
  paused_at  datetime2(6)  NULL,
  metadata   nvarchar(max) NOT NULL DEFAULT N'{}'                    -- version 1's ISJSON check dropped in version 2
);

CREATE TABLE kopi_migration (
  line       nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,  -- CHECK (LEN(line) BETWEEN 1 AND 127)
  version    bigint        NOT NULL,                                  -- CHECK (version >= 1)
  created_at datetime2(6)  NOT NULL DEFAULT SYSUTCDATETIME(),
  CONSTRAINT kopi_migration_pk PRIMARY KEY (line, version)
);
```

The DDL above is a summary of the main line at version 2. The authoritative definitions are `src/KopiQueue.SqlServer/Migrations/main/001_initial_schema.up.sql` (plan task 5.1) and `002_faster_job_writes.up.sql` (#223, plan task 7.8), whose columns, indexes and constraints `SqlServerMainLineTests` checks against a real SQL Server.

SQL Server notes:

- **Migration line.** The `main` line starts at version 1. It creates all four tables, and the migration table has the `(line, version)` shape from the start: SQL Server needs none of PostgreSQL's eight River versions. Until `0.5.0-beta` ships, M5 tasks may still change version 1; after that, a change needs a new version. Version 2, "faster job writes", shards the running and finalised indexes (#223) and drops the `ISJSON` checks (plan task 7.8).
- **Shards of the running and finalised indexes (version 2, #223).** Every fetch adds its jobs to the running index, keyed by `attempted_at`, and every completion adds them to the finalised index, keyed by `finalized_at`. Both times are "now", so all of them wrote to the last pages of these two indexes, and under concurrent load sessions queued on those pages' latches (`PAGELATCH_EX`). Throughput then stayed flat however many sessions fetched: about 4,000–4,600 jobs/s at 32 and 64 producers on the development laptop, on SQL Server 2019 and 2025, and 6,400–7,700 with version 2. Version 2 leads both keys with `shard`, a computed, non-persisted column: the block of 64 IDs, modulo 8. A fetch takes jobs inserted together, mostly with consecutive IDs, so it writes to one or two of the 8 ends, not to all of them, as `id % 8` would make it. The rescuer and the job cleaner seek each shard and merge the results, oldest first as before. The cleaner costs more: SQL Server maintains an index keyed on a non-persisted computed column outside the clustered delete, with spools, and under the benchmark's load the cleaner's single session deleted about 5,600–7,300 jobs/s at most. Persisting the column would avoid that, but its migration rewrites every row. Measurements: [`benchmarks/sqlserver-job-latches.md`](benchmarks/sqlserver-job-latches.md).
  - **Upgrading.** Rebuilding the two indexes reads every running and finalised job and blocks writes to the job table meanwhile. Earlier versions' statements name the old keys in `FORCESEEK` hints, which SQL Server refuses to compile against the new ones (error 362). So once version 2 is applied, a client of an earlier KopiQueue version still fetches, completes and inserts, but its rescuer and job cleaner fail. Upgrade every client, or migrate down to version 1 before going back to an earlier version.
- **Schema and prefix.** The schema defaults to `dbo`. It can't be left unset, as PostgreSQL's can to use the `search_path`. The prefix defaults to `kopi_`. Both are validated before they are substituted (NFR-SEC-01), and the schema is quoted with `QUOTENAME` rules.
- **Named constraints.** Every constraint is named after the prefix, defaults included. SQL Server scopes constraint names to the schema, so names without the prefix would stop two prefixes sharing a schema.
- **Binary collation.** `state`, `kind`, `queue`, the leader columns and the migration line use `Latin1_General_100_BIN2`. They then compare case-sensitively and ordinally, as on PostgreSQL, whatever the database's default collation is (usually case-insensitive). A parameter compares under the column's collation, so seeks still use the indexes.
- **Parity with PostgreSQL.** `max_attempts DEFAULT 25` and `kopi_queue.updated_at DEFAULT SYSUTCDATETIME()` match PostgreSQL's version 7. The length checks allow 1-127 characters, as `JobValidation` and PostgreSQL's `char_length < 128` do.
- **The server's clock is coarse under load.** On a loaded CI runner, SQL Server 2025 on Linux returned the same `SYSUTCDATETIME()` to statements 60 ms apart, and was up to 120 ms behind the client's clock, but never went back; 2022 on the same runners stayed within 10 ms (#158). Nothing in KopiQueue needs two statements' times to differ: intervals, leases and retention are seconds or longer. The conformance tests wait for the database's clock to pass a stored time (`WaitForDatabaseClockPastAsync`) instead of sleeping a fixed time.
- **No JSON checks (version 2, plan task 7.8).** Version 1 checked that `args`, `metadata` and `tags` on the job table, and `metadata` on the queue table, were valid JSON (`ISJSON`). The M7 benchmarks found that the check constraints took 20–27% of a bulk insert's server CPU, and the `ISJSON` checks are the only ones that parse anything ([`benchmarks/sqlserver-m7.md`](benchmarks/sqlserver-m7.md)). Version 2 drops them, by the owner's decision (2026-12-13). `attempted_by` and `errors` were never checked.
  - **What still guarantees valid JSON:** KopiQueue writes metadata from a `JsonObject` and tags from a list, so those are always valid. Args come from the args serializer: the built-in one always writes valid JSON, and a custom `IJobArgsSerializer` must too.
  - **What's lost:** invalid JSON written by a custom serializer or by another tool is stored. It fails when it's read: a job's attempt fails when its args can't be deserialised, and the admin API's metadata filter fails on a row whose metadata isn't JSON. PostgreSQL's `jsonb` still rejects it at insert. The client doesn't check args JSON either, by the owner's decision (2026-12-13): it would spend some of the saved CPU in every app, for a fault only a custom serializer can make, so the requirement is documented on `IJobArgsSerializer` instead.
  - **Down to version 1** adds the checks back `WITH CHECK`, so it reads every job and queue and fails if a row isn't JSON.
- **Session options.** Filtered indexes and indexed computed columns need `ANSI_NULLS`, `QUOTED_IDENTIFIER`, `ANSI_PADDING`, `ANSI_WARNINGS`, `ARITHABORT` and `CONCAT_NULL_YIELDS_NULL` ON, and `NUMERIC_ROUNDABORT` OFF, in every session that writes the table. SqlClient's defaults satisfy this, with one subtlety verified in M0: SqlClient leaves `ARITHABORT` **OFF**, but at compatibility level ≥ 90 `ANSI_WARNINGS ON` implies it.
  - `SqlServerSessionCheck` reads the session's options and the database's compatibility level, which must be at least 150 (NFR-COMP-02a).
  - When a session would break writes, it throws `KopiQueueConfigurationException`, naming each wrong setting. Such a session usually comes from other code, for example code that ran `SET ANSI_WARNINGS OFF`.
  - The migrator runs the check on every session it opens.
  - The executor (task 5.2) checks pooled sessions until one passes, once per driver. They come from KopiQueue's own pool, and SqlClient resets a session's SET options when it reuses it, which a test confirms. A caller's session is checked on the first operation of each executor made for its transaction, since the caller's code may have changed it.
- Every batch statement stays below 5,000 rows (the lock-escalation threshold), so row locks never escalate to a table lock while producers fetch.

## 5. Key algorithms

### 5.1 Fetch (producer)

```sql
WITH locked AS (
  SELECT id FROM river_job
  WHERE state = 'available' AND queue = @queue AND scheduled_at <= now()
  ORDER BY priority, scheduled_at, id
  LIMIT @limit
  FOR UPDATE SKIP LOCKED
)
UPDATE river_job j
SET state        = 'running',
    attempt      = j.attempt + 1,
    attempted_at = now(),
    attempted_by = (j.attempted_by || @client_id::text)[greatest(1, cardinality(j.attempted_by) - 99):]
FROM locked
WHERE j.id = locked.id
RETURNING j.*;
```

Producer loop (pseudo):

```
loop:
  wait until (insert notification for my queue) OR (poll timer, default 1 s) OR stop
  if paused: continue
  wait out the fetch cooldown (default 100 ms) since the last fetch   // coalesces bursts
  free = MaxWorkers - running
  if free == 0: continue            // woken again when an executor finishes
  jobs = Fetch(limit = min(free, FetchBatchMax))
  for job in jobs: start Executor(job) on a slot
  if jobs.Count == limit: schedule an immediate refetch (more work is likely)
```

`UPDATE ... RETURNING` returns rows in no particular order, so the driver sorts them into fetch order. `attempted_by` keeps its newest 100 entries, as River's does.

Concurrency control: each producer tracks its running jobs and fetches no more than `MaxWorkers` minus the running count. A slot is released after the completer has *accepted* the result, not after it has been written to the database. This keeps slots from waiting on database writes.

### 5.2 Execute (executor)

```
using scope = services.CreateAsyncScope()
args   = serializer.Deserialize(job.Args, registry.TypeFor(job.Kind))       // NFR-SEC-02
worker = registry[job.Kind].Create(scope)   // from the scope, or constructed with its dependencies
timeout = worker.Timeout(job) ?? options.JobTimeout                          // default 1 min
using cts = CreateLinkedTokenSource(clientHardStopToken, jobCancelToken)
cts.CancelAfter(timeout)
try   await pipeline(options.WorkerMiddleware..., worker.WorkAsync)(context, cts.Token)   // first registered outermost
      → Completed
catch JobCancelException     → Cancelled (reason recorded in errors)
catch JobSnoozeException(d)  → Snoozed(d)
catch OperationCanceledException when the hard stop fired → Interrupted
catch OperationCanceledException when the timeout fired → Error(timeout)
catch Exception e            → Error(e)
if Error: errorHandler?.HandleErrorAsync(job, e, source) may turn it into Cancelled  // after the scope is disposed
outcome → completer.Enqueue(job.Id, outcome)
```

**A worker or a scope that throws when disposed.** The executor disposes the job's worker, if it created it, and then the job's DI scope, after the attempt has ended. An error from either is logged (2114) and goes no further: the attempt's outcome is stored as it was, completed or failed. The error isn't added to the job's errors. Before, it escaped the executor, so no outcome was stored. The job stayed `running` until the rescuer took it for stuck and ran it again, though its work was done, or for good if it had no timeout (FR-EXE-08).

**A callback that throws at the timeout** (task 7.14, [#211](https://github.com/sujanto-gaws/KopiQueue/issues/211), decided 2026-12-02 by the owner):

- **Before:** the timeout was a `CancellationTokenSource(timeout, timeProvider)`. Its own timer cancelled it, and so ran the worker's callbacks, on a timer thread where nothing caught their errors. On the system's timers, that ended the process (FR-EXE-08).
- **Now:** the executor starts a timer of its own on the client's `TimeProvider`, and the timer cancels a plain source inside a `try`.
  - **A callback's error** is logged (2113). The attempt times out as usual, with the timeout as its error, and the callback's error isn't added to the job's errors. The token is cancelled and the other callbacks run either way.
  - **A timer that fires after the job ended** finds the source disposed, and does nothing. The timer is stopped before the source is disposed.
  - **A timeout too long for a timer** is checked as the constructor checked it, against the real limit of about 49.7 days, whatever the clock.
- **The other ways the token is cancelled** were already handled: an external cancel logs a callback's error (2010, §5.8), and a hard stop throws it from `StopAsync` at the end (§5.9).

**Worker middleware (plan task 6.1, FR-EXE-09).** `IWorkerMiddleware.InvokeAsync(JobContext, next, ct)` wraps each attempt. `JobContext` carries the fetched `JobRow`, the deserialised args (the instance the worker gets), the worker's type and the job's DI scope. The pipeline runs after the worker is created and inside the timeout, so `ct` is the worker's token and the job's timeout, an external cancel and a hard stop all reach the middleware. What a middleware throws is classified exactly as a worker's exception, so `JobControl.Cancel` and `JobControl.Snooze` work from middleware too. A middleware that returns without calling `next` skips the worker and the job completes; calling `next` a second time throws `InvalidOperationException`, which fails the attempt. An attempt that fails before the worker exists (no worker for the kind, args that do not deserialise, a worker that cannot be created) does not run the middleware. The middleware are instances shared by every job, registered with `KopiClientOptions.WorkerMiddleware` or `KopiQueueBuilder.AddWorkerMiddleware` (an instance, or a type resolved from the application's services once, when the client is created). With none registered the executor calls the worker directly, as before.

**Error handler (plan task 6.2, FR-ERR-05).** `IJobErrorHandler.HandleErrorAsync(JobErrorContext, ct)` runs once for each attempt that ends in an error, after the job's scope is disposed and before the completer gets the outcome. It does not run for a job that completes, a `JobControl` cancel or snooze, an external cancel or an interrupted attempt. `JobErrorContext` carries the fetched `JobRow`, the exception, `IsLastAttempt` and `Source`:

- `Worker`: the worker or a worker middleware threw.
- `Timeout`: the attempt timed out. The exception is a `TimeoutException` with the token's `OperationCanceledException` inside.
- `Setup`: the attempt failed before its worker ran. There is no worker for the kind (a `KopiQueueConfigurationException`), the args did not deserialise, the worker could not be created, its `Timeout` override threw, or the job's timeout is too long for a timer (also a `KopiQueueConfigurationException`).

River documents two methods, `HandleError` and `HandlePanic`. .NET has no panics: a worker reports failure by throwing, so KopiQueue has one method, and `Setup` marks the failures that escaped the worker's own handling, the second half of FR-ERR-05. Returning `null` keeps the outcome. `JobErrorResult.Error` and `Trace` replace the message and trace that are recorded, for example with secrets removed (NFR-SEC-03); `null` keeps the exception's, and an empty `Trace` records none. Whatever is recorded, from the handler or not, is then cut to the limits in §4.1. `JobErrorResult { Cancel = true }` cancels the job for good instead of retrying or discarding it, with the error recorded, as River's documented `SetCancelled` does. A handler that throws is logged (event 2111) and the outcome stands. The token is the client's hard stop. The handler is one shared instance, set with `KopiClientOptions.ErrorHandler` or `KopiQueueBuilder.UseErrorHandler` (an instance, or a type resolved from the application's services when the client is created). Without one, failures are only logged, as before.

Job control from workers uses exceptions, the idiomatic .NET way to unwind. Static helpers make the code read naturally:

```csharp
throw JobControl.Cancel("customer deleted");
throw JobControl.Snooze(TimeSpan.FromMinutes(5));
```

Classifying outcomes into states:

| Outcome | New state | Fields |
|---------|-----------|--------|
| Completed | `completed` | `finalized_at = now()` |
| Interrupted (hard stop) | `available` | `scheduled_at = now()`, `attempt = attempt − 1`; no error |
| Error, attempt < max | `retryable`, or `available` if due within the scheduler interval | `scheduled_at = now() + NextRetry(job)`, append to `errors` |
| Error, attempt ≥ max | `discarded` | `finalized_at = now()`, append to `errors` |
| Cancel | `cancelled` | `finalized_at = now()`, append to `errors` |
| Snooze(d) | `scheduled`, or `available` if due within the scheduler interval | `scheduled_at = now() + d`, `attempt = attempt − 1`, `metadata.snoozes = snoozes + 1` |

These are River v0.51.2's rules (`jobexecutor.reportResult` and `reportError`), read from its source in task 2.4. An earlier draft of this table had a snooze raise `max_attempts`; River decrements `attempt` instead, which also keeps a snooze out of an attempt-based backoff.

### 5.3 Batch complete

```sql
UPDATE river_job j
SET state        = u.state,
    finalized_at = u.finalized_at,
    scheduled_at = coalesce(u.scheduled_at, j.scheduled_at),
    max_attempts = coalesce(u.max_attempts, j.max_attempts),
    errors       = CASE WHEN u.error IS NULL THEN j.errors ELSE array_append(j.errors, u.error) END,
    metadata     = j.metadata || coalesce(u.metadata_patch, '{}')
FROM unnest(@ids, @states, @finalized_at, @scheduled_at, @max_attempts, @errors, @metadata_patch)
     AS u(id, state, finalized_at, scheduled_at, max_attempts, error, metadata_patch)
WHERE j.id = u.id
  AND j.state = 'running'            -- guard: don't clobber a concurrent rescue or delete
RETURNING j.*;
```

- Flushed when the batch reaches 2,000 rows or 50 ms have passed, whichever comes first.
- If a job was cancelled from outside while running (`metadata.cancel_attempted_at` is set) and the worker then returned an error, the outcome becomes `cancelled`, not `retryable`.
- When the database is unavailable, the completer retries with backoff. Its bounded input channel fills, which naturally slows the producers down (back-pressure).
- Events are published only after the batch commits (NFR-REL-03).

Completer variants (option): `Batch` (default), `Async` (one update per job, run in parallel), and `Inline` (synchronous, mainly for tests).

### 5.4 Retry policy

```csharp
public interface IRetryPolicy { DateTimeOffset NextRetry(JobRow job, DateTimeOffset now); }

// Default: n^4 seconds, ±10% jitter, capped at 24 h, where n = errors.Count + 1 (as River: errors, not attempts).
// 1st error → 1 s, 2nd → 16 s, 3rd → 81 s, 5th → ~10 min, 10th → ~2.8 h, 25th → capped.
```

The worker's `NextRetry(job)` override wins over the client policy. It returns a delay (`TimeSpan?`), not a time, so a worker needs no clock and tests stay deterministic under `FakeTimeProvider`; `null` means "use the policy".

### 5.5 Leader election

```sql
-- Try to win (every ElectInterval, default 5 s, when not leader). A row back ⇒ won.
INSERT INTO river_leader AS l (leader_id, elected_at, expires_at)
VALUES (@id, now(), now() + @ttl)
ON CONFLICT (name) DO UPDATE
  SET leader_id = EXCLUDED.leader_id,
      elected_at = CASE WHEN l.leader_id = EXCLUDED.leader_id THEN l.elected_at ELSE EXCLUDED.elected_at END,
      expires_at = EXCLUDED.expires_at
  WHERE l.expires_at < now() OR l.leader_id = EXCLUDED.leader_id
RETURNING l.leader_id;

-- Renew (every ElectInterval when leader). No row ⇒ lost leadership
UPDATE river_leader SET expires_at = now() + @ttl WHERE leader_id = @id RETURNING leader_id;

-- Resign (graceful stop): expire the lease and announce in one statement, only if this client held it (#240: the row
-- stays, so an empty table means a crash; River deletes it)
WITH resigned AS (UPDATE river_leader SET expires_at = now() WHERE leader_id = @id AND expires_at > now() RETURNING leader_id)
SELECT r.leader_id, pg_notify('<schema>.river_leadership', json_build_object('leader_id', r.leader_id, 'action', 'resigned')::text)
FROM resigned AS r;   -- channel over 63 bytes: skipped, as for inserts
```

Implemented in plan task 3.1 (`Execution/Elector`, driver operations `LeaderAttemptElectAsync`, `LeaderAttemptReelectAsync`, `LeaderResignAsync`; SQL in `KopiQueue.Npgsql/Sql/leader_*.sql`):

- A holder that tries to win again keeps the lease, so the attempt is safe to repeat.
- The TTL (default 15 s, at least 2 × ElectInterval) is larger than ElectInterval (5 s) plus jitter (±10%), so one slow renewal does not cost leadership.
- **Safety margin:** the leader steps down at TTL − TTL/3 after the start of its last successful election or renewal, measured before the statement was sent, unless a renewal succeeds first. It measures this with its clock and with timestamps, and uses whichever shows **less time left** (#202). The clock can move back, which would delay the step-down, and timestamps might not count time when the computer is suspended. Each renewal is cancelled at that time, and the elector stops waiting for it then even if the driver hasn't returned, so a hung connection cannot delay the step-down. Npgsql, for one, waits up to its CancellationTimeout (2 s by default) for the server to confirm a cancellation, and a server that died mid-statement never confirms it. The renewal it gives up on ends by itself; if it still succeeds, it only extends the client's own lease. An election that answers after that time isn't used: the client leads only after its next election. If the timer for that can't start, the renewal isn't sent, and counts as failed. Losing the lease to another client (renewal returns no row) steps down at once.
- **After a crash of PostgreSQL** (task 7.2's stress suite found this): `river_leader` is `UNLOGGED`, so crash recovery empties it, while the leader keeps leading until its own step-down, up to TTL − TTL/3 after its last renewal. A follower that won the empty table at once would lead alongside it. So while the table is empty, the election grants no lease until the server has been up for `LeaderTtl` (`pg_postmaster_start_time()`); by then any leader from before the crash has stepped down. A row that survived, as after a clean restart, follows the usual rules. For that, the PostgreSQL driver resigns by expiring the lease, keeping its row, and a renewal holds only an unexpired lease, checked against `clock_timestamp()`: a renewal still running when its client resigns waits for the resignation's row lock and must then find the lease expired, and `now()`, from before the resignation, would not ([#245](https://github.com/sujanto-gaws/KopiQueue/pull/245)); an empty table then means a crash or a new table, and a resignation still hands over at once. The cost is a pause in maintenance of up to one lease after a crash, or when a new server starts. **After a failover to a standby** the table is empty too, because unlogged tables are not replicated, but the standby started long ago, so the rule above does not hold an election back, and the leader from before the failover may still think it leads. Such a server has replayed a transaction that was committed after it started: `pg_last_xact_replay_timestamp() > pg_postmaster_start_time()`, which stays true until the server restarts. (After a crash, what is replayed was committed before the start; on PostgreSQL 18 the function then returned `NULL`.) There, the first election on an empty table writes a lease for nobody, under a leader ID that no client has, and no client wins until it expires a whole lease later. Then it is taken over like any expired lease. The old leader's renewals fail on the new server, and its last renewal on the old one was before the promotion, so it has stepped down by then. The cost is a pause in maintenance of one lease after a failover, and once for each new leader table made on a server that was a standby since it last started. CI tests this with a real promotion on PostgreSQL 14 to 18 (`NpgsqlFailoverTests`): `tests/pg-failover/start.sh` starts a primary and a streaming standby in Docker, a client leads on the primary, the test promotes the standby with `pg_promote()`, and on the promoted server no client wins, the old leader can't renew, and one client wins once the lease for nobody has expired. A promotion can't be undone, so the pair serves one run; the project's two runtimes run at once, and the second to claim the pair skips. What the rule can't cover: a standby that is promoted before it has replayed any transaction committed after its own start, and an old primary that clients can still reach after the failover. The second is the deployment's to prevent: the failover must fence the old primary (stop it, or cut its clients off) before clients reach the new one, as any PostgreSQL failover must to avoid two primaries taking writes. A managed service's failover is checked in task 7.4. Stepping down awaits the leadership callback, which stops the maintenance services (task 3.2) **before** the lease can pass to another client. Maintenance must also be safe when two leaders briefly overlap: every maintenance statement is idempotent and uses `SKIP LOCKED`.
- **Limits** ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202)): `LeaderTtl` is at most 74 days and `ElectInterval` at most 37, in every notification mode. A leader woken while it is being elected renews at once, and that renewal's timer can be almost 2/3 of the TTL. At 74 days that is 49.33 days; .NET timers can't wait longer than about 49.7 days. `ElectInterval` alone could be 45 days with jitter, but the TTL has to be at least twice as long. A clock that moves back can't make that timer longer, because timestamps limit it too.
- **Unexpected errors** ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202)) are logged (2307) and don't end the loop. It tries again after its usual wait or 1 minute, whichever is shorter, but a leader never waits past its step-down time. If the time left can't be worked out, it waits 1 second at most. A leader keeps leading until it would have stepped down anyway. If the retry's timer can't start on the client's clock, it uses the system's, so it doesn't retry in a tight loop. If the log fails when a client is elected or steps down, the leadership callback still runs. The loop can still end if logging the unexpected error fails.
- **Waking:** a follower tries at once when another client's `resigned` notification arrives, and after the notifier reconnects. Its own resignation, and other messages, are ignored. Nothing is announced on election, as River (§4.3).
- **Stop:** the leader steps down, then resigns, within `HardStopGrace` (§5.9 step 5), even if the loop has failed or stepping down fails. Disposing without stopping, like a crash, leaves the lease to expire.
- Only a client that works jobs elects; an insert-only client never touches the lease (§6.2).
- `ClientId` is at most 127 characters, the limit of `river_leader.leader_id`; the default ID shortens the machine name to fit.

### 5.6 Unique jobs

- **Unique key** (reconstructed black-box in spike 0.8; reproduces 22 of 22 River v0.51.2 golden vectors): `SHA-256` over the concatenation of the enabled parts, in this order:
  - `&kind=<kind>`, unless `ExcludeKind` is set;
  - `&args=<canonical args>` (`ByArgs`);
  - `&period=<floor(now / period) * period as RFC 3339 UTC, seconds, "Z">` (`ByPeriod`);
  - `&queue=<queue>` (`ByQueue`).
- **Canonical args:** the top-level members of the serialised args, restricted to properties marked `[UniqueKey]` if the type has any. They are sorted bytewise by name; nested objects are not re-sorted. The state set and the period length are **not** part of the key.
- **Values** are written again as Go's `encoding/json` writes them (DQ-8, closed), so Go and .NET producers of the same args get the same key. `UniqueArgsEncoding.Verbatim` copies each value's JSON text as serialised instead.
- `unique_states` is a bitmask of the states in which the key "occupies" the slot. The partial unique index enforces it only while the row's current state is in the mask. The bit order in `bit(8)` text, left to right, is `scheduled, running, retryable, pending, discarded, completed, cancelled, available`, so as an integer available = 1 and scheduled = 128, exactly as in the SQL Server `tinyint`. The default is `11110101`.
- Insert:

```sql
INSERT INTO river_job AS existing (...) SELECT ... FROM unnest(...)
ON CONFLICT (unique_key)
  WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL
        AND river_job_state_in_bitmask(unique_states, state)
DO UPDATE SET kind = existing.kind              -- no-op update, so RETURNING gives the existing row
RETURNING ..., NOT (xmax = 0) AS unique_skipped_as_duplicate, unique_key;
```

- A job leaving the "occupied" states, for example to `discarded`, frees the slot automatically because the partial index no longer covers it.

**Implemented** (task 4.1, #41): the key builder and the state bitmask, shared by both drivers and internal until the unique insert (task 4.2) exposes them.
- `UniqueKey.Compute(kind, argsJson, queue, now, UniqueOptions, uniqueMembers, encoding)` returns the 32-byte key. `UniqueKey.Preimage` returns the text it hashes.
  - `uniqueMembers` are the JSON names of the members marked unique; task 4.2 resolves them from `[UniqueKey]`.
  - Names are sorted by their UTF-8 bytes, not UTF-16 code units, as the vectors require.
  - The period is `now` to the whole second, rounded down to a multiple of the period since the Unix epoch.
- **Values** are re-encoded in Go-compatible form by default (DQ-8, `GoJson`). `UniqueArgsEncoding.Verbatim` copies them as serialised.
- **Rejected:** `ByArgs` with args that are not a JSON object (River rejects them too, spike 0.8); a period that is not positive; and `ExcludeKind` with no other dimension, which would put every such job of every kind in one slot. The vectors don't settle that last case, so it is KopiQueue's choice.
- **`UniqueStates`:** the mask of a state set (`null` for the default `11110101`), FR-UNQ-04's check that available, pending, running and scheduled are included, and the `bit(8)` text for PostgreSQL.
- **Acceptance:** `UniqueKeyTests` reproduces all 22 vectors of `tests/KopiQueue.Npgsql.Tests/Migrations/River/v0.51.2/unique-keys.jsonl` with both encodings. The test project links that file instead of copying it.
- **Not covered by the vectors:** Go writes U+0008 and U+000C as short escapes (`b`, `f` after a backslash) from Go 1.22 on, and so does `GoJson`. A Go producer built with an older Go would differ for strings that contain them.

**Implemented** (task 4.2, #42): unique inserts, single and in bulk (FR-UNQ-02, -03, -05).
- **Public API:**
  - `InsertOptions.Unique` takes a `UniqueOptions` with `ByArgs`, `ByPeriod`, `ByQueue`, `ByState` and `ExcludeKind`.
  - `[UniqueKey]` marks the args members that are part of the key.
  - `KopiClientOptions.UniqueArgsEncoding` (and `KopiQueueOptions`) chooses the encoding; the default is `GoCompatible`.
- **Options with nothing set enforce nothing**, as River's docs say. `ByState` alone makes the kind unique on its own.
- **The client builds the key and states** while validating the insert, before any SQL. The period uses the client's clock, as River's docs say ("the current time is rounded down"). Errors name the option `Unique`, and the job in a batch.
- **Marked members** are mapped to JSON names by the serialiser, through `IJobArgsSerializer.GetUniqueMemberNames`, and cached per type.
  - `SystemTextJsonArgsSerializer` reads them from its `JsonTypeInfo`, so naming policies, `[JsonPropertyName]` and source-generated contexts all work.
  - The default implementation, for custom serialisers, throws `NotSupportedException` for a type that marks members, rather than silently hashing all of them.
- **PostgreSQL insert:** the batch statement above, one per batch.
  - The no-op update keeps the existing kind (`existing.kind`, not `EXCLUDED.kind`): with `ExcludeKind`, a duplicate of another kind must not rename the job that holds the key.
  - A key the batch repeats is sent once; the later jobs return the first one's row as skipped. Sending both would fail, because `ON CONFLICT DO UPDATE` cannot touch one row twice.
  - Results are matched to the input by `unique_key` for unique jobs, and by ascending id for the others.
  - **Key order** (fixed in task 4.6): rows are inserted in unique-key order, keyless rows last.
    - Before the fix, they went in input order. Two concurrent batches holding the same keys in different orders could then each hold a key the other waited for, and PostgreSQL aborted one with a deadlock (`40P01`). Eight clients inserting the same 40 keys did so in every run.
    - Now every batch takes its key slots in one order. Ids are still drawn from the sequence in input order, in a CTE before the sorted insert: `nextval` is volatile, so it is evaluated after its own query's `ORDER BY`. Inserted jobs therefore keep ids that ascend with the input, and a batch still runs first in, first out.
    - A caller transaction that runs several inserts can still deadlock with another doing the same in the opposite order, as any two transactions taking rows in opposite orders can.
- **The fast insert rejects unique jobs** with `NotSupportedException`: `COPY` cannot skip duplicates, and River's docs list unique options only for `Insert` and `InsertMany`.
- **A second transaction inserting a held key waits** for the first: a commit makes it a duplicate, a rollback lets it insert. The conformance suite covers both.
- **Acceptance:** `NpgsqlUniqueTests` stores the golden vectors' keys "field tags" and "all dims" through the client, dedupes against a row written as a River producer writes it, and stores one job from 16 concurrent clients (UC-4).
- **Open question:** River's docs don't say from which instant periods are counted. KopiQueue counts from the Unix epoch, which matches the vectors' 15 min, 1 h and 24 h. Any period that divides a day gives the same windows from any midnight. A 7-day period, or a sub-second part, could start its windows elsewhere than River's.

### 5.7 Maintenance services (leader only)

| Service | Interval (default) | Statement sketch | Batch |
|---------|--------------------|------------------|-------|
| Scheduler | 5 s | `UPDATE ... SET state='available' WHERE state IN ('scheduled','retryable') AND scheduled_at <= now() ... SKIP LOCKED`, then one `river_insert` notify per affected queue | 10,000 |
| Rescuer | 1 min | Select `running` jobs with `attempted_at < now() - RescueStuckJobsAfter` (default JobTimeout + 1 h). Retry with backoff or discard; append a "stuck" error | 1,000 |
| Job cleaner | 30 s | `DELETE` finalised jobs past their retention, by state, via `ctid` with `SKIP LOCKED` | 1,000 |
| Queue cleaner | 1 min | `DELETE FROM river_queue WHERE updated_at < now() - 24h` | 1,000 |
| Periodic enqueuer | dynamic (next tick) | Computes the next tick of each periodic job and inserts its job, unique for that tick | n/a |
| Reindexer (opt-in) | daily | `REINDEX INDEX CONCURRENTLY` on the args/metadata GIN indexes | n/a |

Each service loops: run one batch, and if the batch was full, run again at once; otherwise sleep for the interval, with ±10% jitter.

Implemented in plan task 3.2 (`Execution/MaintenanceHost`, FR-MNT-07): a service is an `IMaintenanceService` with a name, an interval, a batch size and `RunBatchAsync(ct)`, which runs **one statement** of at most the batch size and returns the rows it handled, so no lock outlives a batch. The elector's leadership callback starts one loop per service when the client wins and, on stepping down, cancels the loops and **waits for them** before the elector reports that it no longer leads (§5.5), so maintenance has stopped before the lease can pass on. A failed batch is logged and tried again after the interval; it never ends the loop. A failed wait doesn't end it either: it's logged (2404), and the next batch runs after the interval or 1 minute, whichever is shorter. Whatever fails while stopping, the host no longer counts as running, so the services start again when the client next wins (#202). The first batch runs as soon as leadership is won. The services themselves join with tasks 3.3–3.5. The **queue cleaner** (task 3.5, FR-MNT-05) is the first: driver operation `QueueDeleteExpiredAsync`, a `DELETE … WHERE name IN (SELECT … WHERE updated_at < now() - retention ORDER BY name LIMIT n FOR UPDATE SKIP LOCKED)`, every minute in batches of 1,000, judged by the database's clock. Jobs of a deleted queue are untouched. It is off when `QueueRetention` is `null`.

#### Scheduler: behaviour spec (plan task 3.3, FR-SCH-01, FR-SCH-02, FR-MNT-02)

This spec is for the contributor who writes the scheduler (#35).
- **Clean-room:** its author has read River's job queries (disclosed on #111–#113), so it states behaviour only. It contains no SQL, and nothing taken from River's source.
- **Sources:** KopiQueue's requirements and design, and River's public docs: [scheduled jobs](https://riverqueue.com/docs/scheduled-jobs), [maintenance services](https://riverqueue.com/docs/maintenance-services#scheduler) and [unique jobs](https://riverqueue.com/docs/unique-jobs).
- **The implementer** must not read River's source (CONTRIBUTING.md) or run River (ADR-008). Where this spec is silent, decide from the sources above, or ask on #35.

**What it does**
1. **Where it runs:** on the leader only, as an `IMaintenanceService` named `scheduler`, in the maintenance host (task 3.2). Every `SchedulerInterval` (default 5 s, ±10% jitter), and at once again after a full batch. The first batch runs as soon as leadership is won.
2. **Which jobs:** each batch promotes up to 10,000 jobs (`BatchSize`) whose state is `scheduled` or `retryable` and whose `scheduled_at` is at or before the **database's** current time (as the queue cleaner does, so client clock skew doesn't matter). River's docs: "The scheduler makes scheduled jobs available when they are due"; "it queries for jobs that are ready to be attempted again and makes them `available`".
3. **One statement per batch** (FR-MNT-07). A job row another transaction holds is skipped and picked up by a later batch. It never waits for a lock.
4. **The change:** the state becomes `available`. `scheduled_at`, `attempt`, `errors`, `attempted_at`/`attempted_by` and `metadata` stay as they are. The job keeps its place in fetch order by `priority, scheduled_at, id`.
5. **Unique conflicts.**
   - A `scheduled` job can't conflict. FR-UNQ-04 requires every custom unique-states set to include `scheduled` and `available`, so the slot is already occupied.
   - A `retryable` job can conflict when its unique states leave out `retryable`, and a duplicate with the same `unique_key` was inserted while it waited.
   - River's docs: "If `retryable` is removed from the list, it's possible for an erroring job to hit a conflict when it is retried (because a duplicate has since been inserted). In this scenario, River will move the conflicting job to `discarded` since it cannot be retried."
   - KopiQueue does the same: such a job becomes `discarded`, with `finalized_at` set to the database's now.
   - A conflict must not fail the batch: the other jobs in it are still promoted.
6. **Notification:** after a batch, one `river_insert` notification (§4.3, `{"queue":"<name>"}` on the schema-qualified channel) for each queue that got at least one job. It is sent in the batch's transaction, so it is delivered only on commit (as FR-INS-07 does for inserts). Discarded jobs don't notify. Poll-only clients pick the jobs up at their next `FetchPollInterval`.
7. **Result:** the service returns the number of jobs it handled, promoted plus discarded, so a full batch runs again at once.

**Configuration**
- `KopiClientOptions.SchedulerInterval`, default 5 s, and the same on `KopiQueueOptions`, mapped in `KopiQueueHostedService.ToClientOptions`.
- The executor already uses a `SchedulerInterval` (`JobExecutorOptions`, §5.2): a retry or snooze due within one interval goes straight to `available`. Both must take the client's single value, so a job is never left waiting for a scheduler that runs less often than the executor assumes.
- Validation: positive.

**Driver operation:** an `IKopiExecutor` method (experimental, `KQ0001`), for example `JobScheduleAsync(JobScheduleParams { Max })`. It returns the promoted and discarded jobs, or at least their ids, queues and new states, so tests and later metrics (task 6.4) can use them. SQL for PostgreSQL goes in `src/KopiQueue.Npgsql/Sql/`; SQL Server follows in task 5.6 (#52), poll-only with local wake (FR-DB-04).

**Tests the task needs** (with 3.8, #40)
- **Conformance:**
  - due `scheduled` and `retryable` jobs become `available`;
  - jobs not yet due, and jobs in other states, are untouched;
  - at most `Max` jobs per call;
  - a row another transaction holds is skipped and promoted by a later call;
  - the retryable unique conflict discards only the conflicting job.
- **Npgsql:**
  - only the leader schedules (an insert-only or follower client doesn't);
  - one notification per affected queue, none on rollback;
  - a job inserted with a `ScheduledAt` a few seconds ahead runs within `SchedulerInterval` plus jitter of its due time.
- **Unit:** the service's batch size and interval, and the option's validation and mapping.

**Open questions**
- **FR-SCH-02 says "within ≤ 5 s".** A 5 s interval with ±10% jitter can take up to 5.5 s, and a busy producer adds its fetch latency on top. Either the requirement states the bound as "within `SchedulerInterval` + 10%", or the default interval comes down (for example to 4.5 s). This is the owner's decision.
- **The discarded job's error:** River's docs don't say whether an error is appended to a job discarded for a unique conflict. Recommendation, KopiQueue's own choice: append one, like the rescuer's "stuck" error (§5.7 table), so `errors` explains why the job ended. Its text is KopiQueue's.

**Implemented** (task 3.3, #35), from this spec only:
- `Execution/Scheduler` (`scheduler`, `SchedulerInterval`, batches of 10,000) runs on the leader beside the queue cleaner. `KopiClientOptions`/`KopiQueueOptions.SchedulerInterval` (default 5 s, positive) is also the executor's interval.
- Driver operation `JobScheduleAsync(JobScheduleParams { Max, UniqueConflictError })` returns `JobScheduleResult(Id, Queue, State)` for each changed job, in ID order. PostgreSQL: `job_schedule.sql`, one statement that promotes, discards and notifies.
- **Order:** most overdue first (`scheduled_at, id`), so a backlog larger than a batch drains oldest first.
- **Unique conflicts:** a due job conflicts when promotion would put it into the unique index (its states include `available` but not its current state) and another job holds the key, or an older due job of the same batch enters with the same key. The oldest due duplicate keeps a free slot.
- **The error (open question 2):** the recommended default is followed. A discarded job gets one error in the executor's format: the attempt, the database's now, `JobScheduleParams.DefaultUniqueConflictError`, no trace.
- **Not in the spec:** a conflicting job whose unique states include `discarded` would conflict as `discarded` too, so it stays `retryable` until the slot is free, and is not counted. A duplicate committed by another transaction while a batch runs makes that batch fail on the unique index; the maintenance host logs it and the next batch discards the job.
- **FR-SCH-02 (open question 1):** decided 2026-12-13 by the owner: the requirement now states the bound as `SchedulerInterval` + 10%. The default stays 5 s, so a job can wait up to 5.5 s, plus the pass itself, before it's available, and then the fetch.

#### Rescuer: behaviour spec (plan task 3.4, FR-MNT-03, NFR-REL-02, UC-9)

This spec is for the contributor who writes the rescuer (#36).
- **Clean-room:** its author has read River's job queries (disclosed on #111–#113), so it states behaviour only. It contains no SQL, and nothing taken from River's source.
- **Sources:** KopiQueue's requirements and design, and River's public docs: [maintenance services, rescuer](https://riverqueue.com/docs/maintenance-services#rescuer), [stuck jobs](https://riverqueue.com/docs/stuck-jobs) and [job retries](https://riverqueue.com/docs/job-retries).
- **The implementer** must not read River's source (CONTRIBUTING.md) or run River (ADR-008). Where this spec is silent, decide from the sources above, or ask on #36.

**What it does**
1. **Where it runs:** on the leader only, as an `IMaintenanceService` named `rescuer` (task 3.2). Every minute (±10% jitter), and at once again after a full batch of 1,000. River's docs: "The rescuer looks for 'stuck' jobs and either enqueues them to be reworked, or discards them if they've hit their maximum allowed attempts".
2. **What counts as stuck:**
   - **Candidates:** jobs in state `running` whose `attempted_at` (set when the job was fetched) is older than `RescueStuckJobsAfter`, judged by the **database's** clock.
   - **Longer worker timeouts:** a candidate whose worker's effective timeout is longer gets at least that long. River's docs: jobs with their own `Timeout()` "will be given at least that timeout duration before they're considered stuck".
   - **No timeout:** a worker timeout of `Timeout.InfiniteTimeSpan` disables age-based rescue for that job. River's docs: "disabling a worker timeout disables ordinary timeout-based rescue".
   - **How to get the effective timeout:** resolve the job the way the executor does (§5.2): the worker's `Timeout(job)`, else the client's `JobTimeout`. That needs the args deserialized. If they can't be (unknown kind, bad args), use the client's `JobTimeout`.
3. **What happens to a stuck job:**
   - **Attempts left** (`attempt < max_attempts`): the job becomes `retryable`, with `scheduled_at` set by the same retry rules as a failed attempt (§5.4: the worker's `NextRetry(job)`, else the client's `IRetryPolicy`, else the default policy). It becomes `available` instead if that time is within `SchedulerInterval`, as the executor does (§5.2).
   - **No attempts left:** the job becomes `discarded`, with `finalized_at` set to the database's now.
   - **Either way:** the stuck attempt counts as used. `attempt` was already incremented when the job was fetched, and the rescuer doesn't change it.
   - **The error:** one error is appended to `errors`, in the format the executor writes (attempt, time, message, no trace). Its message is KopiQueue's own wording, saying the job was still running after the threshold and was rescued.
4. **Guarded update:**
   - The rescuer changes a job only if it is **still `running` with the same `attempted_at`** it saw. A job that has finished, or been fetched again, since the rescuer read it is left alone.
   - Reading candidates and updating them are separate short statements. No lock is held between them, and each statement handles at most the batch size (FR-MNT-07).
5. **The original attempt may still be running.** This is at-least-once delivery. River's docs: such jobs "will be rescheduled to run again, potentially alongside an existing execution attempt for the same job".
   - If that attempt later finishes, its completion write changes nothing: `JobSetStateIfRunningMany` only touches jobs still `running` (§5.3). Once the job has been fetched again it is `running` once more, so the completer also passes the attempt that ran (`RanAttempt`), and an outcome for an earlier attempt changes nothing, metadata included. Before this guard, a write delayed by an outage longer than the rescue threshold made a re-fetched job available again while it ran, and a third client ran it at the same time. The stress suite found this on SQL Server (task 7.2).
   - The attempt number alone doesn't tell one run from the next. A snooze or an interruption sets `attempt` back by one, so the next fetch gives the job the same number again. The completer also writes an outcome again when its write fails, and a write can fail after the database committed it: the session was killed, or the server stopped, before the reply came. The second write of a snooze then found the job `running` on the attempt it expected, and made it available while it ran. So the completer also passes the run's `attempted_at` (`RanAttemptedAt`), which every fetch sets anew, and an outcome applies only while the job still has it. This is the rescuer's guard (step 4). On both databases a fetch moves `attempted_at` forward even when the server clock has not: a job whose `attempted_at` the clock has not passed gets that time and a microsecond. On SQL Server, `SYSUTCDATETIME()` can stand still for longer than a snooze and a second fetch take, and CI saw two fetches of one job with the same time. On PostgreSQL, `now()` is the transaction's start, so a job run twice in a caller's transaction, as the worker test harness can, got the same time twice; a clock that was set back could repeat a time too. A job that never ran, or whose `attempted_at` the clock has passed, gets `now()` as before, as River stores it. A column of its own that counts a job's runs would not depend on the clock at all, but River's schema has none, so it isn't added. The 72-hour soak found this on both databases (task 7.2).
   - `RescueStuckJobsAfter` is therefore an upper bound on how long a job may run. Document it as such.
6. **Notification:** a rescued job made `available` directly sends the queue's `river_insert` notification, one per queue per batch, on commit, as the scheduler does. `retryable` and `discarded` jobs don't notify; the scheduler announces a `retryable` job when it promotes it.
7. **Result:** the service returns the number of jobs it handled (rescued plus discarded), so a full batch runs again at once.

**Configuration**
- `KopiClientOptions.RescueStuckJobsAfter`, and the same on `KopiQueueOptions`, mapped in `KopiQueueHostedService.ToClientOptions`.
- Default: `JobTimeout` + 1 h (§7).
- Validation: must be greater than `JobTimeout`, as River's docs require ("Must be greater than JobTimeout if both it and JobTimeout are configured").

**Driver operations** (experimental, `KQ0001`, KopiQueue's own names)
- One to list stuck candidates (`running`, `attempted_at` before a given time, oldest first, at most `Max`, without locking).
- One to apply a batch of guarded rescues (per job: id, expected `attempted_at`, new state, `scheduled_at`, `finalized_at`, the error to append), returning the jobs it changed.
- PostgreSQL SQL goes in `src/KopiQueue.Npgsql/Sql/`; SQL Server follows in task 5.6 (#52).

**Tests the task needs** (with 3.8, #40)
- **Conformance:**
  - candidates are listed by state and age only;
  - the guard leaves alone a job that finished or was fetched again after it was read;
  - retry and discard write the right columns and append exactly one error.
- **Unit (fake clock and driver):**
  - the threshold uses the longer of `RescueStuckJobsAfter` and the worker's timeout;
  - an infinite worker timeout is never rescued by age;
  - retry when attempts are left and discard when none are;
  - the worker's `NextRetry` wins over the policy;
  - a retry due within `SchedulerInterval` goes straight to `available`;
  - the option's validation and mapping.
- **Rescue after a crash:** use `NpgsqlLeaderKillTests` and `tests/KopiQueue.TestNode` (#127). Give the node a worker that blocks, kill the node that holds a running job, and check that the leader rescues the job and a survivor completes it. With a short `RescueStuckJobsAfter`, this meets M3's exit criterion "stuck jobs are rescued".

**Open questions for the owner**
- **Unknown kinds.** River's docs say an unknown kind "can be discarded by the leader". KopiQueue's rolling-deploy behaviour is the opposite: a job whose kind this client has no worker for is retried until a client that has the worker takes it (`NpgsqlClientIntegrationTests`, task 2.9). The spec follows KopiQueue: rescue it with the client's defaults, and don't discard it for being unknown. Confirm, or choose River's documented behaviour.
- **The default threshold.** River's docs: "one hour, or JobTimeout plus one hour in case JobTimeout has been configured to be larger than one hour". KopiQueue's §7: `JobTimeout` + 1 h. With the default 1 min `JobTimeout`, that's 1 h 1 min instead of 1 h. Either keep KopiQueue's simpler rule, or match River's.

**Implemented** (task 3.4, #36), from this spec only:
- `Execution/Rescuer` (`rescuer`, every minute, batches of 1,000) runs on the leader beside the scheduler and the queue cleaner.
- **Driver operations:**
  - `JobListStuckAsync(JobListStuckParams { StuckAfter, Max })` returns the candidates and the database's now, so every later age and retry time is judged by the database's clock.
    - **Pages:** `AfterAttemptedAt` and `AfterId` give the last job of the page before, and the list goes on after it, in the order `attempted_at`, `id`.
    - **Why:** each run of the rescuer reads every candidate this way, a page of 1,000 at a time, and rescues the stuck jobs of each page before it reads the next. Candidates are listed by age alone, and a job with a longer timeout, or none, stays a candidate for as long as it runs. A run that read only the oldest 1,000 saw the same jobs every minute once 1,000 such jobs were running, and never rescued the stuck jobs behind them.
    - **The result** counts the jobs of every page, so it can be more than 1,000. Each statement still handles at most 1,000 (FR-MNT-07).
    - **No progress:** each page must end after the one before, in that order. If one doesn't, the driver ignored the cursor and would return the same page for ever, so the run stops with an error in the log (2606), and the next run starts over. Our drivers never do this; the check is for a driver outside this repository.
    - **Stopping:** the run checks its cancellation token before each candidate, not only at each statement, because a candidate may build a worker and a DI scope.
    - **Disposal:** a candidate's worker or DI scope that throws when disposed is logged (2605), and the run goes on. A logger that throws while logging it doesn't stop the run either, as in the executor. Before, the error failed the run at that job every time.
  - `JobRescueManyAsync(JobRescueParams[] { Id, AttemptedAt, State, ScheduledAt, Error })` returns the changed rows. The driver sets a discarded job's `finalized_at` to the database's now, so it is not a parameter.
  - PostgreSQL: `job_list_stuck.sql` and `job_rescue_many.sql`. The rescue also skips rows another transaction holds (for example a completion in flight), and the next batch tries them again.
- **Retry rules:** shared with the executor (`RetrySchedule`), so a stuck attempt and a failed one are retried alike.
- **Error message:** "The job was still running {threshold} after this attempt started, so the rescuer took it for stuck (its client may have stopped or crashed) and rescued it."
- **Open questions:** both defaults are followed.
  - Unknown kinds are rescued with the client's defaults, not discarded.
  - The default threshold is `JobTimeout` + 1 h. With an infinite `JobTimeout` it is 1 h, since there is nothing to add to.
- **Option:** `KopiClientOptions`/`KopiQueueOptions.RescueStuckJobsAfter` (`null` for that default) must be greater than `JobTimeout`. With an infinite `JobTimeout`, any positive value is accepted.
- **Known limit:** candidates are listed oldest first, at most 1,000. Running jobs older than the threshold whose own timeout is longer (or infinite) stay candidates, so more than 1,000 of them would hide newer stuck jobs from the batch.

#### Job cleaner: behaviour spec (plan task 3.5, FR-MNT-04)

This spec is for the contributor who writes the job cleaner (the rest of #37; the queue cleaner is done, #121).
- **Clean-room:** its author has read River's job queries (disclosed on #111–#113), so it states behaviour only. It contains no SQL, and nothing taken from River's source.
- **Sources:** KopiQueue's requirements and design, and River's public docs: [maintenance services, cleaner](https://riverqueue.com/docs/maintenance-services).
- **The implementer** must not read River's source (CONTRIBUTING.md) or run River (ADR-008). Where this spec is silent, decide from the sources above, or ask on #37.

**What it does**
1. **Where it runs:** on the leader only, as an `IMaintenanceService` named `job_cleaner` (task 3.2). Every 30 s (±10% jitter), and at once again after a full batch of 1,000. River's docs: the cleaner "deletes completed, cancelled, and permanently failed (discarded) jobs if their last attempt was beyond the retention period".
2. **Which jobs:** only finalized jobs, in states `completed`, `cancelled` and `discarded`. A job in any other state is never deleted, whatever its age.
   - A job is past retention when its `finalized_at` is older than its state's retention, judged by the **database's** clock.
   - Why `finalized_at`: it is set exactly when a job reaches one of these states (the schema's check constraint, §4.1), it is the only time a job has if it was cancelled or discarded without ever running, and the `(state, finalized_at)` index of the pinned schema serves this lookup. For a job that ran, it is the end of its last attempt, which is what River's docs describe.
3. **Retention per state:** `CompletedJobRetention`, `CancelledJobRetention` and `DiscardedJobRetention` (FR-MNT-04 defaults: 24 h, 24 h, 7 d). `null` keeps that state's jobs forever. River's docs describe the same three per-state periods, with "retain indefinitely" as an option. If all three are `null`, the service isn't registered (as the queue cleaner when `QueueRetention` is `null`).
4. **One statement per batch** (FR-MNT-07):
   - It deletes up to the batch size across the states that have a retention, oldest `finalized_at` first.
   - A row another transaction holds is skipped and deleted by a later batch. It never waits for a lock.
   - The statement re-checks the state and cutoff as it deletes, so a job that left its finalized state (for example, made available again by `JobRetryAsync`, FR-ERR-07) is not deleted.
5. **What else changes:**
   - **Unique slots:** deleting a job frees any unique slot it held. A `completed` job occupies its slot under the default unique states (§5.6), so after deletion a duplicate can be inserted again. Document this next to the unique options (M4, #42).
   - **Not touched:** the job's queue row is left alone, and no notification is sent.
6. **Result:** the service returns the number of jobs it deleted, so a full batch runs again at once.

**Configuration**
- The three options go on `KopiClientOptions` beside `QueueRetention`, and on `KopiQueueOptions`, mapped in `KopiQueueHostedService.ToClientOptions` (design §7).
- Validation: each is `null` or positive. No minimum, since finalized jobs aren't refreshed the way queue rows are.

**Driver operation** (experimental, `KQ0001`, KopiQueue's own name, for example `JobDeleteFinalizedAsync`)
- Its parameters: the cutoff per state (absent for a state that's kept) and `Max`. It returns the deleted ids, or their count.
- PostgreSQL SQL goes in `src/KopiQueue.Npgsql/Sql/`; SQL Server follows in task 5.6 (#52).
- Template: `QueueCleaner`, `queue_delete_expired.sql` and its conformance case (#121).

**Tests the task needs** (with 3.8, #40, "retention")
- **Conformance:**
  - each state is deleted only past its own cutoff;
  - a state with no cutoff is kept;
  - jobs in non-finalized states are never deleted, however old;
  - at most `Max` per call, oldest first;
  - a row another transaction holds is skipped and deleted later.
- **Npgsql:**
  - the leader deletes expired jobs as soon as it wins;
  - followers and insert-only clients don't;
  - all three retentions `null` keeps everything;
  - a unique job's slot is free again once its completed job is deleted.
- **Unit:** the service's interval and batch size; the options' defaults, validation and mapping.

**Open questions:** none for the owner. The docs and KopiQueue's design settle the behaviour; only the operation's name and return shape are the implementer's choice.

**Implemented** (task 3.5, #37), from this spec only:
- `Execution/JobCleaner` (`job_cleaner`, every 30 s, batches of 1,000) runs on the leader between the rescuer and the queue cleaner. It isn't registered when all three retentions are `null`.
- **Driver operation:** `JobDeleteFinalizedAsync(JobDeleteFinalizedParams { CompletedRetention, CancelledRetention, DiscardedRetention, Max })` returns the deleted ids in ascending order.
  - Each retention is an interval, and the cutoff is computed from the database's now, so the client's clock never matters. A `null` retention keeps that state's jobs.
  - PostgreSQL: `job_delete_finalized.sql`. A `FOR UPDATE SKIP LOCKED` selection, oldest `finalized_at` first, feeds a `DELETE` that checks each state and cutoff again.
- **Options:** `CompletedJobRetention`, `CancelledJobRetention` and `DiscardedJobRetention` on `KopiClientOptions` and `KopiQueueOptions`. Each is positive or `null`.
- **Unique slots:** the XML doc of `CompletedJobRetention` notes that a completed unique job holds its slot until it is deleted. The fuller note beside the unique options waits for M4 (#42).

**Periodic enqueuer: implemented** (task 4.3, #43; FR-PER-01..04; DQ-5 closed).

Sources: the requirements, and River's docs on [periodic jobs](https://riverqueue.com/docs/periodic-jobs) and [maintenance services](https://riverqueue.com/docs/maintenance-services). The docs say:
- the leader inserts periodic jobs and holds the schedule in memory;
- a new leader evaluates every schedule from the current time, so a tick can be skipped across a change of leader;
- `RunOnStart` inserts a job "anytime a new leader is elected";
- adding or removing a job wakes the enqueuer;
- inserted jobs carry `"periodic": true` in their metadata.

KopiQueue does the same, with these choices of its own:
- **Public API:**
  - `PeriodicSchedule.Every(interval)`, at least a second;
  - `PeriodicSchedule.Cron(expression, timeZone)`: Cronos, 5 or 6 fields or a macro, UTC by default, and River's `CRON_TZ=` prefix;
  - `PeriodicJob(schedule, createRequest)` with `RunOnStart` and `Id`, and `PeriodicJob.Create<TArgs>`. `CreateRequest` returns an `InsertRequest`, or `null` to skip the tick;
  - `KopiClientOptions.PeriodicJobs` and `KopiQueueBuilder.AddPeriodicJob`;
  - at runtime, `KopiClient.PeriodicJobs`, a `PeriodicJobBundle` with `Add`, `AddMany` (all or none), `Remove`, `RemoveById` and `Clear`. IDs are unique per client.
- **Interval ticks are anchored to the Unix epoch,** not to when a client started. Every client then computes the same ticks, so a new leader continues the series, and an interval that divides a day starts at midnight UTC. River's docs don't say how its intervals are anchored.
- **Each tick is unique for its tick:**
  - Unless the request's options set `Unique`, the job's key is the SHA-256 of its kind, queue, args and tick (`&periodic_tick=`). Its unique states are all eight, so a tick is never inserted twice, even once its job has finished.
  - River keys never contain `&periodic_tick=`, so the two can't collide.
  - A `RunOnStart` insert is not a tick, and is not unique unless its options say so.
- **Catch-up:** River's docs accept a skipped tick across a change of leader. FR-PER-04 says a change "SHOULD NOT skip more than one tick", so a new leader also inserts the latest tick if it is within the catch-up window, `LeaderTtl + ElectInterval`. If the previous leader inserted it, the tick key makes the insert a duplicate.
- **Falling behind:** an enqueuer that falls behind by more than a tick inserts the latest one and continues from now.
- **The loop:** the enqueuer is an `IMaintenanceService` that overrides the new `WaitAsync` default: it waits until the next tick or a change to the bundle, and at most an hour.
  - The host gives it a new cancellation token each time the client becomes leader, which is how it tells a new leadership.
  - Ticks advance only after their batch is inserted. A failed batch is tried again after 5 s with the same tick keys, and each job's `CreateRequest` runs again.
  - A `CreateRequest` that throws, or returns invalid options, skips its tick, and the error is logged (EventId 2700).
  - The client's insert middleware wraps each batch (§6.4, DQ-9). Tick keys are computed before it runs.
- **Tests:**
  - `PeriodicJobTests`: schedules, including time zones and daylight saving; the bundle; and the enqueuer's ticks, keys, catch-up, `RunOnStart`, failures and waits.
  - `NpgsqlPeriodicTests`: two clients insert each tick of a per-second cron schedule once, across a change of leader, with no gap over one tick; and a new leader's catch-up of a tick the previous leader inserted is a duplicate.

### 5.8 Cancellation of a running job across clients

1. `JobCancelAsync(id)` runs an `UPDATE` in one statement: if the job is not running, set it to `cancelled` and finalise it. If it is running, set `metadata.cancel_attempted_at = now()` only. Then `pg_notify('river_control', {action: cancel, job_id, queue})`.
2. Every producer for that queue receives the notification. The one running that job cancels the job's `CancellationTokenSource`.
3. The worker observes the cancellation. The completer sees `cancel_attempted_at` and finalises the job as `cancelled`.
4. Poll-only mode: producers also check `cancel_attempted_at` for their running jobs on each poll. This is a cheap query by id list.

#### External cancel: behaviour spec (plan task 3.7, FR-ERR-06, FR-DB-05, FR-ADM-05)

This spec is for the contributor who writes external cancel (#39).
- **Clean-room:** its author has read River's job queries, which include job cancellation (disclosed on #111–#113), so it states behaviour only. It contains no SQL, and nothing taken from River's source.
- **Sources:** KopiQueue's requirements and design (the flow above, §4.1 `metadata.cancel_attempted_at`, §4.3 payloads), and River's public docs: [cancelling jobs](https://riverqueue.com/docs/cancelling-jobs) and [PgBouncer](https://riverqueue.com/docs/pgbouncer).
- **The implementer** must not read River's source (CONTRIBUTING.md) or run River (ADR-008). Where this spec is silent, decide from the sources above, or ask on #39.

**The API**
- `IKopiClient.JobCancelAsync(long id, CancellationToken)`, plus a variant that takes the caller's `DbTransaction` (FR-ADM-05). It returns the job's row after the call.
- In the transactional variant, the change and its notification take effect when the caller commits. The notification is sent inside the transaction, so it is delivered only on commit, as with inserts (FR-INS-07).
- An unknown id throws `KopiNotFoundException`, as the queue API does for an unknown queue (§3.8).

**What happens, by the job's state at the time of the call** (one statement, then the notification)
1. **Not started** (`available`, `scheduled`, `retryable`, `pending`): the job becomes `cancelled` at once, with `finalized_at` set to the database's now, and is never attempted again. River's docs: the job is "immediately and atomically marked as `cancelled`". No error is appended (see open questions).
2. **Already finalized** (`completed`, `cancelled`, `discarded`): nothing changes, and the call returns the row unchanged without error. River's docs: "no changes are made".
3. **Running:**
   - The job's state stays `running`, and `metadata.cancel_attempted_at` is set to the database's now (§4.1 reserved key).
   - The control notification `{"action":"cancel","job_id":<id>,"queue":"<queue>"}` goes out on the schema-qualified `river_control` channel (§4.3).
   - The finished attempt's outcome then decides the final state, as described next.

**How a running job ends**
- **Telling the worker:**
  - Every working client is subscribed to `river_control` already (the queue maintainer, #122, currently ignores `cancel`).
  - The producer that runs the job cancels **that job's** token (each running job has its own token source, `Producer._running`). The worker sees its `CancellationToken` cancelled. River's docs (Go): the worker's context is cancelled.
- **Reading the outcome:** the executor must tell this cancellation apart from a hard stop and from a timeout.
  - A hard stop still **interrupts** the job (§5.2: `available`, attempt not used).
  - A timeout is still an error.
  - Cancellation for an external cancel feeds the rules below. The producer can record why it cancelled the token.
- **The final state follows River's documented rules**, applied when the outcome is recorded and judged by whether `cancel_attempted_at` is set on the row:
  - **The worker failed** (any exception, including `OperationCanceledException` from the cancelled token): `cancelled`, finalized, whatever attempts are left. Never `retryable`. River's docs: "returning an error after the signal cancels the job permanently".
  - **The worker succeeded:** `completed`. River's docs: returning nil "completes it".
  - **The attempt ended before the signal arrived:**
    - A completion, an in-worker `JobControl.Cancel`, or a discard because attempts ran out stands as it is.
    - A snooze or a retryable error becomes `cancelled`.
    - River's docs: such jobs are "updated as usual" in the first case, and "marked cancelled" in the second.
  - **Where to apply this:** in the completer's guarded update (§5.3): a recorded `retryable` or snooze outcome on a row that carries `cancel_attempted_at` is written as `cancelled` instead. That covers the race between the cancel and the outcome regardless of which client recorded it.
- **A worker that ignores its token:** it runs on. After `RescueStuckJobsAfter` the rescuer treats it like any stuck job (#36), and its late outcome is then ruled by the completer's guard.

**Without notifications** (PollOnly, a notifier that is down, PgBouncer transaction mode without a direct notifier connection, SQL Server) (FR-DB-05: within one poll interval plus the time of the polling reads before and after it; decided 2026-11-30 by the owner, see §3.8)
- On each `FetchPollInterval` while the notifier isn't connected, each producer reads `cancel_attempted_at` for its own running job ids (step 4 above; the SQL Server replacement table at the end of §4.3), and cancels the tokens of those that have it. The rules above then apply unchanged.
- Like the queue maintainer's poll (#122), it reads only while the notifier is not connected, and once after a reconnect to catch up.
- SQL Server's own statements follow in task 5.6 (#52). This task adds the PostgreSQL ones.

**Driver operations** (experimental, `KQ0001`, KopiQueue's own names)
- One to cancel by id: a single statement doing (1)–(3) above, returning the row, or nothing for an unknown id.
- One to read `cancel_attempted_at` for a list of job ids that are still `running`.
- PostgreSQL SQL goes in `src/KopiQueue.Npgsql/Sql/`; the notification is part of the cancel statement's transaction.

**Tests the task needs** (with 3.8, #40)
- **Conformance:** each starting state (not started, finalized, running, unknown id) gives the result above. A running job keeps `running` and gets `cancel_attempted_at`. The running-ids read returns only flagged running jobs.
- **Unit:**
  - the producer cancels only the targeted job's token and ignores other queues' and other clients' jobs;
  - the executor tells a cancel from a hard stop and a timeout;
  - the completer turns a retryable or snoozed outcome on a flagged row into `cancelled`, and leaves completed, cancelled and discarded outcomes alone.
- **Npgsql:**
  - A cancel reaches a running job on another client through the notification within about a second, and the job ends `cancelled`.
  - The same works in PollOnly mode, by polling.
  - The transactional variant has no effect until commit, and none after a rollback.
  - A worker that ignores the token and succeeds ends `completed`.
  - The multi-process setup of #127 (`tests/KopiQueue.TestNode`) can run the cross-client case with real processes.

**Open questions for the owner**
- **An error for an external cancel?** River's docs list the errors stored for an in-worker cancel, but say nothing for an external one. The spec appends nothing for a job cancelled before it started; a running job's error is the worker's exception. Alternatively, KopiQueue could append a short "cancelled by JobCancelAsync" entry in both cases, so `errors` shows why the job ended.
- **Already-finalized jobs:** the spec returns the row without error, following River's "no changes are made". If callers should be able to tell whether the cancel took effect, the result could carry a flag instead.

**Implemented** (task 3.7, #39), from this spec only:
- **API:** `IKopiClient.JobCancelAsync(id)` and `JobCancelAsync(id, transaction)` return the job's row after the call. An unknown id throws `KopiNotFoundException`.
  - The pooled call also cancels the job's token at once if this client runs it, as a pause applies here at once. It doesn't wait for its own notification or poll.
- **Driver operations** (experimental, `KQ0001`):
  - `JobCancelAsync(id)`, PostgreSQL `job_cancel.sql`: one statement does (1)–(3) and, for a running job, sends the control notification with the same statement, so it is delivered on commit. It returns `null` for an unknown id.
  - `JobListCancelAttemptedAsync(ids)`, PostgreSQL `job_list_cancel_attempted.sql`: which of the ids are still running with `cancel_attempted_at`.
- **Telling the worker:** the `QueueMaintainer` handles `cancel` beside `pause` and `resume`, and passes it to the producer of the named queue. `Producer.CancelJob(id)` cancels that job's own token, which is separate from the hard stop's.
  - Without a connected notifier, the maintainer's poll (every `FetchPollInterval`, and once after a reconnect) also asks `JobListCancelAttemptedAsync` about this client's running jobs, a statement per `MaxRowsPerStatement` ids.
  - Two cases can add to §3.8's limit. A job is checked only once this client has started it, not while its fetch is in progress. On SQL Server, the check skips a locked row (`READPAST`), so a cancel on a row that another transaction has locked waits for a later poll.
- **A callback that throws** (task 7.13, [#210](https://github.com/sujanto-gaws/KopiQueue/issues/210), decided 2026-12-02 by the owner): `Cancel()` runs a token's callbacks on the calling thread, and then throws their errors. The token is cancelled and every callback has run by then, so the cancel worked. `CancelJob` logs the error (2010) and carries on, whichever path called it:
  - **`JobCancelAsync`** returns the job's row as usual. Before, it threw the error, although the cancel was saved.
  - **The poll** passes on its other cancels in the same round. Before, the error ended the round and was logged as a failed read (2500).
  - **A notification** no longer passes the error to the notifier.
  - **A hard stop** is different: it cancels the token itself, and `StopAsync` throws the error at the end (§5.9).
- **Reading the outcome:** `JobExecutor.ExecuteAsync(job, hardStop, cancel)` checks the hard stop first, which still interrupts. Then, once `cancel` is signalled, any exception the worker throws (a timeout included) records `cancelled` with that exception as the error. A worker that returns completes the job.
  - `JobControl.Cancel` and `JobControl.Snooze` keep their own handling, and the completer's guard (already in `JobSetStateIfRunningMany` since task 2.6) turns a retry, a snooze or an interruption on a flagged row into `cancelled`.
- **A cancel during a fetch** (fixed 2026-11-30): a fetch marks jobs running in the database before this client has them, so a cancel can arrive in between. The producer used to ignore it.
  - While a fetch is in progress, `CancelJob` remembers the ids of jobs that aren't running here, under a lock shared with `Producer.Start`. If that fetch starts one of them, its token is cancelled before the worker runs. Ids left over are forgotten when the fetch ends or fails, so they can't reach a later fetch.
  - This covers notifications and the pooled call on the client that is fetching the job. Polling finds such a job's cancel on a later read, once the job has started.
  - **Not covered:** a cancel sent while the notifier is down, for a job whose fetch is still in progress when the one read after the reconnect is done. That read only checks jobs that have started.
- **Open questions:** both defaults are followed.
  - No error is appended for a job cancelled before it started. A running job's error is the worker's exception.
  - A finalised job is returned unchanged, without error and without a flag.

### 5.9 Graceful shutdown

```
StopAsync(ct):           // host shutdown, default HostOptions.ShutdownTimeout = 30 s
  1. producers: stop fetching; unsubscribe from notifications
  2. wait for running jobs                          ── soft stop
  3. if ct fires (or SoftStopTimeout): cancel every job token   ── hard stop
     wait up to HardStopGrace (default 5 s) for workers to unwind
  4. completer: flush everything that is pending
  5. elector: resign + notify
  6. notifier: UNLISTEN + close
Jobs still running after the hard stop stay in `running` and are later rescued (at-least-once).
```

**If a step fails** ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202)), the error is logged (1003) and the later steps still run, in the same order and with the same time limits (`Execution/StopSteps`). For example, step 3 fails if a worker's cancellation callback throws.

- **Afterwards,** `StopAsync` throws the original error, or an `AggregateException` if several steps failed. An error that comes up again when a component is closed counts once. Only logging the errors wouldn't tell the caller that outcomes may not have been stored.
- **Steps 2–3:** if waiting for the jobs fails, or the timer for `SoftStopTimeout` can't start, a hard stop follows. The jobs then finish or run out of time before the completer closes, because they may still need it.
- **Time limits:** if the timer for `HardStopGrace` can't start on the client's clock, that's a failed step too, and the limit uses the system's timers instead.
- **Step 6:** each component is closed even if another can't be, and then the event subscriptions end.
- **One grace period** ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202), decided 2026-12-03 by the owner): a queue is hard stopped at most once. Closing a queue in step 6 hard stops it only if step 3 didn't. Before, closing each queue hard stopped it again and waited up to `HardStopGrace` once more for jobs that had ignored step 3, one queue after another, and logged 2003 and 2004 again. A stop could take (1 + number of queues) × `HardStopGrace`. A second hard stop now waits for the first to end, and doesn't throw its errors again.
- **Logging:** a log that fails can't keep the other steps from running.
- **In a hosted app,** the host stops its other services too, and then throws the error.
- **If `StartAsync` fails,** it closes the components in the same way. It still throws the original error, and errors from closing are only logged.

## 6. Public API (sketch)

### 6.1 Defining jobs and workers

```csharp
[JobKind("send_email")]                      // stable kind string; see ADR-003
public sealed record SendEmailArgs(string To, string TemplateId, [property: UniqueKey] Guid OrderId) : IJobArgs;

public sealed class SendEmailWorker(IEmailSender sender, ILogger<SendEmailWorker> log)
    : Worker<SendEmailArgs>
{
    public override TimeSpan? Timeout(Job<SendEmailArgs> job) => TimeSpan.FromSeconds(30);

    public override async Task WorkAsync(Job<SendEmailArgs> job, CancellationToken ct)
    {
        if (job.Attempt > 3 && await sender.IsSuppressedAsync(job.Args.To, ct))
            throw JobControl.Cancel("recipient suppressed");

        await sender.SendAsync(job.Args.To, job.Args.TemplateId, ct);
    }
}
```

`Job<TArgs>` exposes `Id, Args, Kind, Queue, Attempt, MaxAttempts, Priority, Tags, Metadata, CreatedAt, ScheduledAt, AttemptedAt, Errors`.

**Workers and the registry (plan task 2.1, FR-DEF-02, FR-DEF-04, FR-DEF-06).**

- `IWorker<TArgs>` has `WorkAsync(Job<TArgs>, CancellationToken)` and two overridable defaults, `Timeout(job)` and `NextRetry(job)`, which return `null` to use the client's `JobTimeout` and retry policy. `Worker<TArgs>` is the abstract base class with those defaults as virtual methods. `WorkAsync` returns `Task` (DQ-1, closed).
- `Job<TArgs>` wraps the fetched `JobRow` (also exposed as `Row`) and the deserialised args. Its public constructor checks that the row's kind matches `TArgs`, so tests can build jobs for workers directly. `Metadata` is a `JsonObject` parsed on first use; changing it does not change the stored job.
- `WorkerRegistry` holds one worker per kind: `Add<TArgs, TWorker>()` (trim and AOT safe), `Add(IWorker<TArgs> instance)` (one thread-safe instance for every job, never disposed by KQ), and `Add<TWorker>()`, which finds `TArgs` by reflection and is marked `[RequiresUnreferencedCode]`/`[RequiresDynamicCode]`. A worker type is resolved from the job's DI scope if it is registered there, which leaves its disposal to the scope; otherwise it is built through `ActivatorUtilities` with its dependencies from the scope and disposed after the job.
- Registration fails fast with `KopiQueueConfigurationException`: an args type without a valid `[JobKind]`, a second worker for a kind (even the same worker again), two args types with one kind, an abstract worker type, and, for `Add<TWorker>()`, a type that implements `IWorker<>` for no args type or for several. A client that works jobs refuses to start without workers (FR-DEF-06; wired up with the client lifecycle, task 2.7).
- Internally a registration creates an `IWorkUnit` per job for the executor (task 2.4): it deserialises the args first, so bad JSON fails before any worker is constructed, then gets the worker, and exposes `Timeout()`, `NextRetry()`, `WorkAsync(ct)` and `DisposeAsync()` without the args type.
- **No worker-level `MaxAttempts`** (requirements 0.5, FR-DEF-04): `max_attempts` is written when the job is inserted, often by a process with no workers, such as a web front-end. A default on the worker would silently not apply there. Per-type defaults come from the args type instead (FR-DEF-05, task 4.5).

**Kinds and insert options (plan task 1.5, FR-DEF-01, FR-DEF-06, FR-INS-05, FR-INS-09).**

- `JobKindRegistry.GetKind<TArgs>()` reads `[JobKind]` (not inherited) and caches it. A missing attribute or a kind outside 1–127 characters throws `KopiQueueConfigurationException`, naming the type. A failure is not cached, so a fixed type works without a restart.
- A `JobKindRegistry` instance maps kinds back to args types for `WorkerRegistry`. Only the static `GetKind` methods are public. Registering a second type with an existing kind throws `KopiQueueConfigurationException`. Kinds are compared ordinally, so `Send_Email` and `send_email` are different kinds.
- `InsertOptions` has `Queue`, `Priority`, `ScheduledAt`, `MaxAttempts`, `Tags` and `Metadata` (a `JsonObject`). Unset options take `InsertDefaults`: queue `default`, priority 1, 25 attempts, scheduled now by the database's clock. `Unique` came with task 4.2 (§5.6).
- **Args-level defaults** (task 4.5, #45, FR-DEF-05):
  - An args type can implement `IJobArgsWithInsertOptions`, whose `GetInsertOptions()` returns its default `InsertOptions`, after River's documented `JobArgsWithInsertOpts`. It is a method, not a property, so it never ends up in the args JSON. It is read at each insert, so it can depend on the args' values, for example a queue per tenant.
  - Each option is resolved on its own: the insert's own, else the args type's, else `InsertDefaults`. `Tags`, `Metadata` and `Unique` are replaced whole, not merged.
  - It applies to every insert path: single, bulk, the fast `COPY` (which refuses args-level uniqueness as it refuses any), the EF Core extension, and periodic jobs. For periodic jobs, args-level uniqueness replaces the tick key, as an option set by the constructor does.
  - The merged options are validated together, so an invalid default fails each insert that doesn't override it, with the usual `ArgumentException`.
  - Tests: `ArgsInsertOptionsTests`, plus a UC-4 case in `NpgsqlUniqueTests` where the args type alone keeps one pending job per customer.
- A `ScheduledAt` later than the client's clock inserts the job as `scheduled`; otherwise it is `available`.
- Validation runs before any SQL. An invalid option throws `ArgumentException` naming the option:

| Input | Rule | Source |
|-------|------|--------|
| Kind | 1–127 characters, anything else free | The `kind` column's CHECK (spike 0.8) |
| Queue | 1–127 characters of `a-z`, `0-9`, `_` and `-`, starting and ending with a letter or digit | **KQ's own rule**: the length is the column's CHECK, the character set is deliberately strict so that it can be loosened later without breaking anyone |
| Priority | 1–4 | `priority_in_range` |
| MaxAttempts | 1–32,767 | `max_attempts_is_positive` and `smallint` |
| Each tag | 3–255 characters matching `\A[\w][\w\-]+[\w]\z`, with Go's ASCII `\w` | River's client-side rule (spike 0.8 D7) |

### 6.2 Registration

```csharp
builder.Services.AddNpgsqlDataSource(builder.Configuration.GetConnectionString("Db")!);

builder.Services.AddKopiQueue(kq =>
{
    kq.UseNpgsql();                                  // resolves NpgsqlDataSource from DI
    // or: kq.UseNpgsql(dataSource) / kq.UseKeyedNpgsql("jobs") / kq.UseSqlServer(connectionString)
    kq.AddQueue("default", maxWorkers: 50);
    kq.AddQueue("email",   maxWorkers: 10);
    kq.AddWorker<SendEmailArgs, SendEmailWorker>();  // or AddWorker<SendEmailWorker>() outside trimmed/AOT apps
    kq.AddPeriodicJob(PeriodicJob.Create(PeriodicSchedule.Cron("0 2 * * *"), () => new RebuildIndexArgs()));
    kq.UseJsonContext(AppJsonContext.Default);       // AOT/trim-friendly args serialization
})
.BindConfiguration("KopiQueue");                     // appsettings: queues, timeouts, retention
```

**Hosting (plan task 2.8, FR-HST-01, -02, -04).** `AddKopiQueue` registers one `KopiClient` as itself and as `IKopiClient`, and an `IHostedService` that calls `StartAsync` when the host starts and `StopAsync` with the host's shutdown token, so `HostOptions.ShutdownTimeout` ends the soft stop. The settings that suit configuration are `KopiQueueOptions` (§7; `Queues:<name>:MaxWorkers`, times as `hh:mm:ss`, modes by name), bound with `BindConfiguration(section)` through the configuration binding source generator, so binding works in trimmed and Native AOT apps. Values bound from configuration override those set in code. The rest is code only, on the builder: the driver, workers, serialiser and retry policy. `IValidateOptions<KopiQueueOptions>` with `ValidateOnStart` runs the client's own checks (`KopiClient.StartAsync`) plus "a driver is configured" when the host starts, and fails startup with every problem listed. Without queues and workers the hosted client is insert-only and starts nothing. Several clients in one process (FR-HST-05, P2) are refused for now: a second `AddKopiQueue` throws. The health checks are in §10; migrate-on-startup (FR-MIG-07) is in §8. `samples/WorkerService` runs the whole thing on PostgreSQL, in both `Auto` and `PollOnly` modes, or on SQL Server with `Sample:Database=SqlServer`.

**SQL Server registration (plan task 5.8, FR-DB-03).** `UseSqlServer(connectionString, options)` in `KopiQueue.SqlServer`, or `UseSqlServer(sp => …, options)` to read the connection string from the application's services, such as `IConfiguration`, when the client is created. SqlClient has no data source to register in DI, as Npgsql has, so there is no parameterless form. The driver gives its connections `Application Name=KopiQueue`, and so a pool of their own, unless the string names an application. Swapping `UseNpgsql()` for `UseSqlServer(…)` is the only code change between the databases, as the sample shows.

### 6.3 Inserting

```csharp
public interface IKopiClient
{
    Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, InsertOptions? opts = null, CancellationToken ct = default) where TArgs : IJobArgs;
    Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, DbTransaction tx, InsertOptions? opts = null, CancellationToken ct = default) where TArgs : IJobArgs;
    Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, CancellationToken ct = default);
    Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, DbTransaction tx, CancellationToken ct = default);
    Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, CancellationToken ct = default); // COPY
    Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, DbTransaction tx, CancellationToken ct = default);

    // Admin (FR-ADM): every call that changes data also has an overload taking the caller's DbTransaction (FR-ADM-05).
    Task<JobRow?> JobGetAsync(long id, CancellationToken ct = default);
    Task<JobListResult> JobListAsync(JobListParams? p = null, CancellationToken ct = default);           // keyset pages
    Task<JobRow> JobCancelAsync(long id, CancellationToken ct = default);
    Task<JobRow> JobRetryAsync(long id, CancellationToken ct = default);
    Task<JobRow?> JobDeleteAsync(long id, CancellationToken ct = default);
    Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams p, CancellationToken ct = default);

    Task<QueueRow?> QueueGetAsync(string name, CancellationToken ct = default);
    Task<QueueListResult> QueueListAsync(QueueListParams? p = null, CancellationToken ct = default);     // keyset pages
    Task QueuePauseAsync(string name, QueuePauseOptions? opts = null, CancellationToken ct = default);   // "*" = all queues
    Task QueueResumeAsync(string name, QueuePauseOptions? opts = null, CancellationToken ct = default);
    Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, CancellationToken ct = default);

    KopiEventSubscription Subscribe(params KopiEventKind[] kinds);        // .Reader: ChannelReader<KopiEvent>; §10
}
```

**Keeping the API compatible (plan task 6.9, NFR-API-01).** Within a major version, the stable API only grows. Two kinds of addition would still break existing code, so:

- **A new `IKopiClient` method has a default implementation that throws `NotSupportedException`.** Other implementations, such as an application's test doubles, then still compile and load. `KopiClient` always overrides it.
- **An existing type never gains a `required` member,** because code that creates the type would stop compiling. New members are optional, and their defaults keep the old behaviour.

Neither rule covers the driver API, which is experimental until 2.0 (§8).

The frozen API is listed in each package's `PublicAPI.Shipped.txt`, where driver API entries are marked `[KQ0001]`. `CONTRIBUTING.md` explains how to change these files. The build finds removals, but a `*REMOVED*` line in `PublicAPI.Unshipped.txt` hides one, even for a stable entry, so reviewers must check those lines.

**`IKopiClient` never takes a transaction as an optional parameter.** Each call that can use the caller's transaction has an overload that requires one, and `null` throws `ArgumentNullException`. With an optional parameter, a transaction that was `null` by mistake would commit the jobs on their own.

```csharp
// Npgsql
await using var tx = await conn.BeginTransactionAsync(ct);
await orders.InsertAsync(order, tx, ct);
await kopi.InsertAsync(new SendEmailArgs(order.Email, "order-confirm", order.Id), tx,
    new InsertOptions { Queue = "email", Unique = new() { ByArgs = true, ByPeriod = TimeSpan.FromHours(1) } }, ct);
await tx.CommitAsync(ct);

// EF Core (KopiQueue.EntityFrameworkCore)
await using var tx = await db.Database.BeginTransactionAsync(ct);
db.Orders.Add(order);
await db.SaveChangesAsync(ct);
await kopi.InsertAsync(new SendEmailArgs(...), db, ct: ct);   // uses db's current connection/tx
await tx.CommitAsync(ct);
```

**Admin API: implemented** (task 4.4, #44; FR-ADM-01..05, FR-ERR-07). River's documentation describes only cancelling (§5.8) and Pro's dead-letter retry, so this API is KopiQueue's own design, from the requirements.

- **Calls:**
  - `JobGetAsync(id)` returns `null` for an unknown ID.
  - `JobListAsync(JobListParams)` filters by IDs, kinds, queues, states, priorities and `MetadataContains` (`@>`, served by River's GIN index). A `null` filter matches any job; an empty list matches none.
  - `JobDeleteAsync(id)` returns the deleted row, or `null` for an unknown ID. A running job throws `KopiQueueJobRunningException`, an `InvalidOperationException`.
  - `JobDeleteManyAsync(JobDeleteManyParams)` takes the same filters and a `Limit` (1,000 by default, at most 10,000). Without a filter it throws `ArgumentException`, unless `AllJobs` is `true`, so a forgotten filter can't delete jobs of every kind. An empty `MetadataContains` doesn't count as a filter, because it matches every job. An empty list does, and matches none. With `AllJobs`, any filters set still apply. It deletes in ID order in one statement. It never deletes a running job (`States` containing `Running` is an argument error), skips rows another transaction holds, and returns the deleted rows. Callers loop until it returns none.
  - `JobRetryAsync(id)`: a scheduled, retryable or finalised job becomes available now. An available, pending or running job is returned unchanged. An unknown ID throws `KopiNotFoundException`, as cancel does.
- **Transaction variants:** every call that changes data has an overload taking the caller's `DbTransaction`: retry, delete, delete many, and queue pause, resume and update. Like cancel, these overloads skip the client's local shortcut (waking its own producer, or applying a pause at once). Clients learn of the change through the notification, or the poll, once the transaction commits.
- **Keyset pages:**
  - `OrderBy` is `Id` (the default, ascending), `CreatedAt`, `ScheduledAt`, `AttemptedAt` or `FinalizedAt`. The ID breaks ties, and a missing time sorts as `infinity`: last ascending, first descending.
  - `Limit` is 100 by default, at most 10,000. The client asks the driver for one row more, so `NextCursor` is `null` exactly when nothing followed the page.
  - The cursor is opaque: `"1."` and, in base64url, the sort, the direction, the last row's value (UTC ticks) and its ID. A cursor for another sort or direction is refused. It holds no filters, so callers pass the same ones again.
  - By ID, no job is ever returned twice. By a time that changes, such as `ScheduledAt` after a retry, a job can move across pages.
- **Retry:**
  - It keeps the attempt count, maximum and errors. A job whose attempts were used up gets one more, because only a failed attempt compares `attempt` with `max_attempts`.
  - It removes `metadata.cancel_attempted_at`. Otherwise the cancel poll (§5.8) would cancel the next attempt.
  - It notifies the queue on `river_insert`, as an insert does. The pooled overload also wakes local producers.
  - A unique job whose key another job holds, in a state its uniqueness covers, can't become available: the unique index rejects it. Example: a discarded job retried after a newer job with the same args was inserted. The driver reports that as `InvalidOperationException`, and nothing changes.
- **Driver operations** (experimental, `KQ0001`): `JobListAsync(JobListQuery)`, `JobDeleteAsync(id) -> JobDeleteResult?`, `JobDeleteManyAsync(JobDeleteManyQuery)` and `JobRetryAsync(id)`. PostgreSQL renders `job_list.sql` once per sort and direction.
- **Tests:**
  - conformance cases for each new operation;
  - `JobAdminTests` for the client's checks, pages and cursors;
  - `NpgsqlAdminTests` for cursors through the client, a retried discarded job running again on a working client, a running job that can't be deleted until it stops, every transaction variant committed and rolled back, and the unique conflict.

**Insert-only mode (plan task 1.8, FR-INS-08).** A `KopiClient` with no queues or workers inserts with no start step, which suits web front-ends. It holds no connection and runs no background work: every insert borrows a pooled connection and returns it, and no LISTEN connection is opened. One client can be shared by concurrent callers, and creating one per request is cheap. `InsertOnlyClientTests` checks these points in `pg_stat_activity`:

- with pooling off, no session remains after inserts;
- with a pool of 5, 200 parallel inserts on one client stay within 5 idle sessions, none of them listening.

Once M2 adds queues and workers, a client without them must keep this behaviour: starting it with the host (task 2.8) must not open the notifier, elector or maintenance services.

**Bulk insert (plan task 1.7, FR-INS-04).** `InsertManyAsync` and `InsertManyFastAsync` take `InsertRequest(args, options?)` items. Each item's kind comes from its args' runtime type, so one batch can mix job types.

- Every request is validated and serialised before any SQL runs. An invalid one throws `ArgumentException` naming its index (`Job 3: Invalid insert option Tags: ...`), and nothing is inserted.
- A batch is all-or-nothing: in the caller's transaction, or in one the driver opens. Notifications follow the single-insert rules: one per queue with available jobs, delivered on commit.
- An empty batch returns at once without touching the database.
- **PostgreSQL:** `InsertManyAsync` is the `unnest` batch insert. `InsertManyFastAsync` is a binary `COPY` of the nine insertable columns, plus `SELECT now()` for jobs without `ScheduledAt` and the notify statement, in one transaction. The binary format writes an enum as its label's text and checks array element types, so the state goes as text and the tags as `varchar[]`.
- **Measured locally (PostgreSQL 18, 50,000 jobs, one client):** `COPY` about 32,000 jobs/s and the `unnest` insert about 20,000 jobs/s. Preparing the jobs on the client takes about 2 µs each. With River's secondary indexes dropped, `COPY` reaches 100,000–140,000 jobs/s. Index maintenance in the River-compatible schema, not the client, keeps a single COPY below NFR-PERF-02's 50,000 jobs/s. Task 7.1 re-measures on CI hardware and decides between accepting the gap and options that keep the schema, such as parallel COPY on several connections (which gives up all-or-nothing).

`KopiClient` (plan task 1.6) implements `InsertAsync`: `new KopiClient(driver, new KopiClientOptions { ArgsSerializer, TimeProvider })`, both optional. It reads the kind, serialises the args (§9), validates and resolves the options, and makes one `JobInsertManyAsync` call on the pooled or the transaction executor. The two `InsertAsync` overloads both have optional parameters (analyzer rule RS0026 is suppressed): they differ by a required `DbTransaction`, so a call can't be ambiguous.

`InsertAsync` with a transaction requires the transaction type of the configured driver at runtime: `NpgsqlTransaction` or `SqlTransaction`. Any other type throws `ArgumentException`. We accept `DbTransaction` in the signature so the core takes no dependency on either database client.

**EF Core (plan task 1.9, FR-INS-03).** `KopiQueue.EntityFrameworkCore` adds `InsertAsync`, `InsertManyAsync` and `InsertManyFastAsync` extension methods on `IKopiClient` that take a `DbContext`. They use `Database.CurrentTransaction.GetDbTransaction()` and pass it to the transaction overloads, so they depend only on EF Core Relational and work with any provider whose transaction type the configured driver accepts. A context with no current transaction throws `InvalidOperationException`. Inserting separately would quietly break the promise that jobs commit with the context's changes. Tested with the Npgsql EF provider, including a transaction shared through `UseTransaction`. The SQL Server EF provider is tested with the SQL Server driver in M3.

The commit interceptor described next needs the LocalWaker, so it arrives with the producers in M2 and the SQL Server driver in M3. With EF Core, the `KopiQueue.EntityFrameworkCore` package also registers a `DbTransactionInterceptor`. It sends the LocalWaker signal after `TransactionCommitted`, so EF inserts get low-latency pickup even on SQL Server. A raw `SqlTransaction` has no commit hook, so those jobs are picked up on the next poll.

As built in plan task 5.7:

- **Registration.** EF Core interceptors belong to a context's options, so a package cannot add one to contexts it doesn't build. The application adds it: `options.UseSqlServer(...).AddKopiQueueCommitInterceptor()`. The interceptor is one stateless instance and serves every context and client.
- **What it wakes.** Inserts, bulk inserts and retries in a caller's transaction record the queues that got available jobs against that transaction, for the client that made them; a client that works no queues records nothing. The interceptor's `TransactionCommitted` wakes them once, and `TransactionRolledBack` forgets them. The records are held weakly by the transaction, so a transaction no hook reports leaves nothing behind.
- **What it doesn't see.** Commits made outside EF Core, such as a `DbTransaction` passed to `UseTransaction` and then committed directly, and other processes: those jobs wait for the poll. A savepoint rolled back after an insert costs one fetch that finds nothing.
- **PostgreSQL.** The interceptor works there too and saves the notification's round trip, but isn't needed.
- **Sample.** `samples/MinimalApi.EfCore` saves an order and inserts its job in one EF Core transaction, with the interceptor, on either database by configuration (`Sample:Database`). Its confirmation job starts about 20 ms after the commit, plus the worker's own 50 ms, on both.


### 6.4 Extensibility points

| Seam | Interface | Default |
|------|-----------|---------|
| Driver | `IKopiDriver` (marked `[Experimental]` until 2.0) | `NpgsqlDriver` |
| Args serialisation | `IJobArgsSerializer` (`KopiClientOptions.ArgsSerializer`) | `SystemTextJsonArgsSerializer.Default`; or one made from a `JsonSerializerContext` |
| Retry | `IRetryPolicy` | `DefaultRetryPolicy` |
| Insert middleware | `IJobInsertMiddleware` (`InvokeAsync(InsertContext, next, ct)`) | None; tracing propagation when OTel is on (task 6.4) |
| Worker middleware | `IWorkerMiddleware` (`InvokeAsync(JobContext, next, ct)`) | None; logging scope, tracing and metrics come in task 6.4 |
| Errors | `IJobErrorHandler` (`HandleErrorAsync(JobErrorContext, ct)`, §5.2) | None: failures are logged |
| Clock | `TimeProvider` | `TimeProvider.System` |

**Middleware (plan task 6.1, FR-INS-10, FR-EXE-09).** Both pipelines have the shape River's documentation gives its middleware: the first registered is the outermost, a middleware may stop the chain by not calling `next`, insert middleware wraps a whole batch (a single insert is a batch of one), and worker middleware wraps one attempt. KopiQueue registers them on the client (`KopiClientOptions.InsertMiddleware` and `WorkerMiddleware`, or `AddInsertMiddleware` and `AddWorkerMiddleware` on the builder); there is no per-worker middleware yet. Worker middleware is described in §5.2.

Insert middleware runs for `InsertAsync`, `InsertManyAsync` and `InsertManyFastAsync`, pooled or in a caller's transaction, and so for the EF Core extensions, which call them. `InsertContext` holds:

- `Jobs`: one `InsertingJob` per job, in the caller's order. Each has the args and kind, read-only, and its options with `InsertDefaults` and the args' own defaults (`IJobArgsWithInsertOptions`) already applied: `Queue`, `Priority`, `ScheduledAt`, `MaxAttempts` and `Unique` can be set, and `Tags` and `Metadata` are the job's own copies to change. The caller's `InsertOptions` are never changed.
- `Transaction`: the caller's transaction, or `null`.
- `IsFast`: whether this is the fast path, which returns a count.
- `IsPeriodic`: whether the leader is inserting periodic jobs.
- `Results`: the stored rows, in order, once `next` returns; always `null` on the fast path.

The client validates the jobs, serialises their args and computes their unique keys inside the last `next`, from the options the middleware left, so a change is checked as caller options are and a changed queue is part of a key that includes the queue. An invalid change, or a middleware that throws, fails the insert before any SQL. A middleware that returns without calling `next` inserts nothing, and the insert throws `InvalidOperationException` (a typed `InsertResult<TArgs>` cannot be made up). In a caller's transaction, a failure after `next` leaves the inserted rows in the transaction, for the caller to roll back.

With no middleware registered, inserts take exactly the path they took before.

**Periodic jobs (DQ-9).** Insert middleware also runs for the jobs the leader inserts for periodic jobs. Everything due at once is one batch, with `IsPeriodic` set, no transaction, and `"periodic": true` already in each job's metadata (it is put back if a middleware removes it). There is no caller, so no ambient context.

- **Tick keys come from the jobs as they were before the middleware** (§5.7). Two leaders whose middleware differs, as during a deploy, still agree on a tick's key, so a changed queue can't insert a tick twice. If the middleware sets `Unique`, that replaces the tick's uniqueness, as it does when the constructor's options set it.
- **A failure before the insert** fails the whole batch: a middleware that throws, makes a job invalid or does not call `next`. The maintenance host logs the error, and the batch is tried again after 5 s, middleware included. No tick advances, but one bad change holds up every periodic job in the batch until it is fixed. Jobs that are invalid before the middleware runs still skip only their own tick.
- **A failure after the insert** is only logged (EventId 2701). The rows are committed, and trying again would insert `RunOnStart` jobs again, because they have no tick key.

## 7. Configuration (defaults)

| Option | Default | Notes |
|--------|---------|-------|
| `ClientId` | `{machine}-{pid}-{random}` | Recorded in `attempted_by` and in the leader lease; at most 127 characters |
| `Schema` | `null` (search_path) | FR-MIG-05 |
| `TablePrefix` | `river_` (PostgreSQL) / `kopi_` (SQL Server) | OQ-1 |
| `Queues[name].MaxWorkers` | required | 1..10,000 |
| `Queues[name].FetchPollInterval` | `null` (the client's) | Same limits as the client's. Only for fetching: polling for pauses and cancels uses the client's (§3.8) |
| `Queues[name].FetchCooldown` | `null` (the client's) | Same limits as the client's |
| `FetchPollInterval` | 1 s | Positive, at most 49 days: .NET timers can't wait longer than about 49.7 days. PostgreSQL: 5 s is recommended in poll-only mode. SQL Server: 1 s; 100 ms is safe (an empty poll costs about 3 logical reads, spike 0.10) |
| `FetchBatchMax` | 1,000 | Upper bound on rows per fetch. Hard limit of 2,000 on SQL Server, to stay below lock escalation (spike 0.9) |
| `FetchCooldown` | 100 ms | Not negative, at most 49 days |
| `JobTimeout` | 1 min | Positive, at most 49 days, or `Timeout.InfiniteTimeSpan`. A worker's own timeout isn't checked at startup (§5.2) |
| `MaxAttempts` | 25 | |
| `RescueStuckJobsAfter` | JobTimeout + 1 h (1 h when `JobTimeout` is infinite) | Rescuer (task 3.4, §5.7). Greater than `JobTimeout`; a worker's longer timeout wins; no timeout means no rescue by age. Also an upper bound on how long a job may run (at-least-once). At most the database's limit (`DriverCapabilities.MaxDuration`): 24,855 days on SQL Server, 2,191,500 on PostgreSQL. |
| `CompletedJobRetention` / `Cancelled` / `Discarded` | 24 h / 24 h / 7 d | Job cleaner (task 3.5, §5.7): how long a finalised job is kept after its `finalized_at`. Positive, no minimum. `null` = never delete that state's jobs; all three `null` = no job cleaner. At most the database's limit (`DriverCapabilities.MaxDuration`): 24,855 days on SQL Server, 2,191,500 on PostgreSQL. |
| `QueueRetention` | 24 h | Queue cleaner (task 3.5): how long a queue row is kept after no client has worked the queue. At least 5 min, since clients mark their queues worked every minute (§3.8). `null` = never delete. At most the database's limit (`DriverCapabilities.MaxDuration`): 24,855 days on SQL Server, 2,191,500 on PostgreSQL. |
| `ElectInterval` / `LeaderTtl` | 5 s / 15 s | At most 37 and 74 days; `LeaderTtl` at least 2 × `ElectInterval` (task 3.1, §5.5) |
| `SchedulerInterval` | 5 s | Positive, at most 45 days (49.5 with jitter). The leader's scheduler (task 3.3, §5.7), with ±10% jitter; the executor makes a retry or snooze due within it `available` at once |
| `NotificationMode` | `Auto` | `Auto` \| `ListenNotify` \| `PollOnly`. SQL Server is always `PollOnly` (plus LocalWaker) |
| `NotifierConnectionString` | `null` (derived from the data source) | PostgreSQL, on `NpgsqlDriverOptions` (task 2.2): a direct connection for LISTEN when the data source goes through PgBouncer in transaction mode or a proxy. KQ always forces `Pooling=false` on it |
| `NotifierKeepAlive` | 5 s | PostgreSQL, on `NpgsqlDriverOptions` (task 2.2), 1 s to 1 day, rounded up to whole seconds: Npgsql `Keepalive` on the notifier connection. A silently dead connection is detected after about 2× this value; without it, it is never detected (spike 0.7) |
| `SoftStopTimeout` | null (use host token) | Not negative, at most 49 days |
| `HardStopGrace` | 5 s | Not negative, at most 49 days. After a hard stop: how long to wait for workers to unwind, and again for the completer to write |
| `CompleterMode` | `Batch` | `Batch` \| `Async` \| `Inline` |
| `MigrateOnStartup` | `false` | Hosted clients only (task 6.7, FR-MIG-07, §8) |

All options are validated at startup with `IValidateOptions<KopiQueueOptions>`. Invalid configuration fails host startup.

**Retention and rescue limits** ([#204](https://github.com/sujanto-gaws/KopiQueue/issues/204), decided 2026-12-03 by the owner): `RescueStuckJobsAfter`, `QueueRetention` and the three job retentions are subtracted from the database's clock, so each database limits them. Each driver states its limit in `DriverCapabilities.MaxDuration`, in whole days:

| Database | Limit | Why |
|---|---|---|
| SQL Server | 24,855 days (about 68 years) | `DATEADD` takes whole seconds in an `int`: 2,147,483,647 s is about 24,855.13 days |
| PostgreSQL | 2,191,500 days (6,000 years of 365.25 days) | Timestamps start in 4713 BC, about 6,740 years back today and further as time passes. The rest is a margin for a clock set far back |

- **Checked when a client starts working jobs,** in `KopiClient.DurationErrors`, each as its own configuration error. Only that client cleans up and rescues, and only it has the driver: the startup check of a hosted app runs before the driver is created, so an app that only inserts isn't affected.
- **The two databases differ** for values between about 68 and 6,000 years, an exception to FR-DB-03 that the owner chose over a shared limit. Before, a longer value passed validation and the service's every batch failed (2403).
- **A driver without a limit** leaves it `null`. The in-memory test driver doesn't clean up or rescue, so it has none.

## 8. Driver abstraction

The driver API lives in `KopiQueue.Drivers` and is `[Experimental("KQ0001")]` until 2.0: operations are added as features land. Applications create a driver (`new NpgsqlDriver(dataSource, options)`) and hand it to KopiQueue; they don't call it. The shape below is what plan task 1.4 built; later tasks add operations in the same style.

```csharp
[Experimental("KQ0001")]
public interface IKopiDriver
{
    DriverCapabilities Capabilities { get; }
    IKopiExecutor GetExecutor();                         // a pooled connection per operation
    IKopiExecutor GetExecutor(DbTransaction tx);         // the caller's transaction (FR-INS-02); the caller owns it
    KopiMigrator CreateMigrator(ILoggerFactory? loggerFactory = null);
    IKopiListener? CreateListener();                     // null => poll-only (SQL Server, FR-DB-04); task 2.2, §3.3
}

public interface IKopiExecutor   // typed operations; no SQL leaks to the core
{
    Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken ct);
    Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken ct);   // COPY; no rows read back
    Task<JobRow?> JobGetByIdAsync(long id, CancellationToken ct);
    Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams p, CancellationToken ct);   // §5.1, SKIP LOCKED
    Task<JobRow?> JobStartAsync(JobStartParams p, CancellationToken ct);   // one job by ID, for the test harness (§11.1)
    Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken ct);   // §5.3
    // Later: JobFetchAsync, JobSetStateManyAsync, JobScheduleAsync, LeaderAttemptElectAsync,
    // NotifyAsync, ... about 35 operations in total, mirroring the needs of the components above
}

public sealed class DriverCapabilities { bool ListenNotify; bool BulkCopy; int? MaxRowsPerStatement; string? DatabaseSystem; }
public sealed record JobInsertResult(JobRow Job, bool UniqueSkippedAsDuplicate);
```

- `JobRow` (namespace `KopiQueue`) is the stored job: `JobState`, args and metadata as JSON text, tags, `AttemptedBy`, `Errors` as typed `AttemptError` entries, and UTC `DateTimeOffset` times. Nothing in it is PostgreSQL-specific.
- A single insert is a batch of one, so there is no separate `JobInsertAsync`.
- `JobInsertManyAsync` returns the rows in input order. PostgreSQL inserts them with one `INSERT ... SELECT FROM unnest(...)` statement, with every column as an array parameter.
- A completed caller transaction is not checked up front: Npgsql 11 keeps `NpgsqlTransaction.Connection` set after commit. The executor's next operation throws `InvalidOperationException` instead. SqlClient clears `SqlTransaction.Connection` once the transaction commits or rolls back, so the SQL Server executor throws the same exception before it sends anything.
- On SQL Server (plan task 5.2), `JobRow` and `QueueRow` are read from `datetime2(6)` as UTC `DateTimeOffset` values, and `DateTimeOffset` parameters are converted to UTC, whatever their offset. `tags` and `attempted_by` are read from their JSON arrays, and `errors` from its JSON array of River's error objects; `NULL` reads as an empty list. The state names and the error format live in the core (`StoredJob`), so both drivers write the same values.

**Interface review against the SQL Server spikes (plan task 1.4).** Each finding of spikes [0.9](spikes/0.9-sqlserver-fetch-and-locking.md) and [0.10](spikes/0.10-sqlserver-unique-bulk-poll.md) that reaches the interface, and how the interface absorbs it:

| Finding | Effect on the interface |
|---------|-------------------------|
| No statement may touch more than 2,000 rows (0.9 D4); batched inserts use ≤ 1,000 rows per statement (0.10 D3) | `DriverCapabilities.MaxRowsPerStatement`. Executors split larger batches themselves, in one transaction, so a bulk insert stays all-or-nothing even on a pooled connection (revised in task 1.7: the core cannot open a transaction around several executor calls). The core uses the value to cap its own batch sizes, such as `FetchBatchMax`. PostgreSQL reports `null`, SQL Server 1,000 |
| `SqlBulkCopy` dropped; the fast path uses batched inserts (0.10 D3, ADR-014) | `DriverCapabilities.BulkCopy`: `true` for PostgreSQL (`COPY`), `false` for SQL Server, whose fast path is the batched insert |
| No LISTEN/NOTIFY; poll-only across processes (FR-DB-04) | `DriverCapabilities.ListenNotify`, and `CreateListener` returning `null` (task 2.2) |
| A failed statement must not detect duplicates, because with `XACT_ABORT ON` it dooms the caller's transaction; unique inserts return the existing job (0.10 D1, D2) | Inserts return `JobInsertResult` with `UniqueSkippedAsDuplicate` instead of throwing on a duplicate |
| Unique inserts take a transaction-owned `sp_getapplock`; without a caller transaction the batch opens its own (0.10 D1) | Driver-internal: both `GetExecutor` overloads keep the same contract, so the core never manages transactions for the driver |
| READPAST statements start with `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` because SNAPSHOT leaks through the pool (0.9 D2), and the connection string gets `Application Name=KopiQueue` (0.9 D3) | Driver-internal: no isolation level or connection options in the interface. The caller's transaction can use any isolation level |
| JSON and arrays are `nvarchar(max)` on SQL Server (§4.3) | `JobRow` carries JSON as text and arrays as lists, with errors parsed into `AttemptError`, so neither `jsonb[]` nor `nvarchar` shows through |

The interface was kept, with these changes from the original sketch: `JobInsertResult` replaces bare `JobRow` results; `JobInsertAsync` was dropped (a batch of one); the `ReturningBulkInsert` and `NativeJson` capabilities became `BulkCopy` and `MaxRowsPerStatement`; `CreateMigrator` was added so a driver is the single entry point.

- SQL is kept as embedded `.sql` resources in the driver. Each is prepared once per connection (Npgsql auto-prepare) and checked by tests run against a real Postgres.
- The schema name and table prefix are substituted into the SQL at startup, after validation (NFR-SEC-01).
- `JobRow` is materialised with a hand-written `DbDataReader` mapping per driver: no reflection, so it is AOT-safe.
- The core never branches on the driver type. Differences are expressed through `DriverCapabilities`. For example, the producer turns off its notification subscription when `ListenNotify` is false.

**Migration engine (plan task 1.1).** The core owns loading, planning and running; each driver supplies a lock and step execution.

- Files: `Migrations/<line>/<NNN>_<name>.<up|down>.sql`, embedded with the logical name `kopi-migrations/<line>/...`. A line's versions run from 1 with no gaps, and every version needs both scripts. The loader rejects anything else at startup.
- Placeholders: write table names as `{{schema}}{{prefix}}job`. `{{schema}}` becomes the quoted schema plus a dot, or nothing when no schema is configured (the connection's `search_path` or default schema applies). An unknown placeholder is an error.
- Each script runs in its own transaction together with its version row. Up runs the SQL and then inserts the row; down deletes the row and then runs the SQL. A script whose leading comments contain `-- kopi:no-transaction` runs outside a transaction (for `CREATE INDEX CONCURRENTLY`). Such a script must hold a single statement, because PostgreSQL treats a multi-statement batch as an implicit transaction.
- A script whose leading comments contain `-- kopi:commit-after` must be committed before later versions run. The engine always commits between versions, so this only matters for SQL that another tool runs (below). Version 4 of the PostgreSQL line has it: it adds the enum value `pending`, which version 6's function uses. In one transaction, PostgreSQL 14–16 always refuse that (55P04). PostgreSQL 17 and later allow it only if the type was also created in that transaction, so an upgrade from version 3 fails there too.
- Planning: up applies the missing versions up to the target (default: the latest). Down reverts down to the target (`0` reverts the whole line). `KopiMigrator.MigrateAsync` requires a target for down, as `kopi migrate down` does; only the internal planner has a default, of one step. Recorded versions must form a gap-free 1..N. A database that is newer than the library is a no-op for up and an error for down.
- Lock: the runner polls `TryAcquireLock` every 200 ms until `LockTimeout` (default 30 s). PostgreSQL uses a session-level `pg_try_advisory_lock` whose key is the first 8 bytes of SHA-256(`kopi_migrate:<schema>.<prefix>`), so separate schemas migrate independently. SQL Server uses `sp_getapplock` (§8.1). River's CLI does not take this lock, so do not run both against the same schema at once.
- On PostgreSQL, the migration table is created by version 1 of the `main` line, in River's original shape, and replaced by the `(line, version)` shape in version 5 (§4.1.1). The driver handles both, so `main` must reach version 5 before any other line is applied. On SQL Server, version 1 creates it in the `(line, version)` shape (§4.4), so any line can follow it.
- A failed step is wrapped in `KopiQueueMigrationException` with the database error as the inner exception. Earlier steps stay applied.

**Migrator API (plan task 1.3, FR-MIG-02).** `KopiMigrator` (namespace `KopiQueue.Migrations`) manages one line. Drivers create it, for example `new NpgsqlDriver(dataSource, new NpgsqlDriverOptions { Schema = "queue" }).CreateMigrator(loggerFactory)`, which returns the `main` line.

```csharp
public sealed class KopiMigrator
{
    public string Line { get; }
    public int LatestVersion { get; }
    Task<MigrationResult> MigrateAsync(MigrationDirection direction, MigrateOptions? options = null, CancellationToken ct = default);
    Task<IReadOnlyList<MigrationVersion>> GetVersionsAsync(CancellationToken ct = default);   // known versions + applied unknown ones
    Task<MigrationValidationResult> ValidateAsync(CancellationToken ct = default);           // IsCurrent, IsDatabaseNewer, PendingVersions, Message
}
// MigrateOptions: TargetVersion, DryRun (returns the rendered SQL without executing), LockTimeout (default 30 s)
```

- Only `MigrateAsync` takes the migration lock. `GetVersionsAsync` and `ValidateAsync` only read, so health checks can call them while a migration runs.
- `ValidateAsync` reports a database newer than the library (`IsDatabaseNewer`) separately from a current one. Migrate-on-startup leaves such a database alone (below). The health checks (§10) don't look at versions.
- The migration driver contract (`IMigrationDriver`) stays internal: a driver exposes migrations through `IKopiDriver.CreateMigrator`. Third-party drivers can't provide migrations yet, because it returns a `KopiMigrator`, whose constructor is internal. Support for that comes later, while the driver API is still experimental (§8).

**Migrations as SQL, EF Core and startup (plan task 6.7, FR-MIG-03, -04, -07).** `MigrationDialect` (internal, one per driver package) renders the `main` line as SQL without connecting. `kopi migrate get` and the EF Core helper both use it.

- **Recorded versions.** The SQL adds each version's row after its up script, and removes it before its down script, as the engine does. A schema installed by another tool then looks the same to `KopiMigrator`. On PostgreSQL the row's shape depends on the version: no `line` column before version 5. The SQL doesn't take the migration lock, so don't run it at the same time as `KopiMigrator`.
- **EF Core.** `AddKopiQueueSchema(version, fromVersion, schema, tablePrefix)` and `RemoveKopiQueueSchema(version, toVersion, ...)` add one SQL operation per batch. The version is required, so a migration does the same whatever library version runs it. The package references only the core, so it picks the dialect by `ActiveProvider` and finds the class with constant `Type.GetType` names, which the trimmer understands.
- **Version 4 under EF Core** uses `suppressTransaction`: EF Core commits what came before, runs version 4 and its row as one command (which PostgreSQL makes atomic), and starts a new transaction. If a later step fails, versions 1–4 stay applied without EF Core's history row. The XML docs say how to recover.
- **`kopi migrate get`** starts SQL Server scripts with the SET options §8.1 needs, because sqlcmd turns QUOTED_IDENTIFIER off, and ends each batch with `GO`. It warns where a commit is needed. Scripts must be ASCII: redirected output on Windows isn't UTF-8.
- **`kopi` and secrets.** Errors never repeat arguments, or the parser's message for a bad connection string, since either could hold part of a password. `kopi migrate down` requires `--target`: on SQL Server, one step down from version 1 drops every table.
- **Migrate on startup** (`KopiQueueOptions.MigrateOnStartup`) runs in `IHostedLifecycleService.StartingAsync`, which the host calls on every service before starting any. Services registered before KopiQueue can then insert jobs as they start. Options are validated first. A failed migration fails host startup. A newer database is left alone with a warning (EventId 4003) and the host starts; failing would break rollbacks, and restarts of old instances during a rolling deployment.

### 8.1 SQL Server driver: algorithm variants

The Postgres SQL in §5 has these SQL Server equivalents. Fetch, complete, unique insert, bulk insert and polling were validated on SQL Server 2019 with RCSI both off and on, in spikes [0.9](spikes/0.9-sqlserver-fetch-and-locking.md) and [0.10](spikes/0.10-sqlserver-unique-bulk-poll.md). The statements below include the changes those spikes required.

**Rules for every SQL Server statement** (from spike 0.9):

1. **Every** statement starts with `SET TRANSACTION ISOLATION LEVEL READ COMMITTED;`. SNAPSHOT isolation **leaks through the SqlClient connection pool**, and under it `READPAST` fails with error 650 and concurrent writes to one row abort with update conflicts (error 3960). The SET is scoped to the `sp_executesql` batch, so it never changes a session shared with application code. (Spike 0.9 asked this of `READPAST` statements only; task 5.8 found leader election and queue creation aborting with error 3960 on SNAPSHOT sessions, so it now covers every statement, and a unit test checks each file.)
2. The driver adds `Application Name=KopiQueue` to its connection string by default. KQ then has its own pool, and its sessions can be identified in DMVs.
3. Locking statements pin their access path with `FORCESEEK` (or an `INDEX` hint). Without it the fetch plan flips to a clustered scan at larger limits, and the scan escalates to a table X lock.
4. No statement touches more than **1,000 rows** (the driver's `MaxRowsPerStatement`; spike 0.9 allowed 2,000). Each touched row takes one key lock per maintained index, and escalation fires once an index passes about 5,000 locks in a single statement.
5. Each such statement has a plan-shape test (seek, no escalation) in `KopiQueue.SqlServer.Tests`.
6. **No table variables or temporary tables** (#219). The driver sends parameterised batches, not stored procedures, and SQL Server caches temporary objects only for modules. So each one is created and dropped in tempdb on every run, and concurrent runs contend on tempdb's system pages. Statements keep rows between steps in JSON or string variables (`FOR JSON`, `STRING_AGG`, read back with `OPENJSON`), or do the steps in one statement. A unit test checks every file. The effect is measured in [the tempdb benchmark](benchmarks/sqlserver-tempdb.md).

As built in plan task 5.8:

- **Plan shape** (`SqlServerPlanShapeTests`). Every statement on the job table runs at 10 and at 1,000 rows on a table of about 6,000 jobs, with Query Store capturing every plan, `OPTION (RECOMPILE)` ones included (for delete-many, see below). No plan may scan the job table, and `sys.dm_db_index_operational_stats` must show no lock promotion. Two kinds of statement are allowed to scan: the admin list and delete-many's first step. They take arbitrary filters, are compiled per call, and read with `READPAST` or plain READ COMMITTED, so they lock nothing they don't delete. The queue cleaner reads the queue table in name order with `UPDLOCK`; that table holds one row per queue, far below escalation.
- **Delete-many's plans come from the statement itself** (#197). Query Store on SQL Server 2025 RTM (17.0.1000.7) records none of the statements of a batch that has an `OPTION (RECOMPILE)` statement reading a filter through `OPENJSON`: delete-many's and the admin list's. Such batches also put its Query Store in read-only state now and then (`readonly_reason` 262144), after which it records nothing until the state clears. So, on every version, after reading Query Store, the tests run the driver's delete-many statement, with the parameters the driver gives it, under `SET STATISTICS XML ON` in a transaction they roll back, and check the actual plans. Each test fails unless the delete's plan is among them. Query Store's failure message gives its state. The test output says whether Query Store recorded the delete; in CI, SQL Server 2025 is RTM-CU11 (17.0.5065.9).
- **The test found two scans.** The `DELETE` steps of the job cleaner and delete-many joined a table variable of found ids. SQL Server 2019 and later compile a table variable with its real row count, and at 1,000 ids they chose a locking scan and a hash join. Both now use `FORCESEEK`, and kept it when they moved to a derived table and a JSON variable (rule 6).
- **Small tables scan too, for the opposite reason.** On a table of a few jobs, a scan is cheaper than a seek, and the test above can't see it. On SQL Server 2019, batch complete and the rescue scanned without a hint. Batch complete then waited for another transaction's uncommitted insert. In 8,000 runs of a save beside a fetch, on a table with no other jobs, the fetch skipped the one available job 726 times, because the scan had its row locked (`READPAST`). It never did with the hint. Both statements and the scheduler's update, which already chose a seek, now use `FORCESEEK` on the primary key. `SqlServerPlanShapeTests` also runs the statements that lock jobs on a table of four jobs, and checks that the three updates don't wait for an uncommitted insert.
- **Isolation** (NFR-REL-06). The conformance suite runs three times on SQL Server: with READ_COMMITTED_SNAPSHOT off, with it on, and with SNAPSHOT everywhere application code can put it (SNAPSHOT caller transactions, and the driver's pooled sessions left in SNAPSHOT). `SqlServerSnapshotSessionTests` calls every executor operation on a pooled session left in SNAPSHOT before each call, and inside a caller's SNAPSHOT transaction. It also runs concurrent electors, queue creators, unique inserters and fetchers on SNAPSHOT sessions. The driver's own transactions set READ COMMITTED on the session they run on; that pool is KopiQueue's own (rule 2).


**Fetch** (`SKIP LOCKED` → `UPDLOCK, READPAST, ROWLOCK, FORCESEEK` on an updatable CTE):

```sql
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
WITH locked AS (
  SELECT TOP (@limit) *
  FROM kopi_job WITH (UPDLOCK, READPAST, ROWLOCK, FORCESEEK(kopi_job_fetch_idx(queue)))
  WHERE state = 'available' AND queue = @queue AND scheduled_at <= SYSUTCDATETIME()
  ORDER BY priority, scheduled_at, id
)
UPDATE locked
SET state        = 'running',
    attempt      = attempt + 1,
    attempted_at = SYSUTCDATETIME(),
    attempted_by = JSON_MODIFY(ISNULL(attempted_by, N'[]'), 'append $', @client_id)
OUTPUT inserted.*;
```

- Verified (0.9): locked rows and rows from uncommitted inserts are skipped without waiting; 20,000 jobs × 16–64 concurrent fetchers ran each job exactly once, with no deadlocks, under RCSI off and on.
- `attempted_by` keeps the newest `MaxAttemptedBy` entries (100 by default), as on PostgreSQL. A first attempt writes a one-element array directly. A later attempt rebuilds the array from `OPENJSON` with `STRING_AGG`, because SQL Server 2019 has no array slicing (plan task 5.3).
- The statement is `src/KopiQueue.SqlServer/Sql/job_get_available.sql`. `OUTPUT` returns the rows in no particular order, so the driver sorts them into fetch order.
- Cost, measured through the driver in plan task 5.9 ([report](benchmarks/sqlserver-m5.md)): an empty poll is 4 logical reads and about 0.1 ms of CPU. Fetching 25 jobs from a busy queue is about 545 logical reads, 22 a job. Spike 0.10 measured about 950 on a table of its own, and the driver's statement started at 750: filtering the unique index to jobs with a key saved 6 reads a job. What is left is the wide update's own work: the clustered row, the fetch and running indexes, and the update's worktables. Neither a cheaper `attempted_by` nor a lock-then-update pair of statements reduced it.

**Unique insert** (no `ON CONFLICT`). A failed statement must not be used to detect duplicates, because with `XACT_ABORT ON` the error would doom the caller's transaction. Revised after spike 0.10 (ADR-011): an application lock on the exact key replaces `HOLDLOCK` key-range locks.

```sql
-- If the caller has no transaction, the driver wraps this batch in its own.
DECLARE @r int;
EXEC @r = sp_getapplock @Resource = @lock_resource,      -- 'kopi_unique:<schema>.<prefix>:<key hex>'
                        @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = @timeout_ms;
IF @r < 0 THROW 50001, 'kopi: timed out acquiring unique-key lock', 1;
INSERT INTO kopi_job (...)
OUTPUT inserted.*, CAST(0 AS bit) AS unique_skipped_as_duplicate
SELECT @kind, ...
WHERE NOT EXISTS (SELECT 1 FROM kopi_job WITH (READCOMMITTEDLOCK)
                  WHERE unique_key = @unique_key AND unique_slot = 0);
IF @@ROWCOUNT = 0
  SELECT *, CAST(1 AS bit) AS unique_skipped_as_duplicate
  FROM kopi_job WITH (READCOMMITTEDLOCK)                  -- needed for SNAPSHOT callers
  WHERE unique_key = @unique_key AND unique_slot = 0;
```

- The applock serialises only inserts of the **same** key, until the caller commits. That matches PostgreSQL, where `ON CONFLICT` waits for the conflicting transaction.
- `READCOMMITTEDLOCK` reads the latest committed row even for SNAPSHOT callers. Without it on the fallback `SELECT`, a SNAPSHOT caller got neither an insert nor the existing row (spike 0.10).
- The `unique_slot` unique index remains the final guarantee.

As built in plan task 5.4 (`job_unique_lock.sql`, `job_insert_unique.sql`). The sketch above shows one job; the driver handles a whole batch in one round trip per statement:

- **Locks first, in key order.** The batch takes the lock of every distinct key, sorted, before it reads or inserts anything. Concurrent batches that share keys then queue behind each other instead of deadlocking, as task 4.6 required on PostgreSQL. A batch over 1,000 rows takes all its keys in one sorted pass first, and its chunks take them again re-entrantly.
- **Lock name and wait:** the resource is `kopi_unique:<schema>.<prefix>:<key as 64 hex digits>`, so other schemas and prefixes never share a lock. The lock has no timeout of its own (`@LockTimeout = -1`); the command timeout bounds the wait, as `statement_timeout` does on PostgreSQL. A negative result, such as a deadlock victim, raises error 50001.
- **Holders, then one insert.** The holders of the batch's keys (`unique_slot = 0`) are read with `READCOMMITTEDLOCK, FORCESEEK` on the unique index. Every other job, unique or not, goes in one `INSERT ... ORDER BY ordinal`, so inserted jobs keep their input order. The holders come back flagged as skipped, unchanged.
- **Repeated keys:** a key the batch repeats is sent once, and results are matched to the input by key, as on PostgreSQL.
- **Transactions:** a pooled insert with unique jobs runs in a READ COMMITTED transaction of the driver's own, because the locks belong to a transaction.
- **The fast insert rejects unique jobs,** as on PostgreSQL.

**Batch complete:** `UPDATE ... FROM kopi_job j WITH (FORCESEEK(kopi_job_pk(id))) JOIN OPENJSON(@batch) WITH (...) u ON j.id = u.id WHERE j.state = 'running'`, with `OUTPUT inserted.*`. `errors` is appended with `JSON_MODIFY(..., 'append $', JSON_QUERY(u.error))`. OPENJSON is the default over table-valued parameters because it needs no user-defined table type (DQ-6). As built in plan task 5.3 (`job_set_state_if_running_many.sql`):

- **Semantics:** the same as the PostgreSQL statement. Only a running job changes, and metadata is merged either way. A job whose metadata has a `cancel_attempted_at` key, and whose outcome would run it again, is cancelled instead. Every given job that exists is returned: the changed ones from `OUTPUT`, the rest from a second `SELECT`. That `SELECT` runs only when fewer rows changed than the batch holds, which is rare; otherwise it would read every job again (plan task 5.9).
- **Metadata merge:** SQL Server has no `jsonb ||`, so the statement rebuilds the object. It takes the update's keys, then the old keys the update doesn't replace, each value re-encoded from `OPENJSON`'s type. This is a generic top-level merge, as on PostgreSQL. `OPENJSON` keys have a binary collation, so `Case` and `case` are different keys.
- **Key test:** SQL Server 2019 has no `JSON_PATH_EXISTS`, so `cancel_attempted_at` is found with `EXISTS (SELECT 1 FROM OPENJSON(metadata) WHERE [key] = ...)`, which matches `jsonb ?`.
- **Batch encoding:** each outcome is a JSON object whose absent fields leave their column as it is. Errors and metadata updates travel as JSON strings, and times as UTC ISO 8601 without an offset, which `OPENJSON ... WITH (datetime2)` reads exactly.

**Leader election:**

```sql
UPDATE kopi_leader
SET leader_id = @id, elected_at = CASE WHEN leader_id = @id THEN elected_at ELSE SYSUTCDATETIME() END,
    expires_at = DATEADD(millisecond, @ttl_ms, SYSUTCDATETIME())
WHERE name = 'default' AND (expires_at < SYSUTCDATETIME() OR leader_id = @id);
IF @@ROWCOUNT = 0
  INSERT INTO kopi_leader (name, leader_id, elected_at, expires_at)
  SELECT 'default', @id, SYSUTCDATETIME(), DATEADD(millisecond, @ttl_ms, SYSUTCDATETIME())
  WHERE NOT EXISTS (SELECT 1 FROM kopi_leader WITH (UPDLOCK, HOLDLOCK) WHERE name = 'default');
SELECT CAST(IIF(leader_id = @id, 1, 0) AS bit) FROM kopi_leader WHERE name = 'default';
```

As built in plan task 5.6 (`leader_attempt_elect.sql`): the sketch above, except that the result is whether the `UPDATE` or the `INSERT` changed a row, not a third read. The lease length travels as whole seconds plus microseconds, because `DATEADD` takes an `int` and milliseconds would cap it at about 24 days.

**Bulk insert:** batched `INSERT ... SELECT ... FROM OPENJSON(@jobs) WITH (...) ORDER BY ordinal`, ≤ 1,000 rows per statement, inside the caller's transaction when one is given, or in one of the driver's own when the batch spans several statements.

As built in plan tasks 5.3 and 5.5:

- **Two statements.** `InsertManyAsync` uses `job_insert_many.sql`, which returns the stored rows with `OUTPUT`. `InsertManyFastAsync` uses `job_insert_fast.sql`: the same insert without `OUTPUT`, returning only `@@ROWCOUNT`.
- **Locks.** A large insert in a caller's open transaction holds row (KEY) locks only, never page, extent or object X locks. Fetchers skip its uncommitted rows with `READPAST` and are not blocked on any queue (`SqlServerBulkInsertTests`).
- **Throughput** (task 5.5, local SQL Server 2019 on a laptop, 50,000 jobs in 1,000-row statements in one transaction, best of several warm rounds; CI hardware is measured in M7):

  | Statement | Jobs/s |
  |---|---|
  | `InsertManyFastAsync` (no `OUTPUT`) | about 30,000–31,800 |
  | `InsertManyAsync` (`OUTPUT` of the 16 job columns) | about 26,500 |
  | Spike 0.10's statement (3 columns, ids returned), same schema | about 36,900 |

  The fast path meets NFR-PERF-07's ≥ 30,000 jobs/s on this machine. Spike 0.10's 41,825 rows/s was measured on a table without the `ISJSON` checks, the kind index and the unique index. Dropping the checks brings its statement back to 42,500 here, and dropping the two indexes as well reaches 60,600. The schema's checks and indexes, not the statement, set the rate. Typed `OPENJSON` columns for `kind` and `queue` and dropping the `ORDER BY` made no measurable difference. *Superseded in task 7.1, part 4:* on CI, the sort for the `ORDER BY` took about a third of the statement's CPU, because it carried `args`, `metadata` and `tags` as `nvarchar(max)` (below).
- **Bounded text** (task 7.1, part 4, [#237](https://github.com/sujanto-gaws/KopiQueue/pull/237)): each insert statement (`job_insert_many.sql`, `job_insert_fast.sql`, `job_insert_unique.sql`) has a variant that reads `kind` and `queue` as `nvarchar(128)` and `args`, `metadata` and `tags` as `nvarchar(4000)` in its `OPENJSON ... WITH`. Its sort then carries no large object, which SQL Server would write to a work table, about 12 logical reads a job. The driver renders the variant from the same file (`SqlServerStatements.Bounded`) and chooses it for each chunk of up to 1,000 jobs when every value of the chunk fits, measured as the statement receives it: the tags as their JSON text. Any other chunk uses `nvarchar(max)`, so nothing is ever cut short. On CI the variant takes 25–34% less server CPU, and the fast path runs at 23,000–38,000 jobs/s ([report](benchmarks/sqlserver-m7.md#after-part-4-bounded-text)).
- **A measured option, not taken:** returning only `id`, `created_at` and `scheduled_at` and rebuilding the rows from the input would bring `InsertManyAsync` to about 29,600 jobs/s. The driver keeps returning the stored rows, as `RETURNING` does on PostgreSQL.

- As built in plan task 5.3 (`job_insert_many.sql`): `args`, `metadata` and `tags` travel as JSON strings, so they are stored exactly as given. Ids follow `ORDER BY ordinal`, which SQL Server guarantees for `INSERT ... SELECT`, so they ascend with the input. `created_at` and a missing `scheduled_at` share one `SYSUTCDATETIME()` reading.
- A batch larger than 1,000 rows runs as several statements. On a pooled connection they run in a READ COMMITTED transaction of the driver's own, so the batch stays all-or-nothing. In a caller's transaction they simply run in it.
- Raw inserts that leave both times to their column defaults can get slightly different values, because each default reads the clock on its own. PostgreSQL's `now()` is the transaction's time. Spike 0.10 measured about 42,000 rows/s with row locks only. **SqlBulkCopy is not used** (ADR-014): it takes page and extent X locks, and READPAST does not skip page locks, so producers on *every* queue stalled until the caller committed. Unique jobs take the applock path described above, one round trip per statement.

**Maintenance:** `DELETE TOP (@n) FROM kopi_job WITH (READPAST, FORCESEEK(...)) WHERE ...` (cleaner), and `UPDATE TOP (@n) ... WITH (READPAST, FORCESEEK(...))` with `OUTPUT inserted.queue` (scheduler), following the rules above.

As built in plan task 5.6. Each statement has the semantics of its PostgreSQL counterpart, without the notifications: SQL Server clients poll.

- **The clock.** Each statement reads `SYSUTCDATETIME()` once into a `datetime2(6)` variable and compares and stores that, so a comparison never sees a stored time later than the clock it came from (the rounding found in task 5.5). Durations travel as whole seconds plus microseconds.
- **Batches over 1,000 rows.** The core caps the scheduler's batch at `MaxRowsPerStatement`, as it already did for fetch and completion. The executor still accepts any `Max`: it runs statements of at most 1,000 rows in one transaction.
  - The scheduler continues each statement after the last due position (`scheduled_at`, `id`), so a job it leaves alone is not read again.
  - The cleaners and delete-many repeat until a statement handles fewer rows than it was asked to.
- **Scheduler** (`job_schedule.sql`). It locks the due rows (`UPDLOCK, READPAST, ROWLOCK, FORCESEEK` on the schedule index) and keeps them in a JSON variable (rule 6), then updates them, so it always runs in a transaction. A job that would claim its unique key on promotion first takes that key's applock, in key order like an insert, so an insert of the same key cannot slip in between the holder check and the update.
- **Find first, then delete** (`job_delete_finalized.sql`, `job_delete_many.sql`). A locking read of a sorted range locks every row the sort reads, not just the first N, so these find their rows without locks (`READPAST`) and delete them with the conditions checked again. The job cleaner takes the oldest rows of each state in each shard of the `(state, shard, finalized_at)` index (version 2), then the oldest of those, so it reads at most 8 times as many rows as it could delete, and only when more are due than it deletes in one statement. It finds and deletes them in one statement, with the found ids in a derived table (rule 6). Delete-many finds its jobs with a filter compiled per call (`OPTION (RECOMPILE)`), keeps their ids in a JSON variable (rule 6), and then deletes them.
- **Rescuer** (`job_list_stuck.sql`, `job_rescue_many.sql`). Listing reads the IDs of each shard's oldest from the running index with `READPAST`, then the oldest of those from the table, checked again. A rescue changes a job only while it is still running with the `attempted_at` the rescuer saw, as on PostgreSQL.
- **Queues.** Refreshes of one queue table take turns (#229). `queue_create_or_set_updated_at_many.sql` runs in a transaction and first takes an exclusive, transaction-owned `sp_getapplock` on `kopi_queues:<schema>.<prefix>`. It then updates existing rows and inserts missing names. It is the only statement that inserts queues, so the lock alone keeps two refreshes from inserting the same name. The insert's check used to take `UPDLOCK, HOLDLOCK` range locks for that, on the next existing key after each missing name, and concurrent refreshes deadlocked on them, whatever order the names were in. A refresh holds locks only on its own queues' rows (#226), because the queue cleaner skips locked rows and tries again a minute later. So the insert's check takes no lock that lasts, and is forced to seek: on a small table SQL Server scanned the whole index instead. Clients refresh when they start and then once a minute, so they rarely wait. Pause, resume, metadata updates and the queue cleaner don't take the lock: each locks one row or skips locked rows, so it can't complete a cycle with a refresh. Pause, resume and metadata updates change the row only; clients see them at their next poll of their queues (FR-QUE-04).
- **Admin lists and deletes** filter with JSON arrays read by `OPENJSON`, and use `OPTION (RECOMPILE)` so each plan drops the filters it doesn't use. Under locking READ COMMITTED a list waits for rows a writer holds, as any read on SQL Server does; with RCSI it doesn't.
- **`MetadataContains`.** SQL Server has no `jsonb @>`, but the filter is known before the query runs. `SqlServerJsonContainment` compiles it into nested `EXISTS (SELECT 1 FROM OPENJSON(...))` predicates, one per key and array element, with every key and value a parameter.
  - Keys and strings compare as binary, so they're exact, case-sensitive and blind to SQL Server's trailing-space padding.
  - Numbers compare by value: as `float`, and as `decimal(38, 10)` where both sides fit.
  - Arrays match as sets.
  - A shared conformance case checks 19 edge cases on both drivers.
  - A filter may use at most 2,000 parameters.
- **Cancel polling** (`job_list_cancel_attempted.sql`, plan task 5.7). The queue maintainer's poll asks which of its running jobs carry `metadata.cancel_attempted_at` (design §5.8). It reads with `READPAST`, so a job whose worker is completing it right now is passed over rather than waited for, and it tests the key's presence as PostgreSQL's `?` does, so a key with a `null` value counts.


**Migrations lock** (plan task 5.1): `sp_getapplock @Resource = 'kopi_migrate:<schema>.<prefix>', @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0`.

- The runner polls it, as it polls PostgreSQL's advisory lock. Keyed by schema and prefix, separate schemas migrate independently.
- The lock belongs to the session, so it lasts across every step's transaction. The session releases it before its pooled connection goes back to the pool.
- Each migration runs without a command timeout, in its own READ COMMITTED transaction together with its version row. The explicit isolation level matters because a level left on a pooled session, such as SNAPSHOT, would break some DDL.
- A script may hold several batches, separated by lines of only `GO` as in sqlcmd. This is for statements that must start a batch, such as `CREATE VIEW` and `CREATE TRIGGER`.
- Every session first passes the session-options check (§4.4).

## 9. Serialisation

- Args are stored as `jsonb`. The default serialiser is `System.Text.Json` with `JsonSerializerDefaults.Web` (camel-case names, case-insensitive reading).
- **`IJobArgsSerializer`** (plan task 1.10, namespace `KopiQueue.Serialization`) has `Serialize(args, argsType)` and `Deserialize(json, argsType)`. Both take a `Type`, because a bulk insert serialises each item as its runtime type and a worker reads the type registered for the job's kind. `KopiClientOptions.ArgsSerializer` sets it.
- **`SystemTextJsonArgsSerializer`** can be built three ways:
  - from a `JsonSerializerContext`, using the context's own options, so declare it with `[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]` to keep the default JSON;
  - from `JsonSerializerOptions`, which must have a `TypeInfoResolver`;
  - or as `Default`, which uses reflection.
- Behind `Default`: reflection is used only while `JsonSerializer.IsReflectionEnabledByDefault` is true; trimmed and Native AOT apps turn it off. There it throws a `NotSupportedException` that points to `KopiClientOptions.ArgsSerializer`. A type missing from a context throws one that names the `[JsonSerializable(typeof(...))]` line to add.
- The unit-test project runs with `JsonSerializerIsReflectionEnabledByDefault=false`, so the core's insert path is tested without reflection on every build.
- **Kind → type registry:** `WorkerRegistry` builds it as workers are added, with one args type and one worker for each kind. Inserting needs no registration, because the kind comes from the args type's `[JobKind]`, so insert-only clients register nothing. A fetched job whose kind has no worker on this client fails the attempt and is retried like any other failure, so in a rolling deploy a client that has the worker can take it. It is discarded only when its attempts run out (DQ-3).
- AOT: users pass a `JsonSerializerContext`. A client that works jobs doesn't start if its context has no metadata for a worker's args type, or if `System.Text.Json` rejects the type: `StartAsync`, or the host's startup, lists each kind with the type to add (FR-DEF-06). This also covers `Default` with reflection turned off. Other `IJobArgsSerializer` implementations aren't checked, because they can't be asked about a type. Types that are only inserted aren't registered, so a missing one still fails on its first insert, before any SQL.
- Field order for unique-by-args: canonicalised by serialising, then re-ordering keys with `JsonNode`, so that property declaration order does not matter.
- **Native AOT, validated (task 7.5, NFR-COMP-06):** every library but the CLI sets `IsAotCompatible`, so its own build runs the trim and AOT analyzers. On every PR, CI also publishes `tests/KopiQueue.AotSmoke` with `PublishAot`, on net10.0 and net11.0, for each database, and runs the executable against it. The app uses hosting with options bound from configuration, DI-created workers, middleware, an error handler, a periodic job, health checks, OpenTelemetry, every way a job ends, every insert path and the admin API.
  - **PostgreSQL:** the publish has no trim or AOT warning at all.
  - **SQL Server:** Microsoft.Data.SqlClient warns about itself (about 48 warnings, in its diagnostics, enclave, UDT and configuration code), and needs globalization: it refuses invariant mode. `check-aot-warnings.py` allows those warnings and fails on any other, and the published app passes every check.
  - **Not covered:** `KopiQueue.EntityFrameworkCore` (EF Core's own AOT support is experimental), `KopiQueue.Testing`, which is for test projects, and the `kopi` tool, which isn't AOT-compatible and doesn't need to be.

## 10. Observability

- **Logging (FR-OBS-02):** every log is a `[LoggerMessage]` source-generated one, with its own event ID. A unit test (`LogEventTests`) pins each event's ID, level and name. New events are added to its list; a released ID or name is never changed or reused.

| Event IDs | Source |
|-----------|--------|
| 1000–1099 | Client start and stop |
| 1100–1199 | Notifier |
| 2000–2099 | Producers |
| 2100–2199 | Job executor |
| 2200–2299 | Completers |
| 2300–2399 | Elector |
| 2400–2499 | Maintenance host |
| 2500–2599 | Queue maintainer |
| 2600–2699 | Rescuer |
| 2700–2799 | Periodic enqueuer |
| 4000–4999 | Migrations |

- **Metrics (plan task 6.4, FR-OBS-03):** meter `KopiQueue` (`KopiQueueDiagnostics.MeterName`), with the package's version. Every instrument also has a `db.system.name` tag, from the driver's `DriverCapabilities.DatabaseSystem`: `postgresql` or `microsoft.sql_server`, the values OpenTelemetry defines. A driver that doesn't set it has no such tag.

| Instrument | Type | Tags |
|------------|------|------|
| `kopi.jobs.inserted` | Counter | queue, kind |
| `kopi.jobs.started` | Counter | queue, kind |
| `kopi.jobs.completed` / `.failed` / `.cancelled` / `.snoozed` / `.discarded` | Counter | queue, kind |
| `kopi.job.duration` | Histogram (s) | queue, kind, outcome |
| `kopi.job.queue_latency` | Histogram (s) | queue, kind |
| `kopi.workers.active` | ObservableUpDownCounter | queue |
| `kopi.completer.batch_size` | Histogram | |
| `kopi.completions.pending` | ObservableUpDownCounter | |
| `kopi.completions.oldest_age` | ObservableGauge (s) | |
| `kopi.completions.write_failures` | Counter | error.type, error.class |
| `kopi.completions.batch_splits` | Counter | |
| `kopi.completions.abandoned` | Counter | reason |
| `kopi.maintenance.duration` | Histogram (s) | service |
| `kopi.leader.is_leader` | ObservableGauge | |

  - **Inserts** are counted when the statement succeeds, for every insert path and for periodic jobs. Duplicates aren't counted. An insert in a caller's transaction counts even if the caller then rolls back, because KopiQueue doesn't see every transaction end.
  - **Outcomes** are counted once stored, by the same rules as the events below. So a job cancelled from outside while it ran counts as cancelled, and interrupted attempts, or jobs that were no longer running, count as nothing. A job cancelled before an attempt runs, or discarded by the rescuer, isn't counted either.
  - **`.failed` counts every failed attempt.** If it was the last one, `.discarded` counts it too, so don't add the two together. `outcome` is `completed`, `failed`, `cancelled` or `snoozed`.
  - **`kopi.job.duration`** is the event's `RunDuration`. **`kopi.job.queue_latency`** is its `QueueWaitDuration`, recorded when the attempt starts, so retries and snoozes are measured from when they were due.
  - **Histogram buckets** are suggested by the instruments: 5 ms to 1 hour for the two times, because OpenTelemetry's defaults are for milliseconds, and 1 to 2,000 for the batch size. A view can replace them.
  - **`kopi.completer.batch_size`** is the number of outcomes in one write, including those that changed nothing.
  - **The `kopi.completions.*` instruments** show the completer (§5.3), because the database can answer reads and fetches while it takes no outcomes. `pending` is the outcomes taken and not yet stored, given up or abandoned, including the batch being written and callers waiting for a slot of the async completer. `oldest_age` is how long the oldest of them has waited since its attempt handed it over, and 0 when there is none. In normal work it is about the flush interval plus one write; it grows for as long as writes fail, so it is the one to alert on. `write_failures` counts every failed try, each of which is tried again: `error.type` is the exception's type and `error.class` is `transient`, `data` or `unknown`, as the driver classified it. `batch_splits` counts batches written in halves to find a refused outcome. `abandoned` counts outcomes that won't be stored, so their jobs stay running until the rescuer takes them: `reason` is `refused` (given up, log event 2206) or `stopped` (left by a hard stop, event 2201).
  - **`kopi.maintenance.duration`** is how long one batch of a leader's maintenance service took, failed batches included: `service` is `scheduler`, `rescuer`, `job_cleaner`, `queue_cleaner` or `periodic_enqueuer`. The rescuer reads every candidate in one batch, so its value is the whole scan's duration.
  - **A metrics listener that throws** doesn't stop the completer or fail a maintenance batch.
  - **The four observable instruments** cover clients that are working, until they have stopped. Clients that share a meter are combined by database: their active workers are added up for each queue, their pending outcomes are added up, `oldest_age` is the oldest among them, and `is_leader` is 1 if any of them leads.
  - **The meter** comes from `KopiClientOptions.MeterFactory`, or is one that the process shares. A hosted client uses the application's `IMeterFactory`.

- **Events (plan task 6.3, FR-OBS-01):** `IKopiClient.Subscribe(params KopiEventKind[])`, or `Subscribe(KopiSubscriptionOptions)` for a capacity other than 100, returns a `KopiEventSubscription`: a `ChannelReader<KopiEvent>`, the `Kinds` it delivers and a `Dropped` count. The kinds are River's documented ones, `JobCompleted`, `JobFailed`, `JobCancelled`, `JobSnoozed`, `QueuePaused` and `QueueResumed`, and at least one must be named, so a new kind never surprises a subscriber.
  - **Job events** come from the completer's report (§3.6), so only after the write commits (NFR-REL-03), and only for jobs this client works. `KopiEvent.Job` is the row as stored, and the kind follows it:
    - A row that ends `cancelled` is `JobCancelled`, whatever the worker did, so a job cancelled from outside while it ran reports as cancelled.
    - A failure is `JobFailed` whether it will retry or was discarded; `Job.State` tells which.
    - An interrupted attempt has no event, and neither has a write that changed nothing because the job was no longer running.
  - **`Statistics`** has three durations:
    - `QueueWaitDuration`: the fetched row's `attempted_at` minus its `scheduled_at`, both from the database's clock, and zero when negative.
    - `RunDuration`: the executor's measure of the worker and its middleware.
    - `CompleteDuration`: from the executor handing the outcome over to the write's commit.
  - **Queue events** fire when one of this client's producers stops or starts fetching. That happens for a pause everywhere or a local one, and for a queue already paused when the client starts. `Job` and `Statistics` are then `null`, and `Queue` is the queue's name.
  - **Delivery** never waits. Each subscription is a bounded channel (`DropWrite`), and an event that finds it full is dropped and counted.
  - **Lifetime:** subscribing before `StartAsync` sees the first jobs. Disposing the subscription ends it, and so does the client's `StopAsync`, after the last outcomes are written; a client can't start again. Buffered events can still be read after that, and a subscription made after the stop is already complete.
  - Events are for observing work, not for durable business events: those should be jobs.
- **Tracing (plan task 6.4, FR-OBS-04):** activity source `KopiQueue` (`KopiQueueDiagnostics.ActivitySourceName`), with the package's version. Every span also has `db.system.name`, as the metrics do. The others follow the OpenTelemetry messaging conventions where they apply, and are set when the span starts, so samplers see them, except those marked *(end)*.

| Span | Kind | Attributes |
|------|------|------------|
| `kopi.insert` | Producer | `messaging.system` (`kopiqueue`), `messaging.operation.name` (`insert`), `messaging.operation.type` (`send`); `messaging.destination.name` (the queue) and `kopi.job.kind` when all the jobs share them; `messaging.batch.message_count` for more than one job; `messaging.message.id` when one row is returned *(end)* |
| `kopi.process {kind}` | Consumer | `messaging.system`, `messaging.operation.name` and `messaging.operation.type` (both `process`), `messaging.destination.name`, `messaging.message.id`, `kopi.job.kind`, `kopi.job.attempt`; `kopi.job.outcome` *(end)* |
| `kopi.maintenance.{service}` | Internal | `kopi.maintenance.service`; `kopi.maintenance.handled`, the rows the batch handled *(end)* |

  - **The insert span** is a producer, because its context goes with the jobs, as OpenTelemetry's messaging conventions say. Those conventions are still in development, so their `messaging.*` names may change; `db.system.name` is stable.
  - **It covers** the insert statement, on every insert path and for periodic jobs. It is inside the insert middleware, so a middleware's own span is its parent and never takes its place as the job's link. A job that fails validation has no span.
  - **Trace context** goes into each job's metadata as W3C `traceparent`, with `tracestate` when there is one. It is the insert span's, or the caller's when the insert span isn't recorded. It is added last, so it changes neither unique keys nor tick keys. A job that already has a `traceparent`, from its options or from middleware, keeps it and its `tracestate`. Without a W3C trace, the metadata is unchanged. Baggage is not saved.
  - **The process span** covers one attempt, the error handler and handing the outcome to the completer included. It starts a new trace and *links* to the insert, because a job can run long after its insert and more than once. A missing or invalid `traceparent` means no link. Spans that a worker or its middleware starts are its children.
  - **`kopi.job.outcome`** is how the attempt ended for the executor: `completed`, `failed`, `cancelled`, `snoozed` or `interrupted`. The metrics and events report what was stored, which can differ, for example when the job is cancelled from outside as it ends.
  - **Errors:** a failed attempt, insert or maintenance batch has the status `Error`, `error.type` and an `exception` event. Their text includes the exception's message and stack trace. When an error handler replaces the message or the trace of a failed attempt (`JobErrorResult.Error`, `Trace`; NFR-SEC-03), the process span's status and `exception` event have what is stored instead, cut the same way, and no `exception.stacktrace` when no trace is stored; the exception's type stays. With `KopiClientOptions.RedactErrors`, every failed span of KopiQueue (process, insert, maintenance) has only the exception's type: the status and `exception.message` are a fixed sentence with the type's name, and there is no `exception.stacktrace`; a failed attempt stores the same in the job's errors, and the handler's `Error` or `Trace`, when given, replace that. The handler runs after the redaction, so what it leaves out stays withheld. Spans that a worker or its middleware starts are the app's own and are not changed. Cancels, snoozes and interrupted attempts are not errors, and neither is a maintenance batch that stopping ends.
  - **Maintenance** has a span for each batch, the empty ones included, but only on the leader. A periodic insert's span is inside its batch's span. A sampler can drop them by name.
  - **The trace that starts the client ends there.** Background loops inherit the current activity, so `StartAsync` clears it for them; otherwise every job and periodic insert would join that trace. The caller's own current activity doesn't change.
  - **Without a listener** there are no spans, but the caller's trace context is still saved.
- **OpenTelemetry (plan task 6.5):** `KopiQueue.OpenTelemetry` adds `AddKopiQueueInstrumentation()` to `TracerProviderBuilder` and `MeterProviderBuilder`. They add the source and the meter above, and nothing else. The package depends only on `OpenTelemetry.Api`, so the application chooses the SDK. It needs no views, because the histograms suggest their own buckets.
- **Health checks (plan task 6.5, FR-OBS-05, NFR-REL-04, NFR-REL-04a):** `services.AddHealthChecks().AddKopiQueue(tags, timeout)`, in `KopiQueue.Hosting`, adds four checks for the hosted client:

| Check | Reports a failure when | Status on failure |
|-------|------------------------|-------------------|
| `kopiqueue-database` | KopiQueue's tables can't be read | Unhealthy |
| `kopiqueue-producers` | for any queue, the last fetch failed (unless the queue is paused), one has been running for more than a minute, or the fetch loop has ended; or the client has queues and workers, but hasn't started or has stopped | Unhealthy |
| `kopiqueue-completer` | the outcome of a finished attempt has waited for more than a minute to be stored | Unhealthy |
| `kopiqueue-notifier` | the notifier isn't connected, or a configuration error disabled it | Degraded |

  - **There are four** because they call for different responses, and an application can filter them by name. All four get the same `tags` and `timeout`. An application can change a registration's `FailureStatus`, and the checks use it.
  - **The database check** is the only one that uses the database. It looks up the queue `*`. That's not a valid queue name, so no such row exists and nobody's open transaction can have it locked. This matters on SQL Server without READ_COMMITTED_SNAPSHOT, where reading a real queue's row could wait for a transaction that paused it. It doesn't check the migration version, because a rolling deploy can make that differ.
  - **Timeouts:** there's no limit by default, so when the server doesn't respond, the database check takes as long as the driver's own timeouts. A check that times out reports its failure status, even if the provider reports the cancelled command as another error.
  - **The producers check** uses what each producer records about its fetches. One success clears the earlier failures. A producer with no free slots doesn't fetch, and is healthy. Its data has `{queue}.running`, `.maxWorkers`, `.paused` and `.failedFetches`. While the client is stopping, the check is always `Degraded`, because not fetching is then intended.
  - **The completer check** covers a database that can be read but takes no outcomes: read-only after a failover, a full disk, a missing permission. It uses the completer's own count and the age of its oldest pending outcome, and no connection. A backlog alone is healthy. A write takes milliseconds and a command times out after 30 s by default, so only writes that fail again and again keep an outcome for more than a minute. Its data has `pending`, `oldestPendingSeconds` and `failedWrites` (since the last write that succeeded), and its exception is the last write's error. A client that isn't working is healthy.
  - **The notifier check** is degraded rather than unhealthy because the client still polls. Its data has `connected`, `reconnects` and, once it has reconnected, `lastReconnectAt`; the first connection isn't a reconnect. A silently dead connection counts as connected until the keep-alive finds it. Clients that only poll (`PollOnly`, or a driver that can't listen, such as SQL Server's) are healthy, and so are those that aren't working.
  - **Insert-only clients:** only the database check can fail.
  - **Exceptions** are in the result's `Exception`, never in its description, because they can name the server. ASP.NET Core's default response shows neither.

## 11. Testing design (library internals)

| Layer | Approach |
|-------|----------|
| Unit | Retry policy, unique key hashing, cron parser, options validation, outcome classification. `FakeTimeProvider` for timers |
| Driver conformance | One abstract xUnit suite (`DriverConformanceTests<TFixture>`) exercises every `IKopiExecutor` operation. Concrete subclasses run it against PostgreSQL 14–18 and SQL Server 2019/2022/2025 (plus Azure SQL nightly). Each test runs in a transaction that is rolled back, for speed. The fixture uses an existing server from an env var (`KOPI_TEST_PG`, `KOPI_TEST_MSSQL`) or starts Testcontainers |
| Component | Producer, completer and elector with a real database and fake time where possible |
| End-to-end | Full host with `WebApplicationFactory` and Worker Service samples |
| Concurrency/stress | `tests/KopiQueue.StressTests` (plan task 7.2), a console runner, on both drivers. It runs N client processes on three queues, with a mixed workload of inserts on every path, retries, snoozes, timeouts, cancels, rolled-back transactions and unique jobs. It injects faults at random: `kill -9` of a client process, often the leader's, and killed sessions (`pg_terminate_backend`, `KILL`), one at a time or all of one client's. It checks plan §7's invariants as jobs finish, every `--check-every`: each job once finished, from a log of every worker run and from the job table, after which it forgets the job's runs, and the nodes' job cleaner deletes it after `--retention`. So a run's memory and tables stay small however long it runs. After a drain, a last check covers the rest, with the nodes' leadership log. With `--docker` or `--restart`, it also restarts the database server under load, cleanly or as a crash: no client may crash, and each must report itself unhealthy and then healthy again (NFR-REL-04). For SQL Server, this stands in for a failover until task 7.4. `--check-the-checks` plants double runs, which invariant 1 must report. CI runs it nightly; the 72 h soak per driver runs it with `soak.sh`, where `--steady` nodes are never killed and their memory must not keep growing ([README](../tests/KopiQueue.StressTests/README.md)) |
| River compatibility (PostgreSQL) | A Go River program and a KQ program sharing a database |
| Benchmarks | Macro benchmarks against a real database in `bench/KopiQueue.Benchmarks`: per-statement server cost from the plan cache, bulk insert, end-to-end throughput and pickup latency (plan task 5.9, SQL Server first; PostgreSQL in task 7.1; `bench.yml` runs them weekly). A BenchmarkDotNet benchmark of allocation per job joined them in task 7.1 (`alloc`, NFR-PERF-05) |

**Driver conformance suite (plan task 1.11, FR-DB-06, ADR-012).** It lives in `tests/KopiQueue.TestInfrastructure/Conformance`.

- **What a driver supplies:** a `DriverConformanceFixture` that creates empty schemas, opens caller transactions and counts committed jobs of a kind. Everything else the suite does goes through `IKopiDriver` and `KopiClient`, so the cases state the semantics every database must share.
- **Adding a driver** is a fixture plus a one-line subclass, as `NpgsqlConformanceTests` shows: `public sealed class XConformanceTests(XFixture f) : DriverConformanceTests<XFixture>(f), IClassFixture<XFixture>;`.
- **Speed:** each test class shares one migrated schema. Most cases insert in a caller transaction that is rolled back. Cases about committing use a kind of their own, and migration cases get fresh schemas.
- **Least privilege (task 7.6, NFR-SEC-04):** `LeastPrivilegeTests` runs the whole suite again on each database with two restricted users, granted exactly what the user guide lists (`docs/wiki/PostgreSQL.md`, `docs/wiki/SQL-Server-and-Azure-SQL.md`). The fixture's empty schemas belong to the migration user, so the migration cases run as it; `AfterMigrationAsync` grants the app user DML on the three tables (and the job ID sequence on PostgreSQL) and returns a driver as that user, which every other case uses. Two cases of its own check that the app user can't create a table, and that a client as the app user listens, leads, runs the scheduler and works jobs. PostgreSQL roles and SQL Server logins belong to the server, so each fixture's have random names and are dropped with it.
- **M1 cases:**
  - *Insert:* defaults, every field, input order, all insertable states, batches over `MaxRowsPerStatement`, fast path equal to the batch path, empty batches.
  - *Transactions and errors:* caller-transaction visibility, commit and rollback, pooled commit, all-or-nothing on a database error, missing IDs, unique keys rejected, foreign and completed transactions.
  - *Client:* inserts through `KopiClient`.
  - *Migration:* a new schema has every version pending; up once, idempotently; down to 0 and back; step by step; dry run; four concurrent migrators apply each version once; insert after migrating.
- **M2 listener cases (task 2.2):** a listener exists exactly when `ListenNotify` is set; on such a driver a committed pooled insert reaches a listener connection as an `Insert` notification for its queue. Reconnects, keep-alive and channel limits stay in `NpgsqlNotifierTests`.
- **M2 fetch cases (task 2.3):** only due, available jobs of the asked queue, in `priority, scheduled_at, id` order, come back running with one more attempt and the client recorded; at most `Max` per fetch; eight concurrent fetchers never get the same job; limits below 1 are rejected. The `attempted_by` cap and skipping a row another transaction locked stay in `NpgsqlDriverTests`.
- **M2 completion cases (task 2.6):** completing keeps attempt and errors; a failed attempt appends its error (with and without trace, quotes and non-ASCII) and reschedules or discards; an outcome can set the attempt and merge metadata; a job no longer running is returned unchanged except for merged metadata; `cancel_attempted_at` turns `retryable`, `available` and `scheduled` outcomes into `cancelled` but leaves `completed` alone; missing IDs are left out and rows come back in ID order; `running` and `pending` are rejected.
- **M2 integration tests (task 2.9)**, through working clients on PostgreSQL (`NpgsqlClientIntegrationTests`, `NpgsqlClientLifecycleTests`, `NpgsqlExecutionTests`, `NpgsqlHostingTests`): every outcome stored as River stores it; a timeout fails the attempt with its error; a job is retried until it succeeds (each error recorded) or discarded after its last attempt; a short snooze runs it again without using an attempt; three clients on one queue run 300 jobs once each within their `MaxWorkers`; a hard stop under load leaves no job `running` and loses none (finished jobs `completed`, interrupted and unstarted ones `available` at attempt 0); during a rolling deploy a job of a kind the old client lacks is retried until the new client takes it (DQ-3); LISTEN and poll-only pick-up; soft and hard stop. Tests that depend on timing insert only after every client runs, and gate jobs instead of racing them, so they hold under the full suite's load.
- **River interop (task 2.10, NFR-COMP-05)**, removed: KQ's tests and CI no longer run River (ADR-008). Compatibility is now checked against the River goldens (§4.1, task 7.3). Until 36f3d90, `Compat/RiverInteropTests` drove a River v0.51.2 client through the Go harness `tests/compat/go` and checked: River works KopiQueue-inserted jobs and KopiQueue works River-inserted ones, each woken by the other's notification. Both libraries store **the same row** for each way an attempt ends (completed; failed and retried; failed on the last attempt and discarded; snoozed; cancelled), compared by state, attempt, max attempts, scheduled time, finalization, `metadata.snoozes` and each error's attempt and text. The one difference, River storing a cancelled job's error as `JobCancelError: <reason>`, is recorded in the test and left for the clean-room rewrite of the executor. The insert-notification throttle and the leadership announcements of §4.3 are asserted too.
- **River goldens (task 7.3, NFR-COMP-05, acceptance criterion 6):** what the interop suite checked is now fixed data in `tests/KopiQueue.Npgsql.Tests/Migrations/River/v0.51.2/`, recorded from KopiQueue at 36f3d90, where CI required it to match River (the folder's README says how). `RiverGoldenTests` compares KopiQueue against it on every PR: the notification channels and payloads (inserts, River's insert throttle, a client's life), the job row each way an attempt ends, and queue rows and control notifications after pause, resume and update. With `RiverMainLineTests` (catalog, state bitmask) and `UniqueKeyTests` (the 22 unique-key vectors), these are the River compatibility suite. Two known differences are checked as differences: the cancelled job's error, and the leader's row after it resigns (kept since #240, deleted by River).
- **PgBouncer (task 2.11, NFR-COMP-04)**, `NpgsqlPgBouncerTests`: CI installs PgBouncer and starts a transaction-mode and a session-mode instance in front of each PostgreSQL version (`tests/pgbouncer/start.sh`; `KOPI_TEST_PGBOUNCER_TX`, `KOPI_TEST_PGBOUNCER_SESSION`, required there with `KOPI_REQUIRE_PGBOUNCER=1`; skipped locally without them). The cases are the three bullets of §4.3's PgBouncer paragraph.
- **Job cleaner (task 3.5, FR-MNT-04):** conformance cases (each state only past its own retention, a state without one kept, unfinalised jobs never deleted, at most `Max` oldest first, held rows skipped and deleted later); `NpgsqlJobCleanerTests`: a follower and an insert-only client delete nothing, the leader deletes as soon as it wins, no retention keeps everything, a deleted completed job frees its unique slot; `JobCleanerTests`: interval, batch size, the driver call, the options' defaults, validation and mapping.
- **Queue cleaner (task 3.5, FR-MNT-05):** `NpgsqlQueueCleanerTests`: stale rows deleted in bounded batches, a row another transaction holds skipped and deleted later, jobs left alone, the leader cleaning as soon as it wins, `QueueRetention = null` keeping everything; a conformance case (task 3.6).
- **Queues, pause and resume (task 3.6, FR-QUE-02..04, FR-ADM-04):** conformance cases for creating and refreshing, reading and listing, pausing and resuming (repeat, `"*"`, unknown) and updating queues; `QueueMaintainerTests` (fake clock and driver: paused queues paused before the first fetch, notifications applied at once and `"*"`, other messages ignored, polling within the poll interval without notifications and none with them, refresh every minute, a read overtaken by a notification read again, local and global pauses independent, a failed first refresh retried); `NpgsqlQueuePauseTests` (the admin API; a pause reaching listening and poll-only clients alike while the running job finishes; a queue paused before the client starts; a local pause); and, until 36f3d90, `RiverInteropTests` (both libraries paused, resumed and updated queues identically; each obeyed the other's pause and resume).
- **Admin API (task 4.4, FR-ADM-01..05, FR-ERR-07):**
  - Conformance cases:
    - lists by each filter and by several together, an empty list matching nothing;
    - keyset pages by ID both ways, and by finalisation time with ties and missing times;
    - lists by schedule;
    - deleting a waiting job but not a running one, and an unknown ID;
    - delete many: limits, ID order and skipping running jobs;
    - retrying each retryable state, keeping attempts and errors and removing an old cancel;
    - available, pending and running jobs left alone;
    - the unique conflict, rolled-back transactions, and the insert notification.
  - `JobAdminTests`: default pages, cursors, refused cursors, parameter checks before any SQL, empty filters.
  - `NpgsqlAdminTests`: see §6.3.
- **M4 sweep (task 4.6):**
  - **Concurrent unique inserts:** `NpgsqlUniqueTests` has eight clients bulk-insert the same 40 unique jobs, each batch in its own order, five rounds, so each key is stored once. A conformance case does the same with executors. Both found the bulk insert's deadlock, fixed in §5.6.
  - **Periodic jobs across a crash:** `NpgsqlLeaderKillTests` runs three `KopiQueue.TestNode` processes sharing a 4 s periodic job and kills the leader's process. The test rebuilds each tick's key and reads exactly which ticks were inserted: none twice, and no two skipped in a row (FR-PER-04). The catch-up window, 3.5 s, is shorter than a tick, so none is normally skipped.
  - **Pagination:** `NpgsqlAdminTests` pages 300 jobs with frequent ties and missing times in every sort, both directions and three page sizes, and compares the result with the same jobs sorted in memory. A second test pages by id while other jobs are inserted and deleted: no job twice, and every job that stayed.
  - **Coverage:** `ConformanceCoverageTests` fails if any `IKopiExecutor` operation is not called by a conformance case, which keeps M4's exit criterion true.
  - **Timing:** two tests that a loaded CI runner tripped get more room. The queue-retention case now waits 3.5 s against a 3 s retention, and the poll-only cancel allows 5 s against 1 s polls.
- **Maintenance host (task 3.2, FR-MNT-07):** `MaintenanceHostTests` (fake services and clock: only while leading, full batches repeat at once, partial ones wait the interval, ±10% jitter, failures retried, a batch in progress is cancelled and awaited on losing leadership, leading again restarts, also after a loop or a cancellation callback failed, and failed waits are retried) and an elector case showing maintenance stops before a failing leader's lease could pass to another client.
- **Unexpected errors, stopping and clock changes (task 7.11, #202):**
  - **Clocks:** `MovableClock` changes the time of day without affecting its timers or timestamps, gives its timers the real limit, and can make chosen timers fail. `FakeTimeProvider` can't do this, because its timestamps follow `GetUtcNow`; `MovableClockTests` checks the difference. `FailingClock` is the real clock until it's told to fail.
  - **Unit tests:** errors, clock changes and stopping in each component's own test class; `StopStepsTests`; and whole stops, with one or several failed steps, in `KopiClientLifecycleTests` and `HostingTests`.
  - **Both databases:** a case in `ClientIntegrationTests` where a worker's cancellation callback throws. The outcome is still stored and the client still resigns.
- **Loops whose wait fails (task 7.15, #212):** `ProducerTests` and `QueueMaintainerTests` run in real time with a `FailingClock` whose timers fail. Each loop still polls at its interval, logs each failed wait once, keeps the time between them, and doesn't count them as failed fetches or reads. It caps the wait at a minute, still answers a wake-up or a request to read during the wait, and doesn't fetch or read again once it's stopped.
- **Leader election (task 3.1, FR-MNT-01):** `ElectorTests` (fake lease and clock: winning, renewing, stepping down before the lease can pass on, resigning, waking on another client's resignation), conformance cases for the three lease operations, `NpgsqlLeadershipTests` (several clients, handover through the resignation in both notification modes, takeover after a crashed leader's lease expires, insert-only clients never compete), `NpgsqlLeaderKillTests` (M3's exit criterion with real processes: three `KopiQueue.TestNode` clients, the leader's process killed outright; the lease stays with it until it expires, then a survivor takes over within the TTL plus a few seconds, deletes an abandoned queue as the new leader, and the survivors work every job inserted after the kill); until 36f3d90, two River interop cases also checked that neither library takes the other's lease and each takes over when the other resigns.
- **SQL Server** runs the conformance suite three ways (task 5.8): with READ_COMMITTED_SNAPSHOT off, with it on, and with SNAPSHOT on callers' transactions and pooled sessions. PostgreSQL-specific behaviour (River catalog equality, `pg_notify`, `COPY` details, constraint names) stays in `KopiQueue.Npgsql.Tests`, and SQL Server's (applocks, `unique_slot`, plan shapes) in `KopiQueue.SqlServer.Tests`.
- **Shared client integration suites (task 5.8, FR-DB-06).** They live in `tests/KopiQueue.TestInfrastructure/Integration`, and run working clients end to end on each driver.
  - **What a driver supplies:** an `IntegrationFixture` that creates a fresh migrated schema per test. Its `IntegrationSchema` adds the few typed helpers no executor operation provides:
    - planting, deleting and reading the leader row;
    - inserting an aged or paused queue row, and holding one locked;
    - setting and reading a job's unique key and states;
    - marking `cancel_attempted_at` directly;
    - the database's clock;
    - recognising a unique violation.
  - **Reads:** everything else, including counts, goes through the driver's own executor. The SQL Server fixture's database has READ_COMMITTED_SNAPSHOT on, so those reads don't wait on running clients, as on PostgreSQL.
  - **The suites** are those of tasks 2.3–2.9, 3.1, 3.3–3.7, 4.2–4.4: `ClientIntegrationTests`, `ClientLifecycleTests`, `ExecutionTests`, `ProducerIntegrationTests`, `HostingTests`, `LeadershipTests`, `SchedulerTests`, `RescuerTests`, `JobCleanerTests`, `QueueCleanerTests`, `QueuePauseTests`, `CancelTests`, `AdminTests`, `PeriodicTests` and `UniqueTests`. That's 65 cases.
  - **On PostgreSQL**, each keeps the class name its tests had before (`NpgsqlClientIntegrationTests` and so on, as named above). `NpgsqlSchedulerTests`, `NpgsqlRescuerTests` and `NpgsqlUniqueTests` add their PostgreSQL-only cases to the shared ones: insert notifications on commit, and a River-inserted unique duplicate.
  - **On SQL Server**, the classes are `SqlServer*Tests`; the unique suite is `SqlServerClientUniqueTests`, next to the driver's own `SqlServerUniqueTests`.
  - **Without notifications:** six cases need LISTEN/NOTIFY and skip on SQL Server. They are the notification pick-up of a producer, of a client and of a hosted client, the 20 s-interval leader handover, the notified cancel and the notified cancel during a fetch. Each has a poll-only counterpart that runs.
  - **Hosting:** `HostingTests` registers each schema the way an application does, through `IntegrationSchema.UseIn` (`UseNpgsql` or `UseSqlServer`). `NpgsqlHostingTests` adds `UseKeyedNpgsql`. `SqlServerHostingTests` adds `UseSqlServer` reading its connection string from configuration, and the argument checks.
  - **Still PostgreSQL-only:** the insert notification tests (`KopiClientInsertTests`), the insert-only client's sessions (`pg_stat_activity`), jsonb args formatting and `NpgsqlLeaderKillTests` (its `KopiQueue.TestNode` is built on Npgsql).

### 11.1 Testing applications (`KopiQueue.Testing`)

**Insertion assertions (plan task 6.6, FR-TST-01).** `KopiClientAssertions` has extension methods on `IKopiClient`, for both databases and any test framework:

```csharp
Task<Job<TArgs>> RequireInsertedAsync<TArgs>(Func<Job<TArgs>, bool>? predicate = null, DbTransaction? transaction = null, CancellationToken ct = default);
Task<IReadOnlyList<JobRow>> RequireManyInsertedAsync(IEnumerable<ExpectedJob> expected, DbTransaction? transaction = null, CancellationToken ct = default);
Task RequireNotInsertedAsync<TArgs>(Func<Job<TArgs>, bool>? predicate = null, DbTransaction? transaction = null, CancellationToken ct = default);

ExpectedJob.Of<TArgs>(Func<Job<TArgs>, bool>? predicate = null);
```

- **One job:** exactly one job of the kind must match, and it is returned. Jobs of the kind that don't match are allowed. Several matches fail, so a job inserted twice is noticed.
- **Many jobs:** each expected job must match a different job, and no other job of any of their kinds may exist. Jobs of other kinds are ignored. This rule and the order of the result, which is the order of `expected`, are those River documents for `RequireManyInserted`. The jobs can be inserted in any order: a bipartite matching assigns them, so a broad expectation doesn't take the only job that a narrower one can have.
- **No job:** no job of the kind may match, or exist at all without a predicate.
- **Predicates** replace River's options. They see the whole typed job: args, queue, priority, schedule, attempts, tags, metadata and, through `Row`, its state. Args are read with the client's own `ArgsSerializer`, so this works without reflection. Args that can't be read fail the assertion and name the job. `RequireInsertedAsync` reads the args of every job of the kind, and the others only those that a predicate checks.
- **Transactions:** with one, the read runs inside it and sees its uncommitted jobs. Without one, only committed jobs are seen, and the failures of the first two say so. On SQL Server with READ_COMMITTED_SNAPSHOT off, a read outside the transaction waits for it instead (`SqlServerLockingAssertionTests`).
- **What they read:** every job of the kinds in the database, in any state and whoever inserted it, 1,000 at a time. Jobs already deleted, by the job cleaner or a test, are not seen.
- **Failures** throw `KopiAssertionException`. Its message lists up to 10 of the jobs found, with their args cut at 200 characters.
- **They need a `KopiClient` or a `FakeKopiClient`** (below) and refuse any other `IKopiClient`. They use the client's internal `ListJobsAsync` (`JobListAsync` in a caller's transaction) and its serialiser. For a fake, that is the real client inside it. The public `JobListAsync` still takes no transaction (§6.3).
- **Tests:** `AssertionTests` in `KopiQueue.Tests` covers the rules, the messages, paging and the matching, which is checked against every assignment for up to 3 expected jobs and 3 jobs. The shared suite `AssertionTests` runs on both databases.

**Worker harness (plan task 6.6, FR-TST-02).** `TestWorker` creates a `TestWorker<TArgs>`, which runs one job at a time through a worker:

```csharp
TestWorker.Create<TArgs, TWorker>(KopiClientOptions? options = null);      // or (IKopiClient client)
TestWorker.Create<TArgs>(IWorker<TArgs> worker, KopiClientOptions? options = null);   // or (worker, IKopiClient client)

Task<TestWorkResult> WorkAsync(TArgs args, InsertOptions? options = null, CancellationToken ct = default);
Task<TestWorkResult> WorkAsync(TArgs args, DbTransaction transaction, InsertOptions? options = null, CancellationToken ct = default);
Task<TestWorkResult> WorkJobAsync(JobRow job, CancellationToken ct = default);
Task<TestWorkResult> WorkJobAsync(JobRow job, DbTransaction transaction, CancellationToken ct = default);
```

- **`TArgs` as well as `TWorker`:** like `WorkerRegistry.Add<TArgs, TWorker>`, so no reflection is needed. With a worker instance, the compiler infers `TArgs`.
- **The real pipeline:** the job goes through `KopiClient.InsertAsync`, with its insert middleware, validation and JSON. `KopiClient.CreateExecutor`, which also builds a started client's executor, then makes the `JobExecutor` that runs it. DI scope, worker middleware, timeout, error handler, retry policy, clock, logging and tracing are therefore the client's. The harness supplies only a registry with the one worker, a completer that stores the outcome at once, and a wrapper that notes the exception before it calls the error handler. Attempts publish no events and are not in the metrics, but the insert is counted.
- **With a database:** needs a harness created with a client, and always runs in the caller's transaction, so no client can fetch the job first. The harness neither commits nor rolls back, as River documents for its own worker harness. The worker doesn't get the transaction, but may share it if the test passes it in. If a failed attempt's outcome can't be stored, for example because the failure aborted the transaction, the exception holds both errors.
- **`JobStartAsync`** (driver operation, experimental) starts one job by ID. A fetch can't do this, because it might start another job in the queue. It changes the row as a fetch does, but only if the job is available or scheduled, due or not. Those two states and running are always among a unique job's states (§5.6), so it already holds its unique slot and starting it can't conflict. The harness first makes a retryable job available with `JobRetryAsync`, which does check for a conflict. Clients never call `JobStartAsync`.
- **Without a database:** the same code runs on an internal `InMemoryDriver`, new for each call. It supports only what the harness needs. Job IDs differ between calls, and unique options never find a duplicate. A harness created with a client also runs this way when no transaction is given.
- **Stored jobs and further attempts:** `WorkJobAsync` runs a job from its row, such as `TestWorkResult.Job`. With a transaction, only the row's ID and kind are used, and the rest is read again.
- **Results:** `Outcome` (`Completed`, `Failed`, `Cancelled`, `Snoozed` or `Interrupted`), the row after the attempt, and the exception that failed it. The worker's exceptions don't escape. Outcomes follow the rules of the events (`EventHub.EventKindFor`), plus `Interrupted`.
- **Cancellation:** until the worker starts, the token ends the call. After that, it acts as a hard stop and gives `Interrupted`. A test can't cancel a running job from outside (§5.8).
- **Tests:** `TestWorkerTests` in `KopiQueue.Tests`, and a shared suite of the same name on both databases. The shared suite also checks that nine outcomes, including those of a job already asked to cancel, are the same with and without a database. Conformance cases cover `JobStartAsync`.

**Fake client (plan task 6.6, FR-TST-03).** `FakeKopiClient` is an `IKopiClient` that keeps the jobs inserted through it in memory, for unit tests without a database:

```csharp
new FakeKopiClient(KopiClientOptions? options = null);

IReadOnlyList<FakeInsertedJob> Inserted { get; }   // each has a Job and a Transaction
```

- **The real insert path:** the fake wraps a real `KopiClient` on the harness's `InMemoryDriver`. Insert middleware, defaults, validation, JSON, unique keys, metrics and tracing are therefore the client's. Middleware that throws simulates a failed insert. It is a separate type, not a `KopiClient`, so it can't be started.
- **Checking jobs:** the insertion assertions accept it, and `Inserted` lists every job in the order inserted. It is a copy, and a fake can't be cleared: give each test a new one.
- **Transactions are only recorded.** Any `DbTransaction` is accepted, even a stub or one that has ended, and `FakeInsertedJob.Transaction` is the instance given. `DbTransaction` doesn't report its commit or rollback, so the fake can't follow them. Jobs are visible at once, hold their unique keys, and stay after a rollback. The assertions see every job whatever transaction they are given, and their failures don't suggest passing one. What a commit or a rollback does needs a database.
- **Unique jobs:** a new job is skipped if its key is already held by a job in one of that job's own unique states (§5.6), in an earlier insert or the same batch. The holder is returned. Duplicates aren't in `Inserted`. Inserts run under a lock, so only one of several concurrent duplicates is inserted. The harness still never finds a duplicate, because each call has a new store.
- **Scope:** the inserts, `JobGetAsync` and `Subscribe`, whose subscriptions get no events because nothing runs the jobs. Every other member throws a `NotSupportedException` that names it. Code that cancels, deletes, retries or lists jobs, or manages queues, needs a database.
- **Not simulated:** what only a database does, such as refusing text it can't store, laying out `jsonb` differently and rounding times.
- **With the harness:** a worker can insert with a fake, but `TestWorker.Create` refuses one as its client, because it has no database. The error says to pass the options instead.
- **With EF Core and DI:** the `DbContext` overloads (§6.3) record the context's transaction. Registered as `IKopiClient` after `AddKopiQueue`, a fake is what code that asks for `IKopiClient` gets. The hosted service, and code that asks for `KopiClient`, still use the real client. No test covers this registration.
- **Tests:** `FakeKopiClientTests` in `KopiQueue.Tests` uses reflection to check that every unsupported member throws. A shared suite of the same name checks that the same inserts give the same jobs and duplicates as on both databases. An EF Core test on PostgreSQL covers the `DbContext` overloads.

## 12. Decision log (ADRs)

| ID | Decision | Rationale | Alternatives considered |
|----|----------|-----------|-------------------------|
| ADR-001 | **Revised 2026-11-26:** PostgreSQL and SQL Server for 1.0, behind a driver interface. PostgreSQL is the reference driver and is built first | Both databases support transactional enqueue and skip-locked fetching (`SKIP LOCKED` / `READPAST`). SQL Server is where much of the .NET market already is | PostgreSQL only (the original decision): smaller scope, but leaves out Microsoft-stack teams |
| ADR-002 | **Accepted:** River schema compatibility on PostgreSQL, **pinned to migration line `main` v8 (River v0.51.2)**, plus wire compatibility (schema-qualified channels, the unique-key algorithm) | Ecosystem leverage (River UI, polyglot). The schema is already proven in production. Spike 0.8 confirmed that the shape and the unique-key rule can be derived black-box | Own schema: freedom, but no interop |
| ADR-003 | Kind declared through the `[JobKind]` attribute on an `IJobArgs` marker interface | Interfaces with `static abstract` members cannot be used as generic type arguments (CS8920), which breaks `IEnumerable<IJobArgs>`. An instance `Kind` property would leak into the JSON. An attribute keeps the args record clean and can be read at startup | static abstract member; instance property; type name convention (fragile under refactoring) |
| ADR-004 | Job control (cancel/snooze) through exceptions from `JobControl` helpers | Idiomatic in .NET, works across `await` boundaries and helper methods, and keeps `WorkAsync` returning `Task` | A result type (`Task<JobResult>`): clunky for the common success path |
| ADR-005 | A new DI scope per job execution | Scoped `DbContext` and unit-of-work patterns are common in .NET | A singleton worker: surprising for EF users |
| ADR-006 | Batched completer by default | Fewer database round trips and less WAL at high throughput. Results become visible about 50 ms later | Per-job update: simpler, but slower |
| ADR-007 | `pg_notify` inside the insert transaction, not a trigger | Notifications are free on commit, debounced per transaction, and need no trigger maintenance | A trigger on insert: a notify per row |
| ADR-008 | Clean-room re-implementation, with River as a reference only: KQ's code, tests and CI never run River. KQ is licensed **MIT** | River is MPL-2.0, which is file-level copyleft. Copying files would bind those files to MPL and conflict with our MIT licence | Fork and port: licence and maintenance burden |
| ADR-009 | `DbTransaction` in signatures, driver transaction type checked at runtime | Keeps Npgsql and SqlClient out of the core's public API surface. Needed now that there are two drivers | A generic `TTx` driver parameter as in River: heavy generics in C# |
| ADR-010 | SQL Server: poll-only across processes, plus LocalWaker in-process. Service Broker is deferred (FR-DB-07) | Service Broker needs `ENABLE_BROKER` (exclusive database access to turn on), extra permissions and conversation clean-up. It is often disabled or unavailable in hosted setups. Polling an available-only filtered index is cheap | Service Broker, `SqlDependency`, Change Tracking polling |
| ADR-011 | SQL Server uniqueness through a persisted computed `unique_slot` and a composite unique index. **Revised after spike 0.10:** inserts are guarded by a transaction-owned `sp_getapplock` on the key, plus `READCOMMITTEDLOCK` checks | Filtered index predicates cannot call functions or reference computed columns. There is no `ON CONFLICT`. Detecting duplicates through a unique-violation error is unsafe with `XACT_ABORT ON`. Measured: `UPDLOCK, HOLDLOCK` was correct, but its key-range locks made unrelated keys block each other inside caller transactions (p95 2.7 s vs 67 ms for the applock) | `UPDLOCK, HOLDLOCK` (the first choice), `MERGE`, catching error 2601, an indexed view |
| ADR-012 | One driver conformance test suite shared by all drivers | Keeps semantics the same across databases (FR-DB-03, FR-DB-06). Adding a driver means making the suite pass | Separate per-driver tests: they drift |
| ADR-013 | SQL Server stores JSON in `nvarchar(max)`, and arrays as JSON arrays. Version 1 had `ISJSON` checks; version 2 drops them for insert throughput (plan task 7.8) | Works on 2019+. The native `json` type exists only on 2025 and Azure SQL | The `json` type only: drops 2019 and 2022 |
| ADR-014 | SQL Server bulk insert uses batched OPENJSON `INSERT ... SELECT`, not `SqlBulkCopy` | Spike 0.10: SqlBulkCopy inside a caller transaction took page and extent X locks and blocked fetchers on unrelated queues until commit, even at 4,000 rows and with lock escalation disabled. Without `CheckConstraints` it also left every CHECK constraint untrusted. OPENJSON batches were as fast (about 42k vs 38k rows/s) and held only row locks | SqlBulkCopy (rejected for 1.0; possible post-1.0 offline-import mode), table-valued parameters (DQ-6) |

## 13. Open design questions

| ID | Question |
|----|----------|
| DQ-1 | ~~Should `IWorker<TArgs>` also allow `ValueTask` for very hot workers?~~ **Closed (`Task` only, decided 2026-11-26 in task 2.1):** a synchronous worker returns the cached `Task.CompletedTask`, which allocates nothing, so `ValueTask` would only save an allocation for workers that complete asynchronously, next to a fetch, a completion write, a DI scope and JSON deserialisation per job. `ValueTask` would also restrict the worker-middleware pipeline (task 6.1) to awaiting each result exactly once. Reopen only if a benchmark (task 7.1) shows the `Task` allocation matters. Task 7.1 found none from a synchronous worker ([allocation report](benchmarks/allocation-m7.md)) |
| DQ-2 | ~~Should insert accept `NpgsqlBatch` so a job insert can be pipelined with the user's other commands in one round trip?~~ **Closed (not for 1.0, decided 2026-11-26):** an insert in a caller's transaction is already one round trip (the `INSERT` and its `pg_notify` go out as one Npgsql batch, §4.3), which meets NFR-PERF-01. Accepting the caller's batch would save only the round trip between their statements and the insert. The cost: a PostgreSQL-only API (against FR-DB-03), handing inserted rows back out of the caller's data reader, and more result-shape cases for unique inserts (M4). Reopen after 1.0 if users measure that round trip as a bottleneck; it would then be an opt-in `KopiQueue.Npgsql` extension |
| DQ-3 | ~~Should "unknown kind" rows be discarded or left for other deployments?~~ **Closed (task 2.4):** neither. As in River, a fetched job whose kind has no worker on this client fails the attempt with "No worker is registered for kind …" and is retried with the normal backoff, so in a rolling deploy a client that has the worker takes it on a later attempt. A kind no client ever learns is discarded once its attempts run out. Snoozing without using an attempt was rejected: an unknown kind would then cycle forever |
| DQ-4 | ~~Should KQ use the `river_client` and `river_client_queue` tables?~~ **Closed (spike 0.8):** they are not part of the pinned schema (main v8) |
| DQ-5 | ~~Cron library: write our own small parser, or depend on `Cronos` (MIT)?~~ **Closed (Cronos, decided 2026-11-27 in task 4.3):** Cronos parses 5- and 6-field expressions and macros, computes next and previous occurrences in any time zone with daylight saving handled, and has no dependencies. KopiQueue wraps it in `PeriodicSchedule.Cron`, so the dependency does not appear in the public API |
| DQ-6 | ~~SQL Server batch parameters: OPENJSON (no schema objects) or table-valued parameters (faster, but need a user-defined table type and `EXECUTE` permission on it)?~~ **Closed (OPENJSON, decided 2026-11-28 by the owner after task 5.9's benchmarks, [report](benchmarks/sqlserver-m5.md)):** for a bulk insert of 1,000 jobs with args of about 60 bytes, a table-valued parameter gives about 1.4 times the jobs per second at half the server CPU, locally and on CI for SQL Server 2019, 2022 and 2025. At 100 jobs a statement there is no clear winner, and single inserts are unaffected. That does not pay for its costs. The application's login would need `EXECUTE` on the type, and without it only bulk insert would fail, at run time. A table type cannot be altered, only dropped and recreated. Bulk insert would also have two code paths, if it fell back to OPENJSON. One client works 7,000–9,000 jobs per second end to end and OPENJSON inserts at about 20,000 or more, so the gain helps only one-off backfills. ADR-014 stands. NFR-PERF-07's insert target became ≥ 20,000 jobs/s with such args. A table-valued parameter as an opt-in is in the post-1.0 backlog (plan §4) |
| DQ-7 | ~~SQL Server `state` as `varchar(16)` (readable in ad-hoc queries) or `tinyint` (smaller indexes)?~~ **Closed (`varchar(16)`, decided 2026-11-28 in task 5.9):** on two tables that differ only in that column ([report](benchmarks/sqlserver-m5.md)), fetching costs the same, completing about the same, and tinyint saves about 8% of the table and a quarter of the finalized index, the only index with state in its key. That does not pay for state values nobody can read in an ad-hoc query |
| DQ-8 | ~~Should the unique-key builder re-encode arg values in Go-compatible form by default?~~ **Closed (yes, decided 2026-11-27 in task 4.1):** by default each top-level value is written again as Go's `encoding/json` writes it: HTML-safe string escaping (`<`, `>`, `&`, U+2028 and U+2029 escaped, other non-ASCII as it is), short escapes for control characters, and floating-point numbers in Go's shortest `float64` form. Integer literals and nested member order are kept. So the key no longer depends on the serialiser's escaping: args written by `System.Text.Json` with its default encoder get River's key for the same values (`UniqueKeyTests`), and all 22 golden vectors match either way. The alternative, copying each value verbatim, stays available (`UniqueArgsEncoding.Verbatim`). Instead of an `IUniqueKeyEncoder` interface, the choice is these two encodings, which task 4.2 exposes as a client option; a custom encoder can follow if someone needs one |
| DQ-9 | ~~Should insert middleware run for the jobs the periodic enqueuer inserts?~~ **Closed (yes, decided 2026-11-29 by the owner):** it wraps each batch, with `InsertContext.IsPeriodic` set. Tick keys are computed before the middleware runs, so it can't make a tick repeat. See §6.4 |

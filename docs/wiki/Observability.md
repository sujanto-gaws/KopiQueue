## Logs

In a hosted app, KopiQueue uses your app's logging. If you create the client yourself, set `KopiClientOptions.LoggerFactory`. Each type of message has its own event ID, and IDs and names don't change once released.

| Event IDs | Source |
|---|---|
| 1000–1099 | Starting and stopping the client |
| 1100–1199 | Notifications |
| 2000–2099 | Fetching jobs |
| 2100–2199 | Running jobs |
| 2200–2299 | Saving results |
| 2300–2399 | Choosing the leader |
| 2400–2499 | The leader's background tasks |
| 2500–2599 | Queue details and pauses |
| 2600–2699 | Rescuing stuck jobs |
| 2700–2799 | Periodic jobs |
| 4000–4999 | Migrations |

To add job details to your own log messages, use [worker middleware](Middleware#around-attempts).

## OpenTelemetry

Install `KopiQueue.OpenTelemetry`, the OpenTelemetry hosting package (`OpenTelemetry.Extensions.Hosting`) and your exporter:

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddKopiQueueInstrumentation())
    .WithMetrics(metrics => metrics.AddKopiQueueInstrumentation());
```

Add your exporter as usual. Without the package, you can add the source and meter by name. Both are called `KopiQueue` (`KopiQueueDiagnostics.ActivitySourceName` and `MeterName`).

> **Traces can contain sensitive data.** When an attempt, an insert or a background task fails, its span includes the error message and stack trace.

### Metrics

The `kopi.completions.*` metrics and `kopi.maintenance.duration` are new in 1.0.

| Metric | Type | Tags |
|---|---|---|
| `kopi.jobs.inserted` | Counter | `queue`, `kind` |
| `kopi.jobs.started` | Counter | `queue`, `kind` |
| `kopi.jobs.completed` | Counter | `queue`, `kind` |
| `kopi.jobs.failed` | Counter | `queue`, `kind` |
| `kopi.jobs.cancelled` | Counter | `queue`, `kind` |
| `kopi.jobs.snoozed` | Counter | `queue`, `kind` |
| `kopi.jobs.discarded` | Counter | `queue`, `kind` |
| `kopi.job.duration` | Histogram, in seconds | `queue`, `kind`, `outcome` |
| `kopi.job.queue_latency` | Histogram, in seconds | `queue`, `kind` |
| `kopi.workers.active` | Up-down counter | `queue` |
| `kopi.completer.batch_size` | Histogram | None |
| `kopi.completions.pending` | Up-down counter | None |
| `kopi.completions.oldest_age` | Gauge, in seconds | None |
| `kopi.completions.write_failures` | Counter | `error.type`, `error.class` |
| `kopi.completions.batch_splits` | Counter | None |
| `kopi.completions.abandoned` | Counter | `reason` |
| `kopi.maintenance.duration` | Histogram, in seconds | `service` |
| `kopi.leader.is_leader` | Gauge | None |

With the built-in drivers, every metric also has a `db.system.name` tag: `postgresql` or `microsoft.sql_server`.

- **`failed` counts every failed attempt.** If it's the last one, `discarded` counts it too, so don't add them together.
- **`inserted` can include jobs that were rolled back**, because KopiQueue can't always tell whether your transaction committed. It doesn't include skipped duplicates.
- **`cancelled` and `discarded` only count jobs that end during an attempt.** Jobs cancelled before they start, or discarded by a rescue, aren't counted.
- **`queue_latency`** is the time from when a job was due until it was fetched. For a retry or snooze, it starts from the new time.
- **`completions.pending` and `completions.oldest_age`** show the results of finished attempts that aren't stored yet. The age is normally well under a second. **Alert when `oldest_age` keeps growing**: the database isn't taking writes, even if it still answers reads.
- **`completions.write_failures`** counts every failed write. Each one is tried again, so a failure here isn't a lost result. `error.class` is `transient`, `data` or `unknown`.
- **`completions.abandoned`** counts results that won't be stored. `reason` is `refused` (the database kept refusing that one result) or `stopped` (the app was stopped before it could be written). Those jobs stay `Running` although they finished. What happens next depends on the job: it's retried, discarded, or never rescued at all. [When a job stays running](Errors-Retries-and-Cancellation#when-a-job-stays-running) explains each case and what to do.
- **`completions.batch_splits`** counts batches that were written in halves to find one refused result.
- **`maintenance.duration`** is how long one round of the leader's background work took. `service` is `scheduler`, `rescuer`, `job_cleaner`, `queue_cleaner` or `periodic_enqueuer`. For `rescuer`, it's the time of one whole scan for stuck jobs.
- **`is_leader`** is 1 if any client in the process is the leader. Across all your instances, it should usually add up to 1 for each separate set of KopiQueue tables.

### Traces

| Span | What it covers |
|---|---|
| `kopi.insert` | An insert |
| `kopi.process {kind}` | One attempt |
| `kopi.maintenance.{service}` | One batch of the leader's background work, even if there was nothing to do |

**Each attempt starts its own trace, with a link to its insert.** It isn't part of the insert's trace, because a job can run much later, and more than once. To make the link, KopiQueue saves the trace context (`traceparent` and `tracestate`) in the job's metadata. It doesn't save baggage.

The leader can create a lot of maintenance spans. To reduce them, use a sampler that drops them by name.

## Health checks

`KopiQueue.Hosting` adds four health checks:

```csharp
builder.Services.AddHealthChecks().AddKopiQueue(tags: ["ready"], timeout: TimeSpan.FromSeconds(5));
```

| Check | When it fails | Status |
|---|---|---|
| `kopiqueue-database` | KopiQueue's tables can't be read | Unhealthy |
| `kopiqueue-producers` | For any queue, fetching is failing, has been stuck for over a minute, or has stopped. It also fails if a client that works jobs hasn't started or has stopped | Unhealthy |
| `kopiqueue-completer` (since 1.0) | The result of a finished job has waited for over a minute to be stored. This happens when the database can be read but not written, for example after a failover to a read-only server | Unhealthy |
| `kopiqueue-notifier` | Notifications aren't connected. Jobs still run, because the client polls | Degraded |

- **While the client is stopping**, the producers check is degraded.
- **Paused queues don't make a check fail**, and neither does polling by design, such as on SQL Server. For clients that only insert jobs, only the database check can fail.
- **Set a timeout.** Without one, the database check can take as long as the driver's own timeouts.
- **The checks don't look at the schema version.** Use [`kopi validate`](Schema-Migrations#the-kopi-tool) for that.
- **Don't show exceptions on a public endpoint**, because they can include details such as the server's name. ASP.NET Core's default response doesn't show them.

**Be careful with liveness checks.** Restarting your app won't fix a database outage. These checks are usually better for readiness, which is why the example uses a `ready` tag. Your health endpoint has to filter by that tag for it to have any effect.

## Events

Subscribe to find out when the client finishes attempts, or when one of its queues pauses or resumes:

```csharp
using var events = client.Subscribe(KopiEventKind.JobCompleted, KopiEventKind.JobFailed);

await foreach (var e in events.Reader.ReadAllAsync(stoppingToken))
{
    logger.LogInformation("{Kind}: job {Id} ran for {Duration}", e.Kind, e.Job!.Id, e.Statistics!.RunDuration);
}
```

The events are `JobCompleted`, `JobFailed`, `JobCancelled`, `JobSnoozed`, `QueuePaused` and `QueueResumed`.

- **You only get events for jobs this client works**, and only after their results are saved. To see everything, subscribe on every client.
- **Queue events have no job:** `Job` and `Statistics` are `null`.
- **`JobFailed` includes jobs that will be retried.** Check `Job.State` to see what happens next.
- **Events can be dropped.** Each subscription holds up to 100 events by default. When it's full, new events are dropped and counted in `Dropped`. To hold more, use `KopiSubscriptionOptions`.
- **Dispose the subscription when you've finished with it.** It also ends when the client stops.

Use events to watch what's happening. If something *must* happen after a job, insert another job for it.

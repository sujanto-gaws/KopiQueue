This page maps Quartz.NET's features to KopiQueue's, and suggests how to move an app over.

## The main difference

Quartz.NET is a **scheduler**: you define jobs, and triggers that say when they run. KopiQueue is a **queue**: your code inserts jobs, each runs once (retried if it fails), and [periodic jobs](Periodic-Jobs) insert jobs on a schedule.

- **A one-off trigger** becomes a job inserted with a `ScheduledAt` time.
- **A repeating trigger** becomes a periodic job.
- **Clustering is built in.** Every client shares the database, and an elected leader inserts the periodic jobs, so each scheduled run is inserted once however many instances you run.

## Side by side

| Quartz.NET | KopiQueue |
|---|---|
| `IJob.Execute(IJobExecutionContext)` | `Worker<TArgs>.WorkAsync(Job<TArgs>, CancellationToken)` |
| `JobDataMap` | The job's args: a record, stored as JSON |
| `JobKey` | The kind, `[JobKind("...")]` |
| A trigger with `StartAt` and no repeat | `client.InsertAsync(args, new InsertOptions { ScheduledAt = ... })` |
| `WithCronSchedule(...)` | `PeriodicSchedule.Cron(...)`. See [cron expressions](#cron-expressions) |
| `WithSimpleSchedule(x => x.WithIntervalInMinutes(15).RepeatForever())` | `PeriodicSchedule.Every(TimeSpan.FromMinutes(15))` |
| `AddQuartz` and `AddQuartzHostedService` | `AddKopiQueue` |
| The ADO.NET job store, clustered | Built in, on PostgreSQL or SQL Server |
| `[DisallowConcurrentExecution]` | No equivalent. A [unique job](Unique-Jobs) can stop the next run being inserted while one is still running. See [below](#one-run-at-a-time) |
| `[PersistJobDataAfterExecution]` | No equivalent. Keep state in your own tables, or insert the next job with new args |
| Misfire instructions | A new leader inserts the latest missed run, not every one. See [When the leader changes](Periodic-Jobs#when-the-leader-changes) |
| Calendars | Return `null` from the periodic job's function to skip a run. See [Change or skip a scheduled job](Periodic-Jobs#change-or-skip-a-scheduled-job) |
| `JobExecutionException` with `RefireImmediately` | Throw any exception: the job is [retried](Errors-Retries-and-Cancellation#retries). `JobControl.Snooze(delay)` runs it again later without using an attempt |
| `IScheduler.Interrupt(jobKey)` | `client.JobCancelAsync(id)`, which cancels the worker's token |
| Job and trigger listeners | [Worker middleware](Middleware#around-attempts), [events](Observability#events) and an [error handler](Errors-Retries-and-Cancellation#handle-errors-in-one-place) |

## An example

A Quartz.NET job that runs every night:

<!-- example: skip: Quartz.NET's API -->
```csharp
public sealed class RebuildIndexJob(ISearchIndex index) : IJob
{
    public Task Execute(IJobExecutionContext context) =>
        index.RebuildAsync(context.MergedJobDataMap.GetString("Index")!, context.CancellationToken);
}
```

becomes an args record, a worker and a periodic job:

```csharp
[JobKind("rebuild_index")]
public sealed record RebuildIndexArgs(string Index) : IJobArgs;

public sealed class RebuildIndexWorker(ISearchIndex index) : Worker<RebuildIndexArgs>
{
    public override TimeSpan? Timeout(Job<RebuildIndexArgs> job) => TimeSpan.FromMinutes(30);

    public override Task WorkAsync(Job<RebuildIndexArgs> job, CancellationToken cancellationToken) =>
        index.RebuildAsync(job.Args.Index, cancellationToken);
}

builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 10)
    .AddWorker<RebuildIndexArgs, RebuildIndexWorker>()
    .AddPeriodicJob(PeriodicJob.Create(PeriodicSchedule.Cron("0 0 2 * * ?"), () => new RebuildIndexArgs("products"))));
```

## Behaviour to check

- **Failed jobs are retried.** Quartz.NET doesn't retry a job that throws, unless you ask it to. KopiQueue retries up to 25 times by default. To keep one attempt, set `MaxAttempts = 1` in the job's insert options, for example in the args type's `GetInsertOptions()`.
- **Timeouts.** Each attempt has a timeout, 1 minute by default. Long-running jobs need a longer one: set `JobTimeout`, or override `Timeout` in the worker, as above.
- **Time zones.** Periodic jobs run in UTC unless you pass a time zone: `PeriodicSchedule.Cron(expression, zone)`.
- **Add the same periodic jobs to every client that works jobs**, because any of them can become the leader.
- **Jobs can run more than once**, for example after a crash. [Make workers idempotent](Jobs-and-Workers#make-workers-idempotent).

### Cron expressions

KopiQueue reads cron expressions with six fields, seconds first, as Quartz.NET's are, and supports `?`, `L`, `W` and `#`. Check these differences:

- **Days of the week are numbered differently.** Quartz.NET counts 1 as Sunday, and KopiQueue counts 1 as Monday (0 and 7 are Sunday). So `6#3` is the third Friday in Quartz.NET, but the third Saturday in KopiQueue. **Use names such as `MON-FRI` and `FRI#3`**, which mean the same in both.
- **There's no year field.** A seventh field is an error.
- **Five fields** are also accepted, without seconds.

### One run at a time

To skip a periodic job's next run while the last one is still waiting or running, as `[DisallowConcurrentExecution]` does for a trigger, make it unique by state:

```csharp
var nightly = new PeriodicJob(
    PeriodicSchedule.Cron("0 0 2 * * ?"),
    () => new InsertRequest(new RebuildIndexArgs("products"), new InsertOptions
    {
        Unique = new UniqueOptions { ByState = [JobState.Available, JobState.Pending, JobState.Running, JobState.Retryable, JobState.Scheduled] },
    }));
```

The run is then skipped, rather than delayed until the last one finishes. This replaces the protection that stops each scheduled run being inserted twice when the leader changes, so a run can very rarely be inserted twice after the last one completes.

## Moving an app

1. **Add KopiQueue** and [create its tables](Schema-Migrations).
2. **For each job,** write its args and worker, and register the worker.
3. **For each trigger,** add a periodic job, or insert jobs with `ScheduledAt` where your code scheduled one-off triggers.
4. **Remove each Quartz.NET trigger when you add its replacement**, so the job doesn't run in both.
5. **Remove Quartz.NET** when it has no triggers left.

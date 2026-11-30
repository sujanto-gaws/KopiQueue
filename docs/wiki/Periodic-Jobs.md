The leader inserts periodic jobs on a schedule, so each scheduled job is inserted once however many instances you run. It then runs like any other job.

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 10)
    .AddWorker<RebuildIndexArgs, RebuildIndexWorker>()
    .AddPeriodicJob(PeriodicJob.Create(PeriodicSchedule.Cron("0 2 * * *"), () => new RebuildIndexArgs())));
```

**Add the same periodic jobs to every client that works jobs**, because any of them can become the leader. Clients that only insert jobs never lead.

## Schedules

```csharp
var every15Minutes = PeriodicSchedule.Every(TimeSpan.FromMinutes(15));
var dailyAt2Utc = PeriodicSchedule.Cron("0 2 * * *");
var weekdaysInSingapore = PeriodicSchedule.Cron("30 9 * * 1-5", TimeZoneInfo.FindSystemTimeZoneById("Asia/Singapore"));
var dailyInBerlin = PeriodicSchedule.Cron("CRON_TZ=Europe/Berlin @daily");
```

- **Intervals** are at least 1 second. They're counted from 1970-01-01 UTC, not from when the app starts. For example, every 15 minutes means :00, :15, :30 and :45.
- **Cron schedules** have five fields, or six with seconds first. Macros such as `@hourly` also work. The time zone is UTC unless you set one.
- **When the clocks go forward**, a job due during the skipped time runs once, at the change.
- **When the clocks go back**, a job due during the repeated hour runs once, unless its schedule runs more than once an hour.

## Change or skip a scheduled job

For more control, create the job with a function that returns the insert request. Return `null` to skip that run:

```csharp
var report = new PeriodicJob(
    PeriodicSchedule.Cron("0 6 * * *"),
    () => DateTime.UtcNow.Day == 1 ? null : new InsertRequest(new ReportArgs(), new InsertOptions { Queue = "reports" }))
{
    Id = "daily-report",
    RunOnStart = true,
};
```

- **The function runs on the leader**, each time the job is due. If it throws or returns invalid options, that run is skipped and the error is logged.
- **`RunOnStart` also inserts the job whenever a client becomes the leader**, not only when the app first starts. That extra job isn't unique unless you make it so.
- **`Id`** is an optional name, which you can use to remove the job later.

## When the leader changes

Each scheduled run is inserted at most once, even if the leader changes. Each one is a unique job, unless you set `Unique` in its options or in [insert middleware](Middleware). If you do, yours replaces that protection.

A new leader inserts the latest run if the old leader might have missed it. **It doesn't catch up on every run missed during a long outage**, so don't rely on an exact number of runs.

Periodic jobs have `"periodic": true` in their metadata.

## Change periodic jobs while running

Use `KopiClient.PeriodicJobs`. In a hosted app, get `KopiClient` from dependency injection:

```csharp
kopiClient.PeriodicJobs.Add(report);
kopiClient.PeriodicJobs.RemoveById("daily-report");
```

Make the same change on every client that works jobs. It isn't saved, so you need to make it again after a restart. Removing a periodic job doesn't affect jobs it has already inserted.

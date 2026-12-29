## Queues

A client works only the queues you give it. `maxWorkers` is the most jobs it runs at once from each queue:

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 50)
    .AddQueue("email", maxWorkers: 10)
    .AddWorker<SendEmailArgs, SendEmailWorker>());
```

- **The limit applies to each client.** Three instances with `maxWorkers: 10` can run 30 jobs at once.
- **A client needs a worker for every kind of job in its queues.** If it fetches a job without one, that attempt fails. To split kinds of jobs between apps, use different queues.
- **Within a queue**, jobs are fetched by priority, then scheduled time, then ID. They run at the same time, so they can finish in any order.
- **A client with no queues or workers** only inserts jobs.

## Use a configuration file

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql().AddWorker<SendEmailArgs, SendEmailWorker>())
    .BindConfiguration("KopiQueue");
```

```json
{
  "KopiQueue": {
    "Queues": {
      "default": { "MaxWorkers": 50 },
      "email": { "MaxWorkers": 10 }
    },
    "JobTimeout": "00:05:00"
  }
}
```

You can also change settings in code with `Configure`. **If a setting is in both, the configuration file wins.** The host won't start if a setting is invalid.

## Fetch settings for one queue

A queue can have its own `FetchPollInterval` and `FetchCooldown`. If you don't set one, the queue uses the client's. For example, this queue looks for jobs every 30 seconds when nothing wakes it:

```json
"reports": { "MaxWorkers": 2, "FetchPollInterval": "00:00:30" }
```

To do this in code, call `Configure` **after** `AddQueue`, because `AddQueue` replaces the queue's settings:

<!-- example: continues kq -->
```csharp
.AddQueue("reports", maxWorkers: 2)
.Configure(o => o.Queues["reports"].FetchPollInterval = TimeSpan.FromSeconds(30))
```

**Polling for pauses, resumes and cancels always uses the client's `FetchPollInterval`,** even for a queue with its own. After a resume, the queue looks for jobs straight away, unless its cooldown is still running.

## Settings

| Setting | Default | What it does |
|---|---|---|
| `Queues` | None | The queues to work, and how many jobs each can run at once (`MaxWorkers`, 1 to 10,000). Queues can also have [their own fetch settings](#fetch-settings-for-one-queue) |
| `ClientId` | Machine name, process ID and a random suffix | Names this client in its jobs and when it leads. At most 127 characters |
| `JobTimeout` | 1 minute | How long an attempt can run, unless its worker sets a timeout. At most 49 days, or `Timeout.InfiniteTimeSpan` for no timeout |
| `FetchPollInterval` | 1 second | How often to look for jobs when nothing wakes the client. At most 49 days |
| `FetchCooldown` | 100 ms | The shortest time between two fetches from a queue. At most 49 days |
| `FetchBatchMax` | 1,000 | The most jobs to take in one fetch |
| `NotificationMode` | `Auto` | `Auto` listens for notifications if the database supports them. `ListenNotify` requires them, and `PollOnly` never uses them |
| `CompleterMode` | `Batch` | How results are saved: `Batch` (fewest writes), `Async` (separately) or `Inline` (before starting another job; mainly for tests) |
| `SoftStopTimeout` | None | How long to wait for running jobs when stopping. By default, the client waits as long as the host allows. At most 49 days |
| `HardStopGrace` | 5 seconds | After cancelling running jobs, how long to wait for them to stop, and then for their results to be saved. At most 49 days |
| `SchedulerInterval` | 5 seconds | How often the leader makes due jobs available, give or take 10%. At most 45 days |
| `RedactErrors` (since 1.0) | `false` | Store and trace only an exception's type, unless the [error handler](Errors-Retries-and-Cancellation) gives a text |
| `RescueStuckJobsAfter` | `JobTimeout` + 1 hour | When a running job counts as [stuck](Errors-Retries-and-Cancellation#stuck-jobs). 1 hour if `JobTimeout` is infinite |
| `CompletedJobRetention` | 24 hours | How long to keep completed jobs. `null` keeps them forever |
| `CancelledJobRetention` | 24 hours | The same, for cancelled jobs |
| `DiscardedJobRetention` | 7 days | The same, for discarded jobs |
| `QueueRetention` | 24 hours | How long to keep the details of a queue that no client works. At least 5 minutes; `null` keeps them forever |
| `ElectInterval` | 5 seconds | How often clients try to become the leader, and the leader renews its lease. At most 37 days |
| `LeaderTtl` | 15 seconds | How long the leader's lease lasts. At least twice `ElectInterval`, and at most 74 days |
| `UniqueArgsEncoding` | `GoCompatible` | How args are written into unique keys. Changing it changes the keys, so new jobs won't match existing ones |
| `MigrateOnStartup` | `false` | Whether to [update the schema](Schema-Migrations#when-the-app-starts) when the host starts |

- **These are the settings for hosted apps.** If you create a client yourself, `KopiClientOptions` has the same ones, except `MigrateOnStartup`.
- **The retentions and `RescueStuckJobsAfter` have a limit that depends on the database:** 24,855 days (about 68 years) on SQL Server, and 2,191,500 days (6,000 years) on PostgreSQL. A longer value stops a client that works jobs from starting.
- **The poll interval and cooldown are the client's,** unless a queue [has its own](#fetch-settings-for-one-queue).
- **One queue on one client starts at most `FetchBatchMax` jobs per `FetchCooldown`:** 10,000 a second with the defaults, and only if `MaxWorkers` is at least `FetchBatchMax`. For more, raise `FetchBatchMax` and `MaxWorkers` together, or shorten the queue's `FetchCooldown`, or run more clients. In the [PostgreSQL benchmarks](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/postgres-m7.md#throughput-nfr-perf-03), one client worked about 9,900 no-op jobs a second with the defaults, and about 19,000 with `FetchCooldown` at 50 ms and 2,000 workers.
- **Schema and table prefix** are driver options. See the page for [your database](Home#start-here).
- **Use the same leader settings on every client**, such as retention and scheduling. The current leader's settings apply, and any client that works jobs can become the leader.

## Pause and resume a queue

```csharp
await client.QueuePauseAsync("email");
await client.QueueResumeAsync("email");
```

- **This affects every client**, and the pause is saved in the database. Running jobs finish.
- **Use `"*"` for every queue.**
- **To pause only this client**, pass `new QueuePauseOptions { LocalOnly = true }`. Resume it the same way. A local resume doesn't undo a pause on every client, or the other way round.
- **A queue that doesn't exist throws `KopiNotFoundException`.** Clients create a queue's details when they start working it.
- **If nobody works a queue for `QueueRetention`, its details are deleted, including its pause.** Its jobs are kept.

> **Pausing isn't an exact cutoff.** A fetch that has already started can still take one batch of jobs on each client. That can include jobs inserted after the pause, and those jobs will run. This applies to local pauses too.

On PostgreSQL, other clients get a notification. Without notifications, including always on SQL Server, a pause or resume reaches them within `FetchPollInterval` plus the time of their polling reads before and after it. It can take longer if the database is slow or a read fails.

## Queue details

```csharp
QueueRow? email = await client.QueueGetAsync("email");
QueueListResult page = await client.QueueListAsync(new QueueListParams { Limit = 50 });
await client.QueueUpdateAsync("email", new JsonObject { ["owner"] = "messaging" });
```

`QueueListAsync` returns queues by name. For the next page, pass `NextCursor` as `After`. It's `null` on the last page. `QueueUpdateAsync` replaces all of the queue's metadata.

## Shutdown

In a hosted app, the client stops with the host:

1. It stops fetching jobs.
2. It waits for running jobs to finish, for as long as `SoftStopTimeout` and the host's shutdown timeout allow.
3. It cancels the tokens of any jobs still running, then gives them `HardStopGrace` to stop. That's one grace period, however many queues there are.
4. It saves the results.

If one of these steps fails, the client logs the error and continues with the rest. For example, a callback that a worker registered on its cancellation token might throw. `StopAsync` then throws the error, or an `AggregateException` if several steps failed. In a hosted app, the host stops its other services first, then throws the error. If you see an error like this, check the log, because some results might not have been saved. Those jobs are treated as [stuck jobs](Errors-Retries-and-Cancellation#stuck-jobs).

If your jobs need longer to finish, increase the host's shutdown timeout too:

```csharp
builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromMinutes(2));
```

Jobs that ignore their token might still be marked as running when the process ends. They're treated as [stuck jobs](Errors-Retries-and-Cancellation#stuck-jobs).

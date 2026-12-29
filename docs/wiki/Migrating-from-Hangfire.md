This page maps Hangfire's features to KopiQueue's, and suggests how to move an app over. It covers Hangfire's open-source features.

## The main difference

Hangfire stores a **method call**: the type, the method and its arguments, taken from an expression such as `() => emails.Send(to)`. KopiQueue stores a **job**: a kind name and its args as JSON. A worker class does the work.

So moving to KopiQueue means writing an args record and a worker for each kind of background call. In return:

- **Renaming or moving a class doesn't break queued jobs.** Only the kind name, `[JobKind("...")]`, is stored.
- **Jobs can be inserted in your own transaction**, so a job exists only if your data commits. See [Inserting jobs](Inserting-Jobs#in-your-own-transaction).
- **Jobs are typed.** The worker gets its args as a record, and its services from dependency injection.

## Side by side

| Hangfire | KopiQueue |
|---|---|
| `BackgroundJob.Enqueue(() => ...)` | `client.InsertAsync(new MyArgs(...))` |
| `BackgroundJob.Schedule(() => ..., delay)` | `InsertAsync` with `new InsertOptions { ScheduledAt = ... }` |
| `RecurringJob.AddOrUpdate("id", () => ..., cron)` | A [periodic job](Periodic-Jobs) with `PeriodicSchedule.Cron(cron)` |
| `RecurringJob.RemoveIfExists("id")` | `client.PeriodicJobs.RemoveById("id")` |
| `BackgroundJob.ContinueJobWith(id, ...)` | No equivalent. Insert the next job at the end of the worker |
| `BackgroundJob.Delete(id)` | `client.JobCancelAsync(id)` or `JobDeleteAsync(id)`. See [Managing jobs](Managing-Jobs) |
| `BackgroundJob.Requeue(id)` | `client.JobRetryAsync(id)` |
| `[Queue("critical")]` | `InsertOptions.Queue`, or the args type's `GetInsertOptions()` |
| `BackgroundJobServerOptions.WorkerCount` and `Queues` | `AddQueue("name", maxWorkers: n)` for each queue. The limit is per queue, not per server |
| `[AutomaticRetry(Attempts = n)]` | `InsertOptions.MaxAttempts`, 25 by default |
| `[AutomaticRetry(Attempts = 0)]` | `MaxAttempts = 1` |
| `[DisableConcurrentExecution]` | No equivalent. A [unique job](Unique-Jobs) can stop a second job being inserted while one exists |
| A `CancellationToken` parameter | The `cancellationToken` of `WorkAsync`. It's also cancelled by a timeout or `JobCancelAsync` |
| Server and client filters | [Worker and insert middleware](Middleware), and an [error handler](Errors-Retries-and-Cancellation#handle-errors-in-one-place) |
| The dashboard | No dashboard yet. Use the [admin API](Managing-Jobs), [metrics, traces and events](Observability), and [health checks](Observability#health-checks) |
| Job storage | Your PostgreSQL or SQL Server database, in KopiQueue's own tables |

## An example

A Hangfire call like this:

<!-- example: skip: Hangfire's API -->
```csharp
BackgroundJob.Enqueue<IEmailSender>(sender => sender.SendWelcome(user.Email));
```

becomes an args record and a worker:

```csharp
[JobKind("send_welcome")]
public sealed record SendWelcomeArgs(string Email) : IJobArgs;

public sealed class SendWelcomeWorker(IEmailSender sender) : Worker<SendWelcomeArgs>
{
    public override Task WorkAsync(Job<SendWelcomeArgs> job, CancellationToken cancellationToken) =>
        sender.SendWelcome(job.Args.Email);
}
```

Register the worker, and insert the job:

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 20)
    .AddWorker<SendWelcomeArgs, SendWelcomeWorker>());

await kopiClient.InsertAsync(new SendWelcomeArgs(user.Email));
```

See [Jobs and workers](Jobs-and-Workers) for more.

## Behaviour to check

- **Retries.** KopiQueue retries a job up to 25 times by default, with waits of about *n*⁴ seconds, for about three weeks in all. Hangfire's default is 10 attempts. Set `MaxAttempts` to keep the number you had. See [Retries](Errors-Retries-and-Cancellation#retries).
- **A job that runs out of attempts** is `Discarded`, which is like Hangfire's `Failed` state. The leader deletes discarded jobs after 7 days by default, and completed ones after 24 hours. See [Settings](Queues-and-Configuration#settings).
- **Timeouts.** Each attempt has a timeout, 1 minute by default. Set a longer one with `JobTimeout`, or for one worker by overriding `Timeout`.
- **Cron schedules** have five fields, or six with seconds first, so most of Hangfire's carry over unchanged. Periodic jobs run in UTC unless you pass a time zone: `PeriodicSchedule.Cron("0 9 * * *", zone)`. `Cron.Daily()` and the other helpers become expressions or macros such as `@daily`.
- **Continuations.** To run one job after another, insert the second job at the end of the first one's worker. If the first job might run twice, make the second one a [unique job](Unique-Jobs).
- **Jobs can run more than once**, as in Hangfire. [Make workers idempotent](Jobs-and-Workers#make-workers-idempotent).

## Moving an app

You can move one kind of job at a time, with Hangfire and KopiQueue running in the same app.

1. **Add KopiQueue** and [create its tables](Schema-Migrations).
2. **For each kind of job,** write its args and worker, register the worker, and change the code that enqueues it to insert a KopiQueue job instead.
3. **Keep the Hangfire server running** until it has finished the jobs already in its queues, including scheduled jobs and retries.
4. **Move each recurring job at once:** remove it from Hangfire when you add it as a KopiQueue periodic job, so it doesn't run in both.
5. **Remove Hangfire** when its queues are empty.

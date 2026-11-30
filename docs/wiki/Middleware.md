Middleware runs your code around every insert or every attempt. The first one you add is the outermost. Each one is shared by the whole client, so **it must be thread-safe**.

## Around inserts

Insert middleware can change jobs before they're stored. This example adds the current tenant to each job's metadata:

```csharp
public sealed class TenantInsertMiddleware(ITenantAccessor tenants) : IJobInsertMiddleware
{
    public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
    {
        foreach (var job in context.Jobs)
        {
            job.Metadata["tenant"] = tenants.Current;
        }

        return next(cancellationToken);
    }
}
```

Register it with `kq.AddInsertMiddleware<TenantInsertMiddleware>()`.

- **It runs once per insert call**, with every job in that call.
- **You can change** each job's queue, priority, schedule, maximum attempts, tags, metadata and unique options, but not its args or kind. KopiQueue validates the jobs after your changes.
- **Always call `next`.** Otherwise nothing is inserted, and the call throws `InvalidOperationException`. To reject an insert, throw your own exception.
- **`context.Results`** has the stored jobs after `next` returns. It's always `null` for `InsertManyFastAsync`.

**It also runs for [periodic jobs](Periodic-Jobs)**, with `context.IsPeriodic` set. They're inserted in the background on the leader, so there's no current request or user. If your middleware fails before the insert, the whole batch is tried again a few seconds later. Until that's fixed, it holds up every periodic job in the batch.

## Around attempts

Worker middleware runs around each attempt. This example adds the job's details to every log message written during the attempt:

```csharp
public sealed class LoggingScopeMiddleware(ILogger<LoggingScopeMiddleware> logger) : IWorkerMiddleware
{
    public async Task InvokeAsync(JobContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
    {
        using (logger.BeginScope(new Dictionary<string, object> { ["JobId"] = context.Job.Id, ["JobKind"] = context.Job.Kind }))
        {
            await next(cancellationToken);
        }
    }
}
```

Register it with `kq.AddWorkerMiddleware<LoggingScopeMiddleware>()`.

- **`context` has** the job, its args, the worker's type and the attempt's services. Get scoped services from `context.Services`, not the constructor.
- **It counts towards the job's timeout.**
- **An exception from middleware** is treated as if the worker threw it. That includes `JobControl.Cancel` and `JobControl.Snooze`, so rethrow them if you catch every exception.
- **If you don't call `next`**, the worker doesn't run. If your middleware then returns normally, the job is completed.
- **It doesn't run** if the attempt fails during setup. That happens when the kind has no worker, the args can't be read or the worker can't be created. To handle those failures, use an [error handler](Errors-Retries-and-Cancellation#handle-errors-in-one-place).

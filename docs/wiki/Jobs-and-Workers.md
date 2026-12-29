A job has two parts: its **args**, which hold its data, and a **worker**, which does the work.

## Define the args

```csharp
[JobKind("send_email")]
public sealed record SendEmailArgs(string To, string Template) : IJobArgs;
```

- **Args are stored as JSON**, using `System.Text.Json` with its web defaults (camel-case names). Keep them small: store an ID rather than a whole entity.
- **The kind must stay the same** once jobs of that kind exist. It's 1 to 127 characters. Choose a name that doesn't depend on the type's name, so you can rename the type later.
- **Stored jobs outlive deployments.** When you change the args type, make sure it can still read the JSON of jobs already in the queue. For example, give new properties a default value.

### Default insert options

An args type can provide its own insert options:

```csharp
[JobKind("sync_customer")]
public sealed record SyncCustomerArgs(long CustomerId) : IJobArgsWithInsertOptions
{
    public InsertOptions GetInsertOptions() => new() { Queue = "sync", MaxAttempts = 5 };
}
```

Each option is chosen separately: first the one passed to the insert, then the args type's, then KopiQueue's default. Tags, metadata and unique options are replaced as a whole, not merged.

## Write the worker

```csharp
public sealed class SendEmailWorker(IEmailSender sender) : Worker<SendEmailArgs>
{
    public override TimeSpan? Timeout(Job<SendEmailArgs> job) => TimeSpan.FromSeconds(30);

    public override Task WorkAsync(Job<SendEmailArgs> job, CancellationToken cancellationToken) =>
        sender.SendAsync(job.Args.To, job.Args.Template, cancellationToken);
}
```

Register it with the client:

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 50)
    .AddWorker<SendEmailArgs, SendEmailWorker>());
```

- **Each job gets its own worker** in a new dependency injection scope, so a worker can use scoped services such as a `DbContext`.
- **A worker registered as an instance is shared** by every job of its kind, so it must be thread-safe. Register one with `AddWorker(new MyWorker())`.
- **`Job<TArgs>` has the args and the job's details**, such as `Id`, `Attempt`, `MaxAttempts`, `Queue`, `Tags`, `Metadata` and `Errors`. `Row` is the whole stored job.

## How a job ends

| In the worker | What happens to the job |
|---|---|
| `WorkAsync` returns | It's completed |
| `WorkAsync` throws | It's retried later, or discarded if that was its last attempt |
| `throw JobControl.Cancel("reason")` | It's cancelled for good |
| `throw JobControl.Snooze(delay)` | It runs again after the delay, without using up an attempt |

See [Errors, retries and cancellation](Errors-Retries-and-Cancellation) for the details.

## Use the cancellation token

Pass the token to every asynchronous call. It's cancelled when:

- the job times out, which is after 1 minute by default
- someone [cancels the job](Errors-Retries-and-Cancellation#cancel-a-job-from-outside)
- the app is shutting down and has [stopped waiting for running jobs](Queues-and-Configuration#shutdown)

.NET can't stop a worker that ignores its token, so it keeps running.

If you register a callback on the token, make sure it doesn't throw. If it throws:

- **When someone cancels the job,** the client logs the error and the cancel still works. The token is cancelled, and its other callbacks run.
- **When the job times out,** the client logs the error, and the job times out as usual.
- **When the client cancels jobs to stop,** `StopAsync` finishes stopping and then [throws the error](Queues-and-Configuration#shutdown).

## Make workers idempotent

KopiQueue delivers each job at least once ([the delivery guarantee](Job-Lifecycle-and-Delivery#the-delivery-guarantee) says exactly what that means). Two clients never fetch the same available job, but a job can still run more than once, and two attempts can run at the same time:

| What happens | Result |
|---|---|
| The worker throws or times out after doing part of its work | The next attempt does that part again |
| The process crashes or is killed after the work is done but before the result is saved | The job is [rescued](Errors-Retries-and-Cancellation#stuck-jobs) and runs again |
| A job runs for longer than the rescue time, or ignores its cancellation token after a timeout or a shutdown | It's rescued while the first attempt is still running, so **two attempts overlap** |
| The database refuses a job's result | The job is rescued and runs again, although it finished |

Write workers so that running a job twice, even at the same time, has the same effect as running it once:

- **In your own database,** record that the work is done in the same transaction as the work, and let a unique constraint refuse the second time.
- **For other services,** send an idempotency key that stays the same on every attempt, such as the job's `Id`.
- **Stop when the cancellation token is cancelled.** A worker that keeps going after a timeout is the usual cause of overlapping attempts.

For example, a worker that charges a card:

```csharp
public sealed class ChargeWorker(NpgsqlDataSource db, IPaymentGateway gateway) : Worker<ChargeArgs>
{
    public override async Task WorkAsync(Job<ChargeArgs> job, CancellationToken cancellationToken)
    {
        // The same key on every attempt of this job, so the gateway charges the card once.
        var receipt = await gateway.ChargeAsync(job.Args.OrderId, job.Args.Amount, idempotencyKey: $"charge-{job.Id}", cancellationToken);

        // order_id is unique. A second or overlapping attempt changes nothing.
        await using var command = db.CreateCommand(
            "INSERT INTO payments (order_id, receipt) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING");
        command.Parameters.AddWithValue(job.Args.OrderId);
        command.Parameters.AddWithValue(receipt);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
```

`IPaymentGateway` stands for your own code. The key uses the job's `Id`, not the attempt number, because it has to be the same on every attempt.

A [unique job](Unique-Jobs) is a different tool: it stops a second job being *inserted*. It doesn't stop one job running twice.

## Insert jobs from a worker

In a hosted app, a worker can take `IKopiClient` in its constructor:

```csharp
public sealed class ImportWorker(IKopiClient client) : Worker<ImportArgs>
{
    public override async Task WorkAsync(Job<ImportArgs> job, CancellationToken cancellationToken) =>
        await client.InsertAsync(new SendEmailArgs(job.Args.NotifyEmail, "import-done"), cancellationToken: cancellationToken);
}
```

If this job runs twice, it inserts two emails. A [unique job](Unique-Jobs) can help prevent that.

## Trimming and Native AOT

By default, args are serialised with reflection. For trimmed and Native AOT apps, list every args type in a `JsonSerializerContext`:

```csharp
[JsonSerializable(typeof(SendEmailArgs))]
[JsonSerializable(typeof(SyncCustomerArgs))]
public sealed partial class JobsJsonContext : JsonSerializerContext;
```

Then tell KopiQueue to use it:

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .UseJsonContext(JobsJsonContext.Default)
    .AddQueue("default", maxWorkers: 50)
    .AddWorker<SendEmailArgs, SendEmailWorker>());
```

A client that works jobs won't start if a worker's args type is missing from the context. Register workers with `AddWorker<TArgs, TWorker>()`, because `AddWorker<TWorker>()` uses reflection to find the args type.

KopiQueue's libraries are trim- and AOT-compatible. On every change, CI publishes an app with Native AOT on .NET 10 and 11, for each database, and runs it: workers, middleware, periodic jobs, health checks, OpenTelemetry, every way of inserting and the admin API.

- **PostgreSQL:** the publish has no trim or AOT warnings.
- **SQL Server:** Microsoft.Data.SqlClient reports trim and AOT warnings about its own code, which KopiQueue can't remove. The app still works, but SqlClient doesn't support Native AOT officially, so test the features you use. SqlClient also needs globalization, so don't set `InvariantGlobalization`.
- **Not covered:** `KopiQueue.EntityFrameworkCore`, because EF Core's own Native AOT support is experimental.

## Without a host

You can also create and start a client yourself:

```csharp
var workers = new WorkerRegistry().Add<HelloArgs, HelloWorker>();
var client = new KopiClient(new NpgsqlDriver(dataSource), new KopiClientOptions
{
    Queues = new Dictionary<string, QueueOptions> { ["default"] = new() { MaxWorkers = 10 } },
    Workers = workers,
});

await client.StartAsync();
// ...
await client.StopAsync();
```

- **Call `StopAsync` before the process exits.** A stopped client can't be started again. If part of stopping fails, `StopAsync` finishes the rest and then [throws the error](Queues-and-Configuration#shutdown).
- **To give workers services**, set `KopiClientOptions.Services`. Without it, workers are created with their public constructor, or registered as instances.
- **To only insert jobs**, leave out `Queues` and `Workers`. That client doesn't need starting or stopping.

A unique job is only inserted if no other job already holds its key. Otherwise, the insert returns the existing job.

```csharp
var result = await client.InsertAsync(
    new SyncCustomerArgs(42),
    new InsertOptions { Unique = new UniqueOptions { ByArgs = true } });

if (result.UniqueSkippedAsDuplicate)
{
    Console.WriteLine($"Job {result.Job.Id} already exists");
}
```

The database enforces this, so it also works when several processes insert the same job at the same time.

## What makes a job unique

The key is made from the job's kind and the options you set:

| Option | Effect |
|---|---|
| `ByArgs` | Adds the args to the key |
| `ByPeriod` | Adds a time window to the key, such as one hour |
| `ByQueue` | Adds the queue to the key |
| `ExcludeKind` | Leaves out the kind, so jobs of different kinds can be duplicates. Needs at least one of the three options above |
| `ByState` | Sets which states hold the key. It isn't part of the key |

**With no options set, the job isn't unique.** To allow only one job of a kind, whatever its args, set only `ByState`.

### Use only some of the args

By default, `ByArgs` uses every top-level property. To choose which ones count, mark them with `[UniqueKey]`:

<!-- example: separate -->
```csharp
[JobKind("sync_customer")]
public sealed record SyncCustomerArgs([property: UniqueKey] long CustomerId, string RequestedBy) : IJobArgs;
```

### Time windows

`ByPeriod` windows are fixed, and don't start at the first insert. Each one starts at a multiple of the period since 1970-01-01 UTC. With a one-hour period, jobs inserted at 09:59 and 10:01 are in different windows, so both are inserted. The time comes from the inserting client's clock.

A window only separates keys. Within a window, a job still holds its key only while it's in one of the `ByState` states and hasn't been deleted.

## How long a job holds its key

By default, a job holds its key in every state except `Cancelled` and `Discarded`. **That includes completed jobs.** They hold it until the leader deletes them, which is after 24 hours by default (`CompletedJobRetention`). If that's set to `null`, they hold it until you delete them.

To allow a new job as soon as the last one completes, leave out `Completed`:

```csharp
var unique = new UniqueOptions
{
    ByArgs = true,
    ByState = [JobState.Available, JobState.Pending, JobState.Running, JobState.Retryable, JobState.Scheduled],
};
```

- `Available`, `Pending`, `Running` and `Scheduled` are always required.
- **Leaving out `Retryable` can discard jobs.** A duplicate can then be inserted while the first job waits to be retried. If the duplicate still holds the key when the retry is due, the first job is discarded.

## Limits

- **`InsertManyFastAsync` doesn't support unique jobs.** Use `InsertManyAsync` instead.
- **Inserting in a transaction can make others wait.** If two transactions insert the same key, the second waits for the first to commit or roll back. Keep these transactions short.
- **Retrying a finished job can fail.** `JobRetryAsync` throws `InvalidOperationException` if another job now holds the key.

On PostgreSQL, KopiQueue is designed to create the same keys as River, so both can detect each other's duplicates. See [PostgreSQL](PostgreSQL#river-compatibility).

Use `IKopiClient` to find and change jobs. Any client can do this, including one that only inserts jobs.

> **KopiQueue doesn't check who's calling these methods.** If you add them to an API or admin page, control who can use it. Job args, metadata and errors can contain sensitive data.

## Find jobs

```csharp
JobRow? job = await client.JobGetAsync(jobId);
```

`JobGetAsync` returns `null` if the job doesn't exist. Finished jobs are [deleted after a while](Errors-Retries-and-Cancellation#job-states).

To search, set the filters you need. A job has to match all of them:

```csharp
string? cursor = null;
do
{
    var page = await client.JobListAsync(new JobListParams
    {
        Kinds = ["send_email"],
        States = [JobState.Discarded],
        MetadataContains = new JsonObject { ["tenant"] = "acme" },
        Limit = 100,
        After = cursor,
    });

    foreach (var job in page.Jobs)
    {
        Console.WriteLine($"{job.Id}: {job.Errors.LastOrDefault()?.Error}");
    }

    cursor = page.NextCursor;
}
while (cursor is not null);
```

- **The filters are** `Ids`, `Kinds`, `Queues`, `States`, `Priorities` and `MetadataContains`. A `null` filter matches every job, and **an empty list matches none**.
- **`Limit`** is 1 to 10,000, and 100 by default.
- **Jobs are sorted by ID** unless you set `OrderBy` or `Descending`. Use the same filters and sort order for every page.
- **Sort by ID to never see a job twice.** If you sort by a time that changes between pages, a job can appear twice or not at all.

## Retry a job

```csharp
await client.JobRetryAsync(jobId);
```

This makes a scheduled, retryable or finished job available now. It keeps its attempt count and errors, and gets one more attempt if it had none left. Available, pending and running jobs don't change.

If the job is unique and another job holds its key, this throws `InvalidOperationException`. If you passed a transaction on PostgreSQL, that transaction is aborted and you have to roll it back.

## Cancel a job

```csharp
await client.JobCancelAsync(jobId);
```

A running job might not stop straight away. See [Cancel a job from outside](Errors-Retries-and-Cancellation#cancel-a-job-from-outside).

## Delete jobs

```csharp
JobRow? deleted = await client.JobDeleteAsync(jobId);
```

This returns the deleted job, or `null` if it doesn't exist. **You can't delete a running job:** it throws `KopiQueueJobRunningException`. Cancel the job first, and delete it once it has stopped.

To delete several jobs:

```csharp
IReadOnlyList<JobRow> batch;
do
{
    batch = await client.JobDeleteManyAsync(new JobDeleteManyParams
    {
        Queues = ["reports"],
        States = [JobState.Discarded],
    });
}
while (batch.Count > 0);
```

- **Each call deletes up to `Limit` jobs**, which is 1,000 by default and 10,000 at most.
- **Running jobs are never deleted.** Including `Running` in `States` throws `ArgumentException`.
- **Jobs that are locked at that moment are skipped.** An empty result can therefore mean that the remaining jobs are locked. Check with `JobListAsync` if you need to be sure.

### Delete every job

Without a filter, `JobDeleteManyAsync` throws `ArgumentException`, so a forgotten filter can't delete everything. An empty `MetadataContains` doesn't count as a filter. To match every job, set `AllJobs`:

```csharp
await client.JobDeleteManyAsync(new JobDeleteManyParams { AllJobs = true });
```

**This permanently deletes jobs of every kind and in every queue, including ones waiting to run.** As above, it keeps running jobs, skips locked ones and deletes up to `Limit` jobs per call. If you also set filters, they still apply.

## Use your own transaction

The methods that retry, cancel or delete jobs can use your transaction, as can those that pause, resume or update queues. The change happens only if you commit:

```csharp
await client.JobCancelAsync(jobId, transaction);
```

Pausing or resuming a queue in your transaction always affects every client.

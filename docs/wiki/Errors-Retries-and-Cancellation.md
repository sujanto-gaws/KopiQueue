## Job states

| State | Meaning |
|---|---|
| `Available` | Ready to run |
| `Scheduled` | Waiting for its time, including after a snooze |
| `Running` | A client has taken it |
| `Retryable` | An attempt failed, and it's waiting to be retried |
| `Completed` | Finished successfully |
| `Cancelled` | Stopped for good |
| `Discarded` | Won't be retried, usually because its last attempt failed |
| `Pending` | On hold. KopiQueue doesn't put jobs in this state itself |

`Completed`, `Cancelled` and `Discarded` jobs are finished. The leader deletes them after a while: by default, after 24 hours, 24 hours and 7 days. You can [change these times](Queues-and-Configuration#settings).

[Job lifecycle and delivery guarantee](Job-Lifecycle-and-Delivery) shows how a job moves between these states, and who moves it.

## Retries

When a worker throws, its job is retried until it runs out of attempts (25 by default). With the default policy, the wait is about *n*⁴ seconds, where *n* is the number of errors so far. It varies by up to 10% either way, and is never more than 24 hours.

| Error | Wait before retrying, about |
|---|---|
| 1st | 1 second |
| 2nd | 16 seconds |
| 3rd | 81 seconds |
| 5th | 10 minutes |
| 10th | 2.8 hours |

A job that keeps failing is retried for about three weeks, and then discarded. Snoozes don't count as errors.

### Change the wait for one worker

```csharp
public sealed class PaymentWorker : Worker<PaymentArgs>
{
    public override TimeSpan? NextRetry(Job<PaymentArgs> job) => TimeSpan.FromMinutes(job.Attempt);

    public override Task WorkAsync(Job<PaymentArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
}
```

Return `null` to use the client's policy.

### Change the wait for every worker

Write a retry policy, and register it with `UseRetryPolicy`:

```csharp
public sealed class FixedRetryPolicy : IRetryPolicy
{
    public DateTimeOffset NextRetry(JobRow job, DateTimeOffset now) => now + TimeSpan.FromMinutes(5);
}
```

If the policy throws or returns a time in the past, KopiQueue uses the default policy instead.

## Stop or delay a job from its worker

```csharp
throw JobControl.Cancel("The customer was deleted");
```

`Cancel` stops the job for good, even if it has attempts left, and adds the reason to the job's errors.

```csharp
throw JobControl.Snooze(TimeSpan.FromMinutes(5));
```

`Snooze` runs the job again after the delay. It doesn't use up an attempt or record an error. The `snoozes` value in the job's metadata counts its snoozes.

Both also work from helper methods, and when another exception wraps them. A `catch (Exception)` in your worker will catch them too, so rethrow them there.

## Timeouts

An attempt can run for 1 minute by default. When it times out, its cancellation token is cancelled, and the attempt fails.

- **For every job:** change `JobTimeout`.
- **For one kind of job:** override `Timeout` in its worker.
- **Longest timeout:** for no timeout, use `Timeout.InfiniteTimeSpan`. Otherwise:
  - **`JobTimeout`:** 49 days. With a longer one, hosted apps and clients that work jobs don't start.
  - **A worker's `Timeout`:** about 49.7 days. With a longer one, each attempt fails with an error before the worker runs.
- **For no limit:** use `System.Threading.Timeout.InfiniteTimeSpan`. These jobs are never rescued for running too long. If their process crashes, they stay `Running`, and [nothing ends them](#when-a-job-stays-running). Prefer a long timeout to none.

## Stuck jobs

If a process crashes, its jobs stay `Running`. The leader rescues jobs that have been running for too long. It retries them, or discards them if they have no attempts left.

- **By default, this happens after `JobTimeout` plus 1 hour.** `RescueStuckJobsAfter` changes that, and must be longer than `JobTimeout`.
- **Workers with a longer timeout** always get at least that long.
- **A rescued job's first attempt might still be running.** The rescuer only knows how long ago the attempt started. It can't tell a crashed process from a slow worker. That's one reason to [make workers idempotent](Jobs-and-Workers#make-workers-idempotent).
- **The stuck attempt counts as a failed one.** The job gets an error that says it was rescued.

### What a rescue leads to

| The job | What happens |
|---|---|
| Has attempts left | It's retried, after the usual [wait](#retries) |
| Has no attempts left | It's `Discarded` |
| Has no timeout (`Timeout.InfiniteTimeSpan`) | It's never rescued, and stays `Running` |
| Is still running on its first client | The retry overlaps with it |
| Had already done its work | The retry does the work again, unless the worker is idempotent |

### When a job stays running

A job can be `Running` in the database while no client is running it:

- **Its process crashed or was killed.** A database outage alone doesn't cause this: the client keeps the result and writes it when the database is back.
- **Its result couldn't be stored.** The app was stopped before the result was written, or the database refused that one result. The client logs events 2201 and 2206 for these, and counts them in [`kopi.completions.abandoned`](Observability#metrics). Event 2206 has the job's ID and how it ended.

What to do:

1. **Wait for the rescue.** It happens `RescueStuckJobsAfter` after the attempt started (by default `JobTimeout` plus 1 hour), or after the worker's own timeout if that's longer. A leader has to be running.
2. **Find the jobs** with [`JobListAsync`](Managing-Jobs#find-jobs) and `States = [JobState.Running]`. Each job's `AttemptedAt` says when its attempt started, and `AttemptedBy` which clients ran it.
3. **After the rescue, check the job.** If it was `Discarded` although its work was done, you can leave it. To run it again, use [`JobRetryAsync`](Managing-Jobs#retry-a-job).
4. **To get them rescued sooner next time,** lower `RescueStuckJobsAfter`. Keep it well above your longest job, because a job that's rescued while it still runs is run twice at once.

**A job with no timeout is the exception: nothing ends it.** `JobRetryAsync` doesn't change a running job, `JobDeleteAsync` refuses one, and `JobCancelAsync` only asks the client that's running it to stop. KopiQueue has no method that takes a running job away from a client that's gone. If you need jobs with no time limit, give them a very long timeout instead, so that they're rescued in the end.

## Cancel a job from outside

```csharp
await client.JobCancelAsync(jobId);
```

| When you cancel it | What happens |
|---|---|
| It hasn't started | It's cancelled straight away and never runs |
| It's running | Its worker's cancellation token is cancelled, on whichever client is running it |
| It's finished | Nothing changes |

For a running job, the result depends on what its worker does next:

- **If it throws**, the job is cancelled for good, even if it has attempts left.
- **If it returns**, the job is completed.
- **If it ignores the token**, it keeps running until it finishes or is rescued.

If the attempt ends before the request reaches it, the job keeps that result. The exception is a job that was about to be retried or snoozed, which is cancelled instead.

On PostgreSQL, the client running the job gets a notification. Without notifications, including always on SQL Server, the request arrives within the client's `FetchPollInterval` (not the queue's own) plus the time of the polling reads before and after it. It can take longer if:

- the database is slow or a read fails
- the client hasn't started the job yet
- on SQL Server, another transaction has the job's row locked

## Handle errors in one place

An error handler is called once for each failed attempt, and can cancel the job instead of letting it be retried:

```csharp
public sealed class PermanentFailureHandler(ILogger<PermanentFailureHandler> logger) : IJobErrorHandler
{
    public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
    {
        logger.LogWarning(context.Exception, "Job {JobId} failed", context.Job.Id);
        return ValueTask.FromResult(context.Exception is ArgumentException ? new JobErrorResult { Cancel = true } : null);
    }
}
```

Register it with `kq.UseErrorHandler<PermanentFailureHandler>()`.

- **It must be thread-safe**, because every job shares it. Keep it quick, because the job keeps its worker slot until the handler returns.
- **Return `null` to keep the usual result.** That's also what happens if the handler throws.
- **`context.Source` says where the error came from:** the worker, a timeout, or setup (for example, when a kind has no worker).
- **It isn't called** for snoozes, cancels or attempts interrupted by a shutdown.

## What's stored

Each error is saved with the job: its time, its attempt number, the exception's message and, usually, its stack trace (the exception's `ToString()`). Anyone who can read the job table can read its errors.

- **Messages are cut to 2,000 characters, and stack traces to 8,000.** A cut one ends with `[truncated]`. A trace keeps its start, which has the exception and the frames where it was thrown.
- **To remove sensitive details,** return a `JobErrorResult` with your own `Error` or `Trace`. An empty `Trace` stores none. The cuts still apply.

```csharp
public sealed class RedactingErrorHandler : IJobErrorHandler
{
    public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken) =>
        ValueTask.FromResult<JobErrorResult?>(context.Exception is DbException
            ? new JobErrorResult { Error = "A database error occurred.", Trace = string.Empty }
            : null);
}
```

- **To withhold everything by default, set `RedactErrors`** (since 1.0). With `RedactErrors = true` on the client (or `KopiQueue:RedactErrors` in configuration), KopiQueue stores only the exception's type name for a failed attempt, with no message of its own and no stack trace. Your handler still gets the exception, and whatever it returns in `Error` or `Trace` is stored; what it leaves out stays withheld. So a handler that replaces only the message no longer lets the stack trace through. The same applies to the exception that ends a job cancelled from outside, and to KopiQueue's spans for failed inserts and maintenance work. Use it when exceptions may hold personal or secret data and you'd rather allow text than remember to remove it.
- **Traces get the same text.** When the handler replaces the message or the trace, the attempt's `kopi.process` span reports what is stored, not the exception's own text. The exception's type is still reported. Spans and logs that your worker or middleware writes are yours to redact.
- **The handler only sees failures.** It isn't called for snoozes or cancels, so **keep secrets out of the reasons you pass to `JobControl.Cancel`**. The cancel's message, or the exception that ended a job cancelled from outside, is stored as it is, within the same limits.

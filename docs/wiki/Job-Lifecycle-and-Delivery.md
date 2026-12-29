This page follows a job from its insert to its deletion, then says exactly what KopiQueue guarantees about running it, and what it doesn't.

## The states

```mermaid
stateDiagram-v2
  [*] --> Available : inserted, due now
  [*] --> Scheduled : inserted, due later
  Scheduled --> Available : due
  Retryable --> Available : due
  Available --> Running : fetched
  Running --> Completed : the worker returns
  Running --> Retryable : it fails, attempts left
  Running --> Discarded : it fails, no attempts left
  Running --> Cancelled : cancelled
  Running --> Scheduled : snoozed
  Completed --> [*] : deleted
  Cancelled --> [*] : deleted
  Discarded --> [*] : deleted
```

[Job states](Errors-Retries-and-Cancellation#job-states) says what each state means.

## Who moves a job

| From | To | Who does it | When |
|---|---|---|---|
| — | `Available` or `Scheduled` | Your insert | When your transaction commits. `Scheduled` if `ScheduledAt` is in the future |
| `Scheduled`, `Retryable` | `Available` | The leader | When the job is due, checked every `SchedulerInterval` |
| `Available` | `Running` | A client that works the queue | When it has a free worker. This starts an **attempt** |
| `Running` | `Completed` | That client | The worker returned |
| `Running` | `Retryable` | That client | The worker threw or timed out, and attempts are left. The job waits for its [retry time](Errors-Retries-and-Cancellation#retries) |
| `Running` | `Discarded` | That client | The worker threw or timed out on the last attempt |
| `Running` | `Cancelled` | That client | The worker threw [`JobControl.Cancel`](Errors-Retries-and-Cancellation#stop-or-delay-a-job-from-its-worker), or [someone cancelled it](Errors-Retries-and-Cancellation#cancel-a-job-from-outside) |
| `Running` | `Scheduled` | That client | The worker threw `JobControl.Snooze`. This doesn't use up an attempt |
| `Running` | `Available` | That client | The app stopped and cancelled the attempt. This doesn't use up an attempt either |
| `Running` | `Retryable` or `Discarded` | The leader | The attempt was [stuck](Errors-Retries-and-Cancellation#stuck-jobs), and was rescued |
| Any state but `Running` or a finished one | `Cancelled` | [`JobCancelAsync`](Managing-Jobs#cancel-a-job) | At once |
| `Scheduled`, `Retryable` or a finished state | `Available` | [`JobRetryAsync`](Managing-Jobs#retry-a-job) | At once |
| `Completed`, `Cancelled`, `Discarded` | Deleted | The leader | After the state's [retention](Queues-and-Configuration#settings) |

- **`Completed`, `Cancelled` and `Discarded` are the finished states.** A finished job stays in the table, with its errors, until the leader deletes it.
- **A retry or snooze that's due within `SchedulerInterval` becomes `Available` at once**, so a short wait isn't made longer by the scheduler.
- **`Pending` is a state that KopiQueue never puts a job in.** It exists because River's schema has it.

## An attempt

Each time a client fetches a job, the job's `Attempt` goes up by one, and `AttemptedAt` and `AttemptedBy` record when and by whom. The job has `MaxAttempts` of them, 25 by default.

| How the attempt ends | Uses up an attempt? | Stores an error? |
|---|---|---|
| The worker returns | Yes | No |
| The worker throws, or times out | Yes | Yes |
| It's rescued | Yes | Yes |
| `JobControl.Cancel`, or a cancel from outside | Yes | Yes: the reason |
| `JobControl.Snooze` | No | No |
| The app stops and cancels it | No | No |

## How long each step takes

With the default settings:

| Step | Time |
|---|---|
| Insert to start, with a free worker | Straight away on PostgreSQL, where a notification wakes the clients. Up to `FetchPollInterval` (1 second) when the client polls, as it always does on SQL Server for jobs from another process |
| Due time to available, for scheduled jobs and retries | Up to 5.5 seconds (`SchedulerInterval`), then as above |
| Longest attempt | 1 minute (`JobTimeout`), unless the worker sets its own |
| Crash to rescue | `JobTimeout` plus 1 hour after the attempt started (`RescueStuckJobsAfter`) |
| Failing job to discarded | About three weeks, over 25 attempts |
| Finished to deleted | 24 hours, or 7 days if discarded |

[How quickly jobs start](PostgreSQL#how-quickly-jobs-start) has the details for PostgreSQL, and [the same section](SQL-Server-and-Azure-SQL#how-quickly-jobs-start) for SQL Server.

## The delivery guarantee

**KopiQueue delivers each job at least once.**

What you can rely on:

- **A job exists exactly when its insert commits.** In [your transaction](Inserting-Jobs#in-your-own-transaction), the job and your data commit or roll back together.
- **A committed job isn't lost** while your database keeps it. It stays in the table until it's finished, and no crash of your app removes it.
- **A job is tried until it completes, is cancelled, or runs out of attempts.** A crash doesn't end it: the job is rescued and tried again. The exception is a job with no timeout, which is [never rescued](Errors-Retries-and-Cancellation#when-a-job-stays-running).
- **Two clients never fetch the same available job.**
- **A late result doesn't overwrite a newer attempt.** If an attempt was rescued and the job is running again, the first attempt's result is ignored when it arrives.

What you can't rely on:

- **Exactly once.** A job can run more than once: after a failure, after a crash between doing the work and saving the result, after a rescue, or when the database refuses a result.
- **One attempt at a time.** A rescued job's first attempt might still be running, so two attempts can overlap.
- **Order.** A queue's jobs are fetched by priority, then scheduled time, then ID, but they run at the same time, finish in any order, and retries come later.
- **An exact start time.** A job starts no earlier than its `ScheduledAt`, and as soon after as a worker is free.
- **An exact number of periodic runs.** After a long outage, the leader [doesn't catch up](Periodic-Jobs#when-the-leader-changes) on every run it missed.

Exactly-once delivery isn't something a queue can give when the work touches anything outside the job's own row: the worker can always finish its work and crash before it says so. What you can have is exactly-once *effect*, and that's up to the worker.

## Idempotency

A worker is idempotent if running a job twice, even at the same time, has the same effect as running it once. With an at-least-once queue, that's what makes the result correct.

- **In your own database:** do the work and record that it's done in one transaction, and let a unique constraint refuse the second time.
- **For another service:** send an idempotency key that's the same on every attempt.
- **Stop when the cancellation token is cancelled.** A worker that keeps going after its timeout is the usual cause of overlapping attempts.

[Make workers idempotent](Jobs-and-Workers#make-workers-idempotent) lists every case in which a job runs again, and has an example.

Two related tools do different things:

| Tool | What it prevents |
|---|---|
| An idempotent worker | One job having its effect twice |
| A [unique job](Unique-Jobs) | A second job being *inserted* for the same thing |
| [Inserting in your transaction](Inserting-Jobs#in-your-own-transaction) | A job without its data, or data without its job |

## Next

- [Errors, retries and cancellation](Errors-Retries-and-Cancellation): retry times, timeouts and stuck jobs
- [Troubleshooting](Troubleshooting#jobs-run-twice): finding out why a job ran twice

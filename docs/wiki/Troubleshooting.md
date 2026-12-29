Each section starts from what you see, then says how to find the cause and what to do. To prepare for these before they happen, see [Running in production](Running-in-Production).

To look at jobs, use [`JobListAsync`](Managing-Jobs#find-jobs) with the state you're interested in. Each job has its errors, its attempt count, when its last attempt started (`AttemptedAt`) and which clients ran it (`AttemptedBy`).

## Jobs don't start

Check these in order:

1. **Is the job `Available`?** If it's `Scheduled` or `Retryable`, see [the next section](#scheduled-jobs-and-retries-dont-start).
2. **Does a running instance work that queue?** A client only fetches from the queues you gave it, and the queue's name must match exactly.
3. **Is the queue paused?** `QueueGetAsync` shows it. A pause is saved in the database and applies to every client until someone [resumes](Queues-and-Configuration#pause-and-resume-a-queue) it.
4. **Is the `kopiqueue-producers` health check healthy?** If it isn't, fetching is failing, and its description says for which queue. The log has event 2000 with the error.
5. **Are all the workers busy?** `kopi.workers.active` at the queue's `MaxWorkers` means yes. See [Jobs wait too long](#jobs-wait-too-long).
6. **Was the job inserted in a transaction that hasn't committed?** It doesn't exist for other connections until then.

On SQL Server, and on PostgreSQL in `PollOnly` mode, a job can also wait for the next poll: up to `FetchPollInterval`.

## Scheduled jobs and retries don't start

The leader makes scheduled jobs and retries available, every `SchedulerInterval`. If they stay `Scheduled` or `Retryable` after their time:

1. **Is there a leader?** `kopi.leader.is_leader`, added up over your instances, should be 1. Only an instance that works jobs can lead, so at least one must be running.
2. **Is the leader's scheduler failing?** Look for log events 2400–2499 from the leading instance.
3. **Was there a PostgreSQL failover?** Maintenance pauses for one `LeaderTtl` afterwards, 15 seconds by default. See [Failover](PostgreSQL#failover).
4. **Do old and new versions share the tables?** After a schema change, an older client can lead and fail at part of its work. See the [schema versions](Upgrading#schema-versions).

The same applies when periodic jobs aren't inserted, stuck jobs aren't rescued or finished jobs aren't deleted: all of it is the leader's work.

## Jobs wait too long

`kopi.job.queue_latency` is how long jobs were due before an attempt started. If it grows:

1. **Find out which queue.** The metric has `queue` and `kind` tags. Count what's waiting with `JobListAsync` and `States = [JobState.Available]`.
2. **Compare `kopi.workers.active` with `MaxWorkers`.**
   - **At the limit:** the workers can't keep up. Raise `MaxWorkers`, add instances, or make the jobs faster. `kopi.job.duration` shows which kinds take the time.
   - **Below the limit:** jobs aren't being fetched fast enough. Check the [fetch settings](Queues-and-Configuration#settings), and whether fetching fails (event 2000).
3. **Look for one kind that crowds out the rest.** A queue's workers are shared by all its kinds. Give slow or bulky kinds their own queue, with their own `MaxWorkers`.
4. **Look at priorities.** Within a queue, jobs are fetched by priority first, so a steady supply of high-priority jobs keeps the others waiting.
5. **Check the database.** If its CPU or I/O is at its limit, more workers make it worse.

To stop a flood while you investigate, [pause the queue](Queues-and-Configuration#pause-and-resume-a-queue). Its jobs are kept.

## Jobs stay running

A job that's `Running` in the database long after it should have finished is either still running somewhere, or has no client any more. [When a job stays running](Errors-Retries-and-Cancellation#when-a-job-stays-running) covers the causes, the rescue and what you can do.

In short: the leader rescues such jobs `RescueStuckJobsAfter` after their attempt started, which is `JobTimeout` plus 1 hour by default. **A job with no timeout is never rescued.**

## Jobs run twice

KopiQueue delivers jobs at least once, so this is expected now and then. If it happens often, find out which case it is:

| What you see | Cause | What to do |
|---|---|---|
| The job has an error that says it was rescued | Its attempt ran for longer than the rescue time, or its process died | If the first attempt was still running, raise the worker's `Timeout` and `RescueStuckJobsAfter`, and make the worker stop when its token is cancelled |
| It happens at every deploy | Instances are killed before their jobs finish | Give them [time to stop](Running-in-Production#containers-and-kubernetes) |
| The job's errors show failures after the work was done | The worker throws after its side effect | Make the side effect idempotent, or do it last |
| Two jobs exist for the same thing | It was inserted twice | Use a [unique job](Unique-Jobs) |
| `kopi.completions.abandoned` went up | A result couldn't be saved | See [The database is down](#the-database-is-down) |

Whatever the cause, the fix that always works is an [idempotent worker](Jobs-and-Workers#make-workers-idempotent).

## Jobs are discarded

A job is `Discarded` when its last attempt fails, or when it's rescued with no attempts left.

1. **Read its errors.** `JobListAsync` with `States = [JobState.Discarded]` returns each job with every attempt's error.
2. **Fix the cause, then run them again** with [`JobRetryAsync`](Managing-Jobs#retry-a-job), which gives a discarded job one more attempt.
3. **Do it before they're deleted.** Discarded jobs are kept for 7 days by default (`DiscardedJobRetention`).

If jobs of a new kind fail with an error about a missing worker during a deploy, an old instance fetched them. See [Rolling deploys](Upgrading#rolling-deploys).

## The database is down

During an outage, KopiQueue keeps trying, and doesn't crash your app:

- **Fetching fails and is tried again** at every poll (log event 2000).
- **Running jobs carry on.** Whether they succeed depends on what they need the database for.
- **Results of finished jobs are held in memory and written when the database is back** (log event 2200). An instance holds a few thousand. After that, a finished job keeps its worker until there's room.
- **The health checks report it**: `kopiqueue-database` and `kopiqueue-producers` at once, and `kopiqueue-completer` after a minute.
- **Inserts fail** with the database's error, as your own statements do.

What to do:

1. **Fix the database. Don't restart the app.** A restart doesn't help, and the results that an instance holds are lost when it stops. Those jobs stay `Running`, are rescued later and run again.
2. **When the database is back, nothing needs doing.** Each instance starts fetching again and writes the results it held. The health checks turn healthy by themselves.
3. **Afterwards, check `kopi.completions.abandoned`.** If it went up, some results were lost. See [When a job stays running](Errors-Retries-and-Cancellation#when-a-job-stays-running).

**The database answers reads but not writes.** This looks different: jobs are fetched as far as that works, but no result is saved. `kopi.completions.oldest_age` grows and `kopiqueue-completer` turns unhealthy, while `kopiqueue-database` stays healthy. Typical causes are a failover that left clients on a read-only server, a full disk, and a missing permission. The exception of the `kopiqueue-completer` check is the database's error.

**After a PostgreSQL failover,** see [Failover](PostgreSQL#failover). Make sure no client can still reach the old primary.

**After a restore from a backup,** see [Disaster recovery](Disaster-Recovery#after-a-restore).

## The app doesn't start

KopiQueue checks its settings when the host starts, and throws `KopiQueueConfigurationException` with every problem it found. Common ones:

- **A setting is over its limit**, such as a `JobTimeout` of more than 49 days. [Settings](Queues-and-Configuration#settings) has the limits.
- **`RescueStuckJobsAfter` isn't longer than `JobTimeout`.**
- **`NotificationMode` is `ListenNotify` on SQL Server**, which can't listen.

The same exception at run time on SQL Server means a session setting is wrong. The message names it. See [Connections](SQL-Server-and-Azure-SQL#connections).

If the app starts but its statements fail because a table or column is missing, the schema is older than the app. Run the [migrations](Schema-Migrations), and add `kopi validate` to your deployment.

## Still stuck?

Open an [issue](https://github.com/sujanto-gaws/KopiQueue/issues) with the KopiQueue version, the database and its version, and the log events around the problem. Remove secrets first: log events and job errors can contain your own data.

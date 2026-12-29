Short answers, with links to the pages that have the details.

## What KopiQueue is

### Do I need Redis, RabbitMQ or another server?

No. KopiQueue is a library that runs in your app and keeps its jobs in your PostgreSQL or SQL Server database. See [Architecture](Architecture).

### Why keep jobs in the database?

So that a job can be inserted in the same transaction as your data. The job exists only if your data commits, and your data never commits without its job. See [In your own transaction](Inserting-Jobs#in-your-own-transaction).

### Is there a dashboard?

Not yet. Use the [admin methods](Managing-Jobs) to find, retry, cancel and delete jobs, and [metrics, traces, health checks and events](Observability) to watch them.

### How does KopiQueue relate to River?

It follows the design of [River](https://riverqueue.com), a job queue for Go, and on PostgreSQL it uses the same schema. It's an independent implementation and isn't affiliated with River. See [River compatibility](PostgreSQL#river-compatibility).

### Can Go and .NET apps share one queue table?

It's designed for that on PostgreSQL, with separate queues for the Go and .NET workers. KopiQueue's tests compare against recordings of River's schema and unique keys, but don't run River, so test your own setup first. See [River compatibility](PostgreSQL#river-compatibility).

### Which versions are supported?

.NET 10 and 11, PostgreSQL 14 to 18, and SQL Server 2019, 2022 and 2025. See [Supported versions](Home#supported-versions).

## Running jobs

### Does a job run exactly once?

No. It runs **at least** once, and two attempts of one job can overlap. Write [idempotent workers](Jobs-and-Workers#make-workers-idempotent). [The delivery guarantee](Job-Lifecycle-and-Delivery#the-delivery-guarantee) says what you can and can't rely on.

### Why did my job run twice?

Usually because it failed or timed out after doing part of its work, because its process was killed, or because it was rescued while it was still running. [Jobs run twice](Troubleshooting#jobs-run-twice) helps you find out which.

### Do jobs run in the order I inserted them?

Don't rely on it. A queue's jobs are fetched by priority, then scheduled time, then ID, but they run at the same time and finish in any order, and a retry comes later. If one step must follow another, insert the second job at the end of the first one's worker.

### How soon does a job start?

With a free worker: straight away on PostgreSQL, where a notification wakes the clients. On SQL Server, clients poll every second by default, and a client's own inserts outside a transaction wake it straight away. See the page for [PostgreSQL](PostgreSQL#how-quickly-jobs-start) or [SQL Server](SQL-Server-and-Azure-SQL#how-quickly-jobs-start).

### Can a job run for hours?

Yes, with a timeout to match. An attempt can run for 1 minute by default. Set `JobTimeout`, or override `Timeout` in the worker. Prefer a long timeout to none: a job with no timeout is never rescued if its process dies. See [Timeouts](Errors-Retries-and-Cancellation#timeouts).

### How do I limit how many jobs run at once?

`MaxWorkers` is the limit for one queue on one instance. Three instances with `maxWorkers: 10` run up to 30. There's no limit across instances, and none for one kind of job, so give a kind its own queue to limit it. See [Queues](Queues-and-Configuration#queues).

### How do I stop the same job being inserted twice?

With a [unique job](Unique-Jobs). That stops a second job being inserted. It doesn't stop one job running twice.

### How do I run a job on a schedule?

For one job at a later time, set `ScheduledAt` when you [insert it](Inserting-Jobs#options). For a repeating schedule, add a [periodic job](Periodic-Jobs).

### Can one job start another?

Yes. A worker can take `IKopiClient` and [insert jobs](Jobs-and-Workers#insert-jobs-from-a-worker). There's no built-in way to chain jobs or wait for a group of them.

### What happens to a job that keeps failing?

It's retried with longer and longer waits, 25 times over about three weeks by default, and then `Discarded`. Discarded jobs are kept for 7 days, and you can [run them again](Troubleshooting#jobs-are-discarded). See [Retries](Errors-Retries-and-Cancellation#retries).

## Deploying

### Do I need a separate scheduler or leader instance?

No. The instances that work jobs choose a leader among themselves. Keep at least one of them running, because scheduled jobs, retries and periodic jobs need a leader. See [The leader](Architecture#the-leader).

### Can one app insert jobs and another run them?

Yes. An app with no queues and no workers only inserts. The app that runs the jobs needs a worker for every kind in its queues, and both need the same kind names and args that read each other's JSON. See [Inserting jobs](Inserting-Jobs).

### How many instances can I run?

As many as you need. They don't wait for each other to fetch jobs. Count database connections before you add many. See [Capacity](Running-in-Production#capacity).

### Can I deploy without stopping the queue?

Yes, by replacing instances one at a time. [Rolling deploys](Upgrading#rolling-deploys) says what to look out for when old and new versions share the tables.

### What happens when the database is down?

Clients keep trying and carry on when it's back. Don't restart the app: the results it holds would be lost. See [The database is down](Troubleshooting#the-database-is-down).

### What happens after I restore a backup?

The jobs are as they were at the backup, so jobs that finished since then run again. See [Disaster recovery](Disaster-Recovery#after-a-restore).

### Does KopiQueue work behind PgBouncer?

Yes. In transaction mode, notifications and migrations need a different connection. See [PgBouncer](PostgreSQL#pgbouncer).

### Does it work on Azure SQL, Amazon RDS and other managed services?

They're supported targets, but they haven't been tested yet. Test your own service before you depend on it. See [Managed services](PostgreSQL#managed-services).

## Data

### Can I change the args of a job that's already queued?

Not through KopiQueue. Design args so that old jobs stay readable: give new properties a default value, and never change a kind's name. See [Define the args](Jobs-and-Workers#define-the-args).

### How long are finished jobs kept?

Completed and cancelled jobs for 24 hours, and discarded ones for 7 days. You can [change these times](Queues-and-Configuration#settings).

### Who can read my jobs?

Anyone who can read the job table can read every job's args, metadata and errors. Keep secrets out of args, and see [What's stored](Errors-Retries-and-Cancellation#whats-stored) for errors.

### Can I move from PostgreSQL to SQL Server, or back?

Your jobs, workers and settings stay the same, and the driver changes in one line. KopiQueue doesn't move the jobs themselves, so let the old database's queues empty first, or insert the remaining jobs again.

### How do I move from Hangfire or Quartz.NET?

One kind of job at a time, with both running in the same app. See [Migrating from Hangfire](Migrating-from-Hangfire) and [Migrating from Quartz.NET](Migrating-from-Quartz).

## Something else?

[Troubleshooting](Troubleshooting) starts from what you see. If your question isn't answered, open an [issue](https://github.com/sujanto-gaws/KopiQueue/issues).

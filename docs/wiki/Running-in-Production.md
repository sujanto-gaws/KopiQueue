This page is for whoever deploys and operates an app that uses KopiQueue. It has a checklist to go through before the first production deploy, then notes on deploying, alerting, capacity and the database. When something goes wrong, see [Troubleshooting](Troubleshooting). For restores and failovers, see [Disaster recovery](Disaster-Recovery).

## Before you go live

**Workers**

- [ ] **Every worker is idempotent.** Jobs are delivered at least once, and two attempts of one job can overlap. See [Make workers idempotent](Jobs-and-Workers#make-workers-idempotent).
- [ ] **Every worker stops when its cancellation token is cancelled.** A worker that ignores it holds up shutdowns, and is the usual cause of overlapping attempts.
- [ ] **`JobTimeout` is longer than your longest job**, or that job's worker overrides `Timeout`. The default is 1 minute.
- [ ] **No job has an infinite timeout** unless you accept that [nothing ends it](Errors-Retries-and-Cancellation#when-a-job-stays-running) if its process dies.
- [ ] **Every instance has a worker for every kind of job in its queues.** To split kinds between apps, use different queues.

**Database**

- [ ] **The schema is migrated by a separate migration user**, and the app's user has only the app's permissions. See the permissions for [PostgreSQL](PostgreSQL#permissions) or [SQL Server](SQL-Server-and-Azure-SQL#permissions).
- [ ] **Your deployment runs `kopi validate`**, so an app never starts against an old schema. See [Schema migrations](Schema-Migrations#the-kopi-tool).
- [ ] **The retentions suit you.** Finished jobs are kept for 24 hours, or 7 days if discarded. See [Settings](Queues-and-Configuration#settings).
- [ ] **PostgreSQL:** your connection limit allows one extra connection for each instance that works jobs. If you use PgBouncer, it's set up as [its section](PostgreSQL#pgbouncer) says. Your failover tool [fences the old primary](PostgreSQL#failover).
- [ ] **SQL Server:** you've decided about [`READ_COMMITTED_SNAPSHOT`](SQL-Server-and-Azure-SQL#isolation), and KopiQueue's connection pool has [its own application name](SQL-Server-and-Azure-SQL#connections).
- [ ] **Managed services:** you've tested your own service. KopiQueue hasn't been tested on Azure SQL or on managed PostgreSQL services yet.

**Settings**

- [ ] **Every instance has the same leader settings**: the retentions, `SchedulerInterval`, `RescueStuckJobsAfter`, `ElectInterval` and `LeaderTtl`. Any instance that works jobs can become the leader, and the leader's settings apply.
- [ ] **The host's shutdown timeout is long enough** for running jobs to finish. See [Shutdown](Queues-and-Configuration#shutdown).
- [ ] **Errors don't store secrets.** Job args, metadata and errors are readable by anyone who can read the job table. Use an [error handler or `RedactErrors`](Errors-Retries-and-Cancellation#whats-stored) if exceptions can hold personal or secret data.

**Monitoring**

- [ ] **Health checks are registered** with a timeout, and used for readiness, not liveness. See [Health checks](Observability#health-checks).
- [ ] **Metrics are collected**, and the [alerts below](#alerts) are set up.
- [ ] **Logs at `Warning` and above are kept.** KopiQueue logs every failure it recovers from as a warning, and every one it can't as an error.

## Deploying

- **Run as many instances as you need.** Each one that works jobs can become the leader, and they choose one among themselves. You don't need a separate "scheduler" instance.
- **Keep at least one instance that works jobs running.** Only such an instance can lead. Without a leader, scheduled jobs and retries don't become available, periodic jobs aren't inserted, stuck jobs aren't rescued and finished jobs aren't deleted. Instances that only insert jobs never lead.
- **Replace instances one at a time.** [Rolling deploys](Upgrading#rolling-deploys) says what to look out for when old and new instances share the tables.
- **Stop instances gracefully.** On a normal stop, an instance stops fetching, waits for its jobs, and saves their results. A killed instance leaves its jobs `Running` until they're [rescued](Errors-Retries-and-Cancellation#stuck-jobs), and they run again.

### Containers and Kubernetes

KopiQueue needs nothing special from an orchestrator. These settings matter:

- **Give the container time to stop.** The time your orchestrator waits before it kills a container (`terminationGracePeriodSeconds` in Kubernetes, 30 seconds by default) must be longer than the host's shutdown timeout plus `HardStopGrace`. Otherwise jobs are killed mid-run on every deploy.
- **Use the health checks for readiness only.** A liveness probe that fails during a database outage restarts every instance. That fixes nothing, and each restart [loses the results](Troubleshooting#the-database-is-down) of jobs that had finished.
- **Don't scale the workers to zero** if you use scheduled jobs, retries or periodic jobs. They need a leader.
- **Autoscaling** works on any signal you like. `kopi.job.queue_latency` says how long jobs wait, which is usually the one that matters.

## Alerts

These are starting points. Change the numbers to suit your jobs.

| Alert when | Why | What to do |
|---|---|---|
| `kopi.completions.oldest_age` is over 60 seconds | Results of finished jobs aren't being saved. The database isn't taking writes | [The database is down](Troubleshooting#the-database-is-down) |
| `kopi.completions.abandoned` goes up | A result was lost. That job stays `Running` until it's rescued | [When a job stays running](Errors-Retries-and-Cancellation#when-a-job-stays-running) |
| A health check is unhealthy for more than a few minutes | Reading, fetching or saving is failing | The check's description and exception say which |
| `kopi.leader.is_leader`, added up over all instances, is 0 for more than a minute | Nobody leads, so no maintenance runs | [Scheduled jobs don't start](Troubleshooting#scheduled-jobs-and-retries-dont-start) |
| `kopi.job.queue_latency` is above what your jobs can tolerate | Jobs wait too long for a free worker | [Jobs wait too long](Troubleshooting#jobs-wait-too-long) |
| `kopi.jobs.discarded` goes up | A job used its last attempt | [Jobs are discarded](Troubleshooting#jobs-are-discarded) |
| `kopi.maintenance.duration` for `rescuer` nears 60 seconds | The scan for stuck jobs takes as long as the time between scans | Look for many jobs that run for a long time, and at the database's load |
| A log event at `Error` | KopiQueue couldn't recover by itself | The [event ID](Observability#logs) says which part logged it |

`kopi.completions.write_failures` on its own isn't worth an alert. Every failed write is tried again, and a brief failure does no harm. `oldest_age` tells you when it has gone on for too long.

## Capacity

- **How many jobs run at once** is `MaxWorkers` for each queue, on each instance. Three instances with `maxWorkers: 10` run up to 30 jobs of that queue.
- **How many jobs a queue starts** is at most `FetchBatchMax` per `FetchCooldown` on each instance: 10,000 a second with the defaults. In the benchmarks, one client worked about 9,900 no-op jobs a second on PostgreSQL. [Settings](Queues-and-Configuration#settings) says how to raise it. Real jobs are limited by what they do, not by KopiQueue.
- **Database connections:**
  - **PostgreSQL:** KopiQueue shares your app's connection pool, and each instance that works jobs keeps one more connection for notifications.
  - **SQL Server:** KopiQueue has its own pool.
  - **Your workers' own queries** usually need the most. If each job uses a connection, a queue with `maxWorkers: 50` can use 50 at once.
- **How big the job table gets** is roughly the jobs you insert during the retention, plus those waiting. At 100 jobs a second, 24 hours of completed jobs is about 8.6 million rows. To keep it smaller, lower `CompletedJobRetention`.
- **Polling cost on SQL Server** grows with instances times queues. See [How quickly jobs start](SQL-Server-and-Azure-SQL#how-quickly-jobs-start).

[Performance tuning](Performance-Tuning) says which setting to change for what. The benchmark reports have the measurements: [PostgreSQL](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/postgres-m7.md) and [SQL Server](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/benchmarks/sqlserver-m7.md).

## Database maintenance

- **KopiQueue deletes finished jobs itself.** The leader does it in small batches, once they're older than their retention. You don't need a clean-up job.
- **It doesn't do the database's own maintenance.** The job table changes constantly: every job is inserted, updated a few times and deleted. On PostgreSQL, make sure autovacuum keeps up with it. On SQL Server, include the table in your usual index and statistics maintenance.
- **A retention of `null` keeps those jobs forever.** The table then only grows, so delete old jobs yourself with [`JobDeleteManyAsync`](Managing-Jobs#delete-jobs).
- **Jobs are in your backups**, because they're in your database. If you restore a backup, you also restore its jobs as they were then. Jobs that ran after the backup was taken are waiting again, and run again. That's another reason for idempotent workers. [Disaster recovery](Disaster-Recovery#after-a-restore) has the steps to take after a restore.
- **Schema changes** come with KopiQueue releases. [Upgrading](Upgrading#schema-versions) says what each one locks while it runs.

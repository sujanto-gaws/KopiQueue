This page says what KopiQueue is made of: what runs in your app, what's in your database, and which part does what. You don't need it to write a first job, but it helps when you size, deploy or debug an app.

## The short version

- **KopiQueue is a library, not a server.** It runs inside your app's processes. There's no broker and no separate scheduler to deploy.
- **Your database is the queue.** Jobs are rows in a table next to your own tables, so an insert can share your transaction.
- **Every instance is the same.** Each one that works jobs fetches from the same table. They choose one **leader** among themselves for the work that must happen once.

## What runs where

```mermaid
graph LR
  subgraph app["Each app instance"]
    code["Your code"] -- "InsertAsync" --> client["Client"]
    client --> producers["Fetching: one loop per queue"]
    producers --> workers["Your workers, up to MaxWorkers per queue"]
    workers --> results["Saving results"]
    client --> notifications["Notifications (PostgreSQL)"]
    client --> election["Leader election"]
    election -- "on the leader only" --> maintenance["Maintenance"]
  end
  db[("Your database: job, queue, leader and migration tables")]
  client -- "insert" --> db
  producers -- "fetch" --> db
  results -- "update" --> db
  notifications -. "LISTEN" .-> db
  election -- "lease" --> db
  maintenance -- "schedule, rescue, clean up" --> db
```

## The parts of a client

A client that works jobs runs these. A client with no queues and no workers only inserts jobs, and runs none of them.

| Part | What it does | More |
|---|---|---|
| Fetching | One loop for each queue. It takes as many jobs as the queue has free workers, when a notification or an insert wakes it, and otherwise every `FetchPollInterval` | [Queues](Queues-and-Configuration#queues) |
| Workers | Each job runs in its own dependency injection scope, through your [middleware](Middleware), with a timeout | [Jobs and workers](Jobs-and-Workers) |
| Saving results | Collects the results of finished attempts and writes them in batches. If the database is down, it holds them and tries again | [The database is down](Troubleshooting#the-database-is-down) |
| Notifications | On PostgreSQL, one extra connection that listens for new jobs, pauses and cancels. SQL Server has none, so clients poll | [PostgreSQL](PostgreSQL#how-quickly-jobs-start), [SQL Server](SQL-Server-and-Azure-SQL#how-quickly-jobs-start) |
| Queue details | Records that the client works its queues, and reads their [pause state](Queues-and-Configuration#pause-and-resume-a-queue) | [Queue details](Queues-and-Configuration#queue-details) |
| Leader election | Tries to take the leader's lease every `ElectInterval`, and renews it while it leads | [The leader](#the-leader) |
| Maintenance | Runs only while this client leads | [The leader](#the-leader) |

## The leader

Some work must be done by one client at a time. The clients that work jobs hold an election in the database: one takes a lease (`LeaderTtl`, 15 seconds by default) and renews it every `ElectInterval` (5 seconds). If it stops or crashes, another takes over when the lease ends, or sooner if it resigned.

The leader does this, and nothing else does:

| Task | What it does | How often, by default |
|---|---|---|
| Scheduler | Makes [scheduled jobs and retries](Inserting-Jobs#options) available when they're due | Every 5 seconds (`SchedulerInterval`) |
| Rescuer | Retries or discards [stuck jobs](Errors-Retries-and-Cancellation#stuck-jobs) | After `JobTimeout` plus 1 hour |
| Job cleaner | Deletes finished jobs after their [retention](Queues-and-Configuration#settings) | After 24 hours, or 7 days if discarded |
| Queue cleaner | Deletes the details of queues that no client works | After 24 hours (`QueueRetention`) |
| Periodic jobs | Inserts [periodic jobs](Periodic-Jobs) on their schedules | As scheduled |

- **Fetching and running jobs doesn't need a leader.** Jobs that are already available keep running without one.
- **Only a client that works jobs can lead.** Keep at least one running. See [Deploying](Running-in-Production#deploying).
- **The leader's settings apply**, so use the same ones on every instance.
- **`kopi.leader.is_leader`** shows [which instance leads](Observability#metrics).

## What's in the database

| Table | PostgreSQL | SQL Server | What it holds |
|---|---|---|---|
| Jobs | `river_job` | `kopi_job` | One row for each job: its kind, args, state, attempts, errors and times |
| Queues | `river_queue` | `kopi_queue` | Each queue's details, and whether it's paused |
| Leader | `river_leader` | `kopi_leader` | The current leader's lease |
| Migrations | `river_migration` | `kopi_migration` | Which [schema versions](Upgrading#schema-versions) are applied |

The names use the default prefixes. On PostgreSQL the schema is [River's](PostgreSQL#river-compatibility), and has one more table that KopiQueue doesn't use.

- **Nothing else is stored anywhere.** An instance keeps only the results it hasn't written yet. Everything else is in these tables, so [your database's backups](Disaster-Recovery) cover KopiQueue.
- **Anyone who can read the job table can read every job's args, metadata and errors.** See [What's stored](Errors-Retries-and-Cancellation#whats-stored).

## How two instances share the work

- **Fetching locks the rows it takes and skips rows that another client has locked.** Each available job goes to a single client, and clients don't wait for each other.
- **A fetched job is `Running`, and its row says which client took it.** Nothing else touches it until that client saves a result, or the leader rescues it. After a rescue, another client can fetch it.
- **The rescuer only knows when an attempt started.** It can't tell a crashed instance from a slow worker. That's why a job can run twice, and why [workers must be idempotent](Job-Lifecycle-and-Delivery#the-delivery-guarantee).

## The packages

| Package | Role |
|---|---|
| `KopiQueue` | The client and everything above. It has no SQL of its own |
| `KopiQueue.Npgsql`, `KopiQueue.SqlServer` | The drivers: every statement and connection for one database |
| `KopiQueue.Hosting` | Starts and stops the client with your host, binds settings and adds health checks |
| `KopiQueue.EntityFrameworkCore` | [EF Core](EF-Core): inserts in a `DbContext`'s transaction, and migrations |
| `KopiQueue.OpenTelemetry`, `KopiQueue.Testing`, `KopiQueue.Cli` | [Observability](Observability), [testing](Testing) and the [`kopi` tool](Schema-Migrations#the-kopi-tool) |

Your jobs, workers and settings don't depend on the driver, so the same code runs on either database. The [PostgreSQL](PostgreSQL) and [SQL Server](SQL-Server-and-Azure-SQL) pages cover what differs.

## Next

- [Job lifecycle and delivery guarantee](Job-Lifecycle-and-Delivery): the states a job goes through, and what KopiQueue promises
- [Running in production](Running-in-Production): deploying, alerts and capacity

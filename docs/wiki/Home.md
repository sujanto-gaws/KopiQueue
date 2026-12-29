KopiQueue is a background job queue for .NET that keeps its jobs in your **PostgreSQL** or **SQL Server** database.

- **Insert jobs in your own transaction.** A job exists only if your data commits.
- **Jobs are typed.** A job is a record, and its worker is a class that gets its services from dependency injection.
- **Run as many instances as you like.** Clients claim available jobs atomically, so each one goes to a single client. After a retry or a rescue, another client can take the job, even while an earlier attempt is still running. One elected leader handles scheduling, rescues and clean-up.
- **Change databases with one line.** Your jobs, workers and settings stay the same. The [PostgreSQL](PostgreSQL) and [SQL Server](SQL-Server-and-Azure-SQL) pages cover the differences.

> **These pages describe version 1.0.** The [changelog](https://github.com/sujanto-gaws/KopiQueue/blob/main/CHANGELOG.md) lists what changed in each [release](https://github.com/sujanto-gaws/KopiQueue/releases). To read about another version, pick it from the menu at the top of the page. The pages marked *Unreleased* come from the `main` branch, and can describe changes that aren't released yet.

> **Jobs can run more than once, and two attempts of one job can overlap.** KopiQueue delivers each job *at least* once. After a crash, a job is rescued and runs again if it has attempts left, and its earlier attempt might still be running or might already have done its work. A rescued job with no attempts left is discarded instead, and a job with no timeout is [never rescued](Errors-Retries-and-Cancellation#when-a-job-stays-running). [Make your workers idempotent](Jobs-and-Workers#make-workers-idempotent), especially where they charge money, send messages or change stock.

## Start here

1. [Getting started](Getting-Started): a complete program in under 30 lines
2. [Jobs and workers](Jobs-and-Workers)
3. [Inserting jobs](Inserting-Jobs): transactions, bulk inserts and EF Core
4. The page for your database: [PostgreSQL](PostgreSQL) or [SQL Server and Azure SQL](SQL-Server-and-Azure-SQL)

## Core concepts

| Page | What it covers |
|---|---|
| [Architecture](Architecture) | What runs in your app, what's in your database, and what the leader does |
| [Job lifecycle and delivery guarantee](Job-Lifecycle-and-Delivery) | A job's states, what KopiQueue promises about running it, and idempotency |

## Developer guides

| Page | What it covers |
|---|---|
| [Errors, retries and cancellation](Errors-Retries-and-Cancellation) | Retry times, snoozing, cancelling, timeouts and stuck jobs |
| [Unique jobs](Unique-Jobs) | Preventing duplicate jobs |
| [Periodic jobs](Periodic-Jobs) | Intervals and cron schedules |
| [Queues and configuration](Queues-and-Configuration) | Concurrency, pausing, shutdown and every setting |
| [Managing jobs](Managing-Jobs) | Finding, retrying, cancelling and deleting jobs |
| [Middleware](Middleware) | Running code around every insert or attempt |
| [EF Core](EF-Core) | Inserting in a `DbContext`'s transaction, the commit interceptor and migrations |
| [Testing](Testing) | Assertions, the worker harness and the fake client |

## Databases

| Page | What it covers |
|---|---|
| [PostgreSQL](PostgreSQL) | Options, notifications, permissions, PgBouncer, failover and River compatibility |
| [SQL Server and Azure SQL](SQL-Server-and-Azure-SQL) | Options, polling, isolation, connections and permissions |
| [Schema migrations](Schema-Migrations) | The `kopi` tool, EF Core, code and startup |

## Production operations

| Page | What it covers |
|---|---|
| [Running in production](Running-in-Production) | A checklist before you go live, deploying, alerts, capacity and database maintenance |
| [Observability](Observability) | Logs, metrics, traces, health checks and events |
| [Performance tuning](Performance-Tuning) | What to measure, and which setting changes what |
| [Troubleshooting](Troubleshooting) | Jobs that don't start, wait, stay running or run twice, and database outages |
| [Disaster recovery](Disaster-Recovery) | Backups, what a restore does to your jobs, and failover |
| [Upgrading](Upgrading) | Upgrading KopiQueue, rolling deploys, going back, and each schema version |

## Migration guides and reference

| Page | What it covers |
|---|---|
| [Migrating from Hangfire](Migrating-from-Hangfire) | Hangfire's features in KopiQueue, and moving an app over |
| [Migrating from Quartz.NET](Migrating-from-Quartz) | Quartz.NET's features in KopiQueue, and moving an app over |
| [API reference](API-Reference) | The main types in each package |
| [Full API reference](https://sujanto-gaws.github.io/KopiQueue/) | Every public type and member |
| [FAQ](FAQ) | Short answers to common questions |

## Packages

| Package | What it's for |
|---|---|
| `KopiQueue` | The client, jobs and workers |
| `KopiQueue.Npgsql` | The PostgreSQL driver |
| `KopiQueue.SqlServer` | The SQL Server and Azure SQL driver |
| `KopiQueue.Hosting` | `AddKopiQueue()` for hosted apps, and health checks |
| `KopiQueue.EntityFrameworkCore` | Inserting in a `DbContext` transaction, and EF Core migrations |
| `KopiQueue.OpenTelemetry` | Tracing and metrics registration |
| `KopiQueue.Testing` | Tools for testing your own code |
| `KopiQueue.Cli` | The `kopi` tool, which manages the schema |

## Supported versions

| | Versions |
|---|---|
| .NET | 10 and 11 |
| PostgreSQL | 14 to 18 |
| SQL Server | 2019, 2022 and 2025, at database compatibility level 150 or later |

Azure SQL Database, Azure SQL Managed Instance and managed PostgreSQL services are supported targets, but **they haven't been tested yet**. That's planned before 1.0.

## Relationship to River

KopiQueue follows the design of [River](https://riverqueue.com), a job queue for Go. On PostgreSQL, its schema is [compatible with River's](PostgreSQL#river-compatibility). KopiQueue is an independent, clean-room implementation, and isn't affiliated with the River project.

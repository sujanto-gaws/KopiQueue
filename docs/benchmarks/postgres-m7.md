# PostgreSQL benchmarks, M7 (task 7.1, part 1)

**Issue:** [#65](https://github.com/sujanto-gaws/KopiQueue/issues/65) · **Tool:** [`bench/KopiQueue.Benchmarks`](../../bench/KopiQueue.Benchmarks/README.md), command `postgres` · **Requirements:** NFR-PERF-01, -02, -03, -04, -06

The first PostgreSQL measurements against the performance requirements. NFR-PERF-05 (allocation per job) and the SQL Server checks of M7 come in later parts of task 7.1.

## Setup

- **What's measured:** everything goes through `KopiClient` as an application uses it, in a throwaway schema migrated by the driver. The table holds 200,000 completed jobs before the steps. Hand-written statements alongside show what KopiQueue adds. Round trips and idle statements are counted from Npgsql's command activities.
- **CI:** `bench.yml` on pull request [#233](https://github.com/sujanto-gaws/KopiQueue/pull/233), two runs: PostgreSQL 17.12 in a service container on a GitHub runner with 4 vCPUs, the client on the same machine, the server's default settings (`shared_buffers` 128 MB, `synchronous_commit` on).
- **Laptop:** two runs on the development laptop: PostgreSQL 18.0 on Windows with its default settings, 16 logical processors, the client on the same machine.
- **Not the reference environment.** NFR-PERF's targets are stated for PostgreSQL 17 on 8 vCPU and 32 GB, with the client on the same network. Neither machine here is that: the runner is smaller and shared, and the laptop's server isn't tuned. `bench.yml` now runs these steps every week, so the CI numbers are the ones to track.

## Against the targets

| Requirement | Target | CI (two runs) | Laptop (two runs) | |
|---|---|---|---|---|
| NFR-PERF-01 | Single insert in an open transaction: one round trip, p50 < 1 ms added | 1 round trip; 0.35–0.52 ms added | 1 round trip; 0.73–0.83 ms added | Met |
| NFR-PERF-02 | `COPY` ≥ 50,000 jobs/s from one client | 47,600–58,300 jobs/s in calls of 1,000; 55,800–67,900 in calls of 10,000 | 37,500–39,400; 34,900–42,600 | Met on CI in calls of 10,000; around the line in calls of 1,000 |
| NFR-PERF-03 | ≥ 10,000 jobs/s with one client whose fetch settings allow it, roughly linear to 3 (restated in part 4) | Default settings: 9,400–9,900, against their ceiling of 10,000. With the ceiling raised: 16,300–19,100. 3 clients: 21,100–26,100 | 8,500–8,800; 14,200–15,300; 14,600–22,600 | Met as restated: with a fetch setting raised (below) |
| NFR-PERF-04 | LISTEN/NOTIFY pickup on an idle queue: p50 < 20 ms, p99 < 100 ms | p50 0.9–1.1 ms, p99 2.3–6.6 ms | p50 1.6–2.0 ms, p99 2.7–5.4 ms | Met |
| NFR-PERF-04 | Poll only: bounded by the poll interval | 100 ms: max 101–106 ms. 1 s: max 964–983 ms | 100 ms: max 110–111 ms. 1 s: max 993–1,015 ms | Met |
| NFR-PERF-06 | Idle: about 1 query a second per queue, plus maintenance | 1 queue: 1.47–1.48 a second. 5 queues: 5.48 | 1.43–1.45; 5.40–5.43 | Met |

## Single insert (NFR-PERF-01)

`InsertAsync(args, transaction)` sends one batch: the insert and its `pg_notify`. The step times it against hand-written inserts of the same row, on the same connection in an open transaction, alternating, 2,000 times each. Medians:

| | CI | Laptop |
|---|---|---|
| `InsertAsync` | 0.6–0.9 ms | 1.2–1.4 ms |
| The driver's statement alone, without the client | 0.6–0.9 ms | 1.1–1.4 ms |
| `InsertAsync` on a pool with `Max Auto Prepare=20` | 0.4–0.5 ms | 0.6–0.9 ms |
| Hand-written `INSERT … RETURNING *` | 0.3–0.4 ms | 0.5–0.6 ms |
| The same, with `pg_notify` in one batch | 0.3–0.5 ms | 0.5–0.7 ms |

- **The client adds almost nothing** over the driver: under 0.1 ms.
- **Most of the difference is planning.** The driver's insert handles batches, unique keys and order, so it is longer than a hand-written one, and Npgsql doesn't prepare statements unless asked. PostgreSQL plans it on every call. With Npgsql's automatic preparation on, `InsertAsync` took 0.4–0.5 ms instead of 0.6–0.9 ms on CI. KopiQueue doesn't prepare statements itself, because PgBouncer in transaction mode supports them only from version 1.21, and only when configured. The [PostgreSQL page](../wiki/PostgreSQL.md#performance) now describes the setting.
- **The notification costs nothing measurable.**

## Bulk insert (NFR-PERF-02)

`InsertManyFastAsync` sends one binary `COPY` and one notification. The sustained rate includes slow calls: on CI, the 95th percentile of a 1,000-job call was 27–94 ms against a median of 12–14 ms. The step then inserts the same 1,000 rows several ways, alternating, 60 times each. Rates at the median call:

| | CI | Laptop |
|---|---|---|
| `InsertManyFastAsync` | 76,800–99,700 jobs/s | 56,000–57,500 |
| The driver's `JobInsertFastAsync` alone | 79,300–99,900 | 59,100–60,900 |
| Hand-written `COPY` of the same rows | 81,800–100,000 | 60,800–62,800 |
| The same `COPY` into a copy of the table without its two GIN indexes | 106,500–142,800 | 77,000–80,600 |
| The same `COPY` into a copy without any index | 189,500–257,500 | 159,900–165,400 |

- **KopiQueue adds 0–9%** over a hand-written `COPY` of the same rows: building the rows and the notification.
- **The table's indexes take most of the time:** over half. The two GIN indexes, on `args` and `metadata`, take about a quarter. They are part of River's schema, which KopiQueue keeps (NFR-COMP-05), so the driver can't change them.
- **So the rate depends on the server more than on KopiQueue.** On the reference environment's larger server, the target should hold with room to spare; that is to be confirmed there.

## Throughput (NFR-PERF-03)

**The default fetch settings cap one queue at 10,000 jobs a second on each client.** A fetch takes at most `FetchBatchMax` jobs (default 1,000), and fetches from one queue are at least `FetchCooldown` apart (default 100 ms). With 1,000 workers, one client reached 94–99% of that ceiling on CI. So the target sits exactly on the ceiling, and no run can reach it with the defaults.

With either setting raised, the same client went well past the target:

| One client, 2,000 workers | Ceiling | CI | Laptop |
|---|---|---|---|
| Defaults (1,000 workers) | 10,000 | 9,400–9,900 jobs/s | 8,500–8,800 |
| `FetchBatchMax` 2,000 | 20,000 | 16,300–18,700 | 15,100–15,300 |
| `FetchCooldown` 50 ms | 20,000 | 18,200–19,100 | 14,200–14,500 |

**Three clients** with the default settings, each with its own pool as separate processes would have, worked 21,100–26,100 jobs/s on CI: 2.2 and 2.6 times one client, out of a ceiling of 30,000. The runner has 4 vCPUs for the server and the three clients, so CPU limits the scaling there. On the laptop, two runs gave 22,600 and 14,600: too noisy to judge scaling.

**Decided:** the owner kept the defaults and restated NFR-PERF-03 (2026-12-08, task 7.1 part 4). The target now asks for 10,000 jobs/s with fetch settings that allow it. With the defaults, one queue is capped at that rate on each client, and the [configuration page](../wiki/Queues-and-Configuration.md#settings) explains how to raise it. The alternative was to raise a default:
- `FetchBatchMax` 2,000 holds more jobs per fetch and more rows per statement.
- `FetchCooldown` 50 ms means more fetches when a queue is busy, but none extra when it's idle.

## Pickup latency (NFR-PERF-04)

Another client inserts one job at a time into an idle queue, 150–400 ms apart, so each arrives after the fetch cooldown. The time is from the insert's commit to the worker starting.

- **LISTEN/NOTIFY:** p50 0.9–1.1 ms and p99 2.3–6.6 ms on CI, far inside the target.
- **Poll only:** jobs waited up to the interval, as expected. The medians, 53–58 ms at 100 ms and 417–494 ms at 1 s, also meet SQL Server's NFR-PERF-07 target for polling, interval / 2 + 30 ms.

## Idle client (NFR-PERF-06)

One client with nothing to do, after a 10-second warm-up, counted for a minute. It is the only client, so it is also the leader and runs maintenance.

| Statements a second | 1 queue | 5 queues |
|---|---|---|
| Fetch (one a second per queue: the poll interval) | 1.00 | 5.00 |
| Leader's lease renewal (every 5 s) | 0.20 | 0.20–0.22 |
| Scheduler (every 5 s) | 0.18–0.20 | 0.18 |
| Other maintenance: the job and queue cleaners, the queue refresh and one more read | 0.08 | 0.08 |
| **Total** | **1.43–1.48** | **5.40–5.48** |

Each queue polls once a second even with LISTEN/NOTIFY working, as a fallback for a missed notification. A longer `FetchPollInterval` lowers it; notifications still start jobs at once.

## Not done here

- **The reference environment** (8 vCPU, 32 GB, a client on the same network) wasn't available.
- **Server-side costs.** The steps don't read `pg_stat_statements`, which a server may not have.
- **NFR-PERF-05** (allocation per job, with BenchmarkDotNet) and **SQL Server's M7 checks** (NFR-PERF-06 on SQL Server, NFR-PERF-07 on CI hardware) were later parts of task 7.1: see the [allocation](allocation-m7.md) and [SQL Server](sqlserver-m7.md) reports.

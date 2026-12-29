# KopiQueue — Project Plan

**Version:** 0.5 (draft) · **Date:** 2026-11-27 · **Related:** [Requirements](01-requirements.md), [Design](02-design.md)

---

## 1. Summary

The plan delivers KopiQueue 1.0 GA on **PostgreSQL and SQL Server** in **8 milestones over about 28 weeks**.
Each milestone ends with a usable preview package on NuGet.

| Milestone | Weeks | Release | Theme |
|-----------|-------|---------|-------|
| M0 Foundations | 1–2 | — | Repo, CI, build, PostgreSQL and SQL Server test infrastructure, spikes |
| M1 Schema and insert | 3–5 | `0.1.0-alpha` | Migrations, PostgreSQL driver, transactional and bulk insert, EF Core insert, **driver conformance suite** |
| M2 Execution engine | 6–9 | `0.2.0-alpha` | Producers, executors, completer, notifier and LocalWaker, retries, cancel/snooze, hosting |
| M3 Leadership and maintenance | 10–12 | `0.3.0-alpha` | Elector, scheduler, rescuer, cleaners, pause/resume, external cancel |
| M4 Unique and periodic | 13–15 | `0.4.0-beta` | Unique jobs, periodic/cron jobs, admin and query API |
| **M5 SQL Server driver** | 16–18 | `0.5.0-beta` | `KopiQueue.SqlServer` passes the full conformance and integration suites |
| M6 DX and observability | 19–22 | `0.6.0-beta` | Testing package, middleware, events, OTel, health checks, CLI, user guide, **API freeze** |
| M7 Hardening and GA | 23–28 | `1.0.0-rc.1` → `1.0.0` | Performance, soak and chaos tests on both drivers, River compatibility suite, Azure SQL and managed PG checks, security review |

**Why SQL Server comes after M4, not in parallel:** the PostgreSQL driver is the reference implementation (ADR-001).
Building the core against one driver first keeps the abstraction honest. The conformance suite written in M1–M4 then becomes the specification the SQL Server driver must pass.
The SQL Server *risks* are still handled early: spikes 0.9 and 0.10 in M0 proved the hard parts (READPAST under RCSI, the unique-slot index, bulk insert in a caller transaction). The design changes they forced are already in the design doc (§8.1, ADR-011, ADR-014).
Also, the M1 driver interface review includes SQL Server, so nothing PostgreSQL-specific leaks into `IKopiExecutor`.
The **API freeze waits until after M5**, so that lessons from SQL Server can still change the API.

**Team assumption:** 2 senior .NET engineers full time, plus 0.5 FTE for QA, docs and DevRel. With a single engineer, expect about 1.8× the duration.

**Target frameworks:** `net10.0` (LTS) and `net11.0` (current STS). .NET 8 and 9 left support in November 2026.

## 2. Decisions

| Decision | Status | Outcome |
|----------|--------|---------|
| OQ-1 River schema compatibility | **Decided 2026-11-26** | Yes, on PostgreSQL, pinned to one River schema version |
| OQ-3 Licence | **Decided 2026-11-26** | MIT |
| SQL Server support | **Decided 2026-11-26** | In 1.0 scope (FR-DB-*), minimum SQL Server 2019 (OQ-7, proposed) |
| OQ-2 Name and NuGet prefix | **Decided 2026-11-26** | Name `KopiQueue`. Publish first (the first release claims all 8 IDs), then apply for the `KopiQueue.*` prefix reservation once public packages exist (§6.1) |
| Clean-room protocol (ADR-008) | M0 task 0.6 | A written policy in CONTRIBUTING.md |
| OQ-6 Minimum Postgres version | Proposed | 14 |

## 3. Repository structure

```
kopi-queue/
├─ docs/                           # these documents, ADRs, spike reports, user guides
├─ src/
│  ├─ KopiQueue/
│  ├─ KopiQueue.Npgsql/            # Sql/*.sql embedded resources (River-compatible schema)
│  ├─ KopiQueue.SqlServer/         # Sql/*.sql embedded resources (KQ schema)
│  ├─ KopiQueue.Hosting/
│  ├─ KopiQueue.EntityFrameworkCore/
│  ├─ KopiQueue.OpenTelemetry/
│  ├─ KopiQueue.Testing/
│  └─ KopiQueue.Cli/
├─ tests/
│  ├─ KopiQueue.Tests/                   # unit
│  ├─ KopiQueue.TestInfrastructure/      # DB fixtures (env var or Testcontainers), shared conformance suite
│  ├─ KopiQueue.Npgsql.Tests/            # conformance suite + PG-specific tests
│  ├─ KopiQueue.SqlServer.Tests/         # conformance suite + SQL Server-specific tests
│  ├─ KopiQueue.IntegrationTests/        # end to end with host, parameterised by driver
│  └─ KopiQueue.StressTests/             # multi-client, chaos; nightly
├─ spikes/                         # throwaway M0 spike code (not packed)
├─ bench/KopiQueue.Benchmarks/
├─ samples/
│  ├─ MinimalApi.EfCore/           # runs on either database via configuration
│  └─ WorkerService/
├─ Directory.Build.props
├─ Directory.Packages.props
├─ global.json
└─ .github/workflows/
```

## 4. Milestones and work breakdown

Each task lists the requirement IDs it satisfies. Estimates are in engineer-days (ed).

### M0 — Foundations (weeks 1–2)

| # | Task | ed | Req |
|---|------|----|-----|
| 0.1 | Solution skeleton, `Directory.Build.props` (nullable, `TreatWarningsAsErrors`, `AnalysisLevel=latest-recommended`, `IsAotCompatible` on core and drivers) | 1 | NFR-API-01 |
| 0.2 | Central package management, `global.json`, MinVer for versions from git tags | 0.5 | NFR-OPS-03 |
| 0.3 | GitHub Actions: build, unit tests, PostgreSQL matrix (14–18) and SQL Server matrix (2019/2022/2025) via service containers, pack, coverage | 3 | NFR-COMP-02, -02a |
| 0.4 | Test DB fixtures for both databases: an existing server from `KOPI_TEST_PG` / `KOPI_TEST_MSSQL`, otherwise Testcontainers; a database per test class; transaction rollback per test | 3 | §11 Design |
| 0.5 | `PublicApiAnalyzers`, SourceLink, deterministic builds, symbol packages | 0.5 | NFR-API-01, NFR-SEC-05 |
| 0.6 | LICENSE (MIT), CONTRIBUTING.md (clean-room policy), CODE_OF_CONDUCT, SECURITY.md, issue templates | 0.5 | ADR-008 |
| 0.7 | Spike: Npgsql LISTEN/NOTIFY with `NpgsqlDataSource`, reconnect behaviour, PgBouncer behaviour | 2 | FR-EXE-03 |
| 0.8 | Spike: derive River's schema shape at the pinned version by running River's CLI against a scratch DB and introspecting it. Report: [docs/spikes/0.8](spikes/0.8-river-schema-and-unique-keys.md) | 2 | NFR-COMP-05 |
| 0.9 | Spike: SQL Server fetch under READ COMMITTED with RCSI off and on, and from a SNAPSHOT caller; concurrent fetchers never get the same row; lock escalation check | 2 | NFR-REL-06, FR-EXE-01 |
| 0.10 | Spike: SQL Server `unique_slot` computed column and index (ADR-011) under 100 concurrent inserts; SqlBulkCopy inside a caller `SqlTransaction`; poll cost and latency at 100 ms / 1 s | 2 | FR-UNQ-02, FR-INS-04, NFR-PERF-07 |

**Exit criteria:** green CI on both database matrices; spike reports written in `docs/spikes/`; SQL Server performance targets set (NFR-PERF-07).

### M1 — Schema and insert (weeks 3–5) → `0.1.0-alpha`

| # | Task | ed | Req |
|---|------|----|-----|
| 1.1 | Migration framework: embedded versioned up/down SQL, migration tracking, a driver-supplied lock, per-migration transaction | 3 | FR-MIG-01, -06 |
| 1.2 | PostgreSQL migration DDL (River-compatible, pinned `main` v8) with schema and prefix substitution. CI check: KQ-migrated and River-migrated catalogs are identical (`introspect.sql` diff) | 3.5 | §4.1 Design, FR-MIG-05, NFR-COMP-05 |
| 1.3 | `Migrator` API: `MigrateAsync`, `GetVersionsAsync`, `ValidateAsync` | 1 | FR-MIG-02 |
| 1.4 | `IKopiDriver`/`IKopiExecutor`, `DriverCapabilities`, and the Npgsql driver; **interface review against the SQL Server spike findings** | 4 | §8 Design, FR-DB-03 |
| 1.5 | Job model: `IJobArgs`, `[JobKind]`, kind registry, insert options and validation | 2 | FR-DEF-01, FR-INS-05, -09 |
| 1.6 | `InsertAsync` (pooled and caller transaction), with `pg_notify` inside the transaction | 2 | FR-INS-01, -02, -07 |
| 1.7 | `InsertManyAsync` and `InsertManyFastAsync` (COPY) | 3 | FR-INS-04 |
| 1.8 | Insert-only client mode | 1 | FR-INS-08 |
| 1.9 | EF Core insert extension (provider-neutral) | 1.5 | FR-INS-03 |
| 1.10 | `System.Text.Json` serialiser with `JsonSerializerContext` support | 1.5 | §9 Design, NFR-COMP-06 |
| 1.11 | **Driver conformance suite** scaffolding (`DriverConformanceTests<TFixture>`) plus the insert and migration cases | 3 | FR-DB-06, ADR-012 |

**Exit criteria:** an app can migrate the database and enqueue jobs transactionally with Npgsql and EF Core; River can read the rows.

### M2 — Execution engine (weeks 6–9) → `0.2.0-alpha`

| # | Task | ed | Req |
|---|------|----|-----|
| 2.1 | `IWorker<T>`/`Worker<T>`, worker registry, startup validation | 2 | FR-DEF-02, -04, -06 |
| 2.2 | Notifier (dedicated non-pooled LISTEN connection, `Keepalive`, reconnect with background dispose, wake-all resync, quoted schema-qualified channels, `Auto`/`PollOnly`) and **LocalWaker** | 4.5 | FR-EXE-03, FR-DB-04, NFR-REL-04a |
| 2.3 | Producer: fetch loop, cooldown, poll timer, slot semaphore, refetch when a batch is full | 5 | FR-EXE-01..04 |
| 2.4 | Executor: DI scope per job, deserialisation, timeout, outcome classification, error recording | 4 | FR-DEF-03, FR-EXE-05, -07, -08 |
| 2.5 | `JobControl.Cancel`/`Snooze`, retry policy | 2 | FR-ERR-01..04 |
| 2.6 | BatchCompleter and the Async/Inline variants | 4 | FR-EXE-06, NFR-REL-03 |
| 2.7 | `KopiClient` lifecycle, graceful soft and hard stop | 3 | FR-HST-03 |
| 2.8 | `KopiQueue.Hosting`: `AddKopiQueue`, `IHostedService`, options binding and validation | 3 | FR-HST-01, -02, -04 |
| 2.9 | Tests (conformance cases for fetch and complete; integration tests for concurrency, timeouts, retries, shutdown) | 5 | — |
| 2.10 | **River interop suite**: KQ and a River client (Go harness from spike 0.8) on one schema. KQ insert → River works it and vice versa; notifications in both directions; does an insert-only River client notify; leadership channel usage. Removed after M3's clean-room tasks: KQ no longer runs River (ADR-008), and its findings stay in design §4.3 | 2 | NFR-COMP-05 |
| 2.11 | PgBouncer in CI (Docker): transaction mode in poll-only mode, notifier bypass via `NotifierConnectionString`, session mode | 1 | NFR-COMP-04 |

**Exit criteria:** the WorkerService sample processes jobs end to end on PostgreSQL, including in `PollOnly` mode.

### M3 — Leadership and maintenance (weeks 10–12) → `0.3.0-alpha`

| # | Task | ed | Req |
|---|------|----|-----|
| 3.1 | Elector: attempt, renew, resign, leadership channel, safety margin | 3 | FR-MNT-01 |
| 3.2 | Maintenance host and batch loop with jitter | 2 | FR-MNT-07 |
| 3.3 | Scheduler | 2 | FR-SCH-01, -02, FR-MNT-02 |
| 3.4 | Rescuer | 2 | FR-MNT-03 |
| 3.5 | Job cleaner and queue cleaner | 2 | FR-MNT-04, -05 |
| 3.6 | Queue table maintenance, pause/resume via notification **and** polling | 3 | FR-QUE-02..04, FR-ADM-04, FR-DB-05 |
| 3.7 | External job cancel, including the poll-based path | 3 | FR-ERR-06, FR-DB-05 |
| 3.8 | Tests: leader failover, rescue after crash, retention; conformance cases | 4 | — |

**Exit criteria:** a 3-node cluster survives killing the leader; stuck jobs are rescued; pause propagates within the poll interval when notifications are off.

### M4 — Unique and periodic jobs, admin API (weeks 13–15) → `0.4.0-beta`

| # | Task | ed | Req |
|---|------|----|-----|
| 4.1 | Unique key builder and state bitmask (shared by both drivers). Algorithm from spike 0.8; **acceptance: the 22 River golden vectors**; decide DQ-8 (Go-compatible encoding) | 3.5 | FR-UNQ-01, -04, -06 |
| 4.2 | Unique insert with `ON CONFLICT`, the skipped flag, bulk unique insert | 3 | FR-UNQ-02, -03, -05 |
| 4.3 | Periodic jobs (interval and cron via Cronos), time zones, `RunOnStart`, unique per tick | 4 | FR-PER-01..04 |
| 4.4 | Admin API with keyset cursors and transaction variants | 4 | FR-ADM-01..05, FR-ERR-07 |
| 4.5 | Args-level default insert options | 1 | FR-DEF-05 |
| 4.6 | Tests: concurrent unique inserts, periodic jobs across failover, pagination; conformance cases | 3 | — |

**Exit criteria:** UC-3, UC-4 and UC-7 are demonstrated; the conformance suite covers every `IKopiExecutor` operation.

### M5 — SQL Server driver (weeks 16–18) → `0.5.0-beta`

| # | Task | ed | Req |
|---|------|----|-----|
| 5.1 | SQL Server migration DDL (§4.4 Design), `sp_getapplock` locking, schema/prefix substitution, SET-options check | 4 | FR-MIG-*, FR-DB-02 |
| 5.2 | `SqlServerDriver`/executor: connection factory, `SqlTransaction` handling, `JobRow` reader, UTC conversion | 3 | FR-DB-02, FR-INS-02 |
| 5.3 | Insert, fetch and complete statements (§8.1 Design), OPENJSON batches | 5 | FR-EXE-01, -06 |
| 5.4 | Unique insert (`sp_getapplock` guard, `READCOMMITTEDLOCK` reads, `unique_slot`) | 3 | FR-UNQ-*, ADR-011 |
| 5.5 | Batched OPENJSON bulk insert (≤ 1,000 rows/statement) for `InsertManyAsync` / `InsertManyFastAsync` | 1.5 | FR-INS-04, ADR-014 |
| 5.6 | Leader, maintenance, queue and admin statements (`TOP`/`READPAST`, keyset pagination) | 4 | FR-MNT-*, FR-ADM-* |
| 5.7 | Poll-only control paths and EF Core commit interceptor for LocalWaker | 2 | FR-DB-04, -05 |
| 5.8 | Wire the SQL Server fixtures into the conformance, integration and sample suites; fix every failure. Add **plan-shape tests** (seek, no lock escalation) and **pooled-SNAPSHOT-session tests** for every locking statement (spike 0.9 rules) | 4.5 | FR-DB-06, NFR-REL-06 |
| 5.9 | Benchmark OPENJSON vs TVP (DQ-6) and the state column type (DQ-7); reduce busy-fetch cost (about 950 logical reads per 25 jobs in spike 0.10); first SQL Server performance baseline | 2.5 | NFR-PERF-07 |

**Exit criteria:** the conformance and integration suites pass on SQL Server 2019/2022/2025 in CI; both samples run on SQL Server by configuration alone.

### M6 — Developer experience and observability (weeks 19–22) → `0.6.0-beta` + **API freeze**

| # | Task | ed | Req |
|---|------|----|-----|
| 6.1 | Worker and insert middleware pipelines | 2 | FR-EXE-09, FR-INS-10 |
| 6.2 | Error handler hooks | 1 | FR-ERR-05 |
| 6.3 | Event subscriptions | 2 | FR-OBS-01 |
| 6.4 | Logging, metrics and tracing (`db.system.name` attribute per driver) | 3 | FR-OBS-02..04 |
| 6.5 | `KopiQueue.OpenTelemetry` and health checks, including notifier health (connected, last reconnect) | 1.5 | FR-OBS-05, NFR-REL-04a |
| 6.6 | `KopiQueue.Testing`: assertions, `TestWorker`, fake client (works on both drivers) | 4 | FR-TST-01..03 |
| 6.7 | CLI `kopi` with `--provider`, EF migration helper for both providers, migrate-on-startup option | 3.5 | FR-MIG-03, -04, -07 |
| 6.8 | User guide in the GitHub wiki, including database pages: "PostgreSQL" and "SQL Server / Azure SQL" (polling latency, isolation, permissions) | 6 | NFR-API-03, -04 |
| 6.9 | API review; commit `PublicAPI.Shipped.txt` | 2 | NFR-API-01 |

**Exit criteria:** the public API is frozen.

### M7 — Hardening and GA (weeks 23–28) → `1.0.0-rc.1` → `1.0.0`

| # | Task | ed | Req |
|---|------|----|-----|
| 7.1 | Benchmarks and tuning on both drivers | 8 | NFR-PERF-01..07 |
| 7.2 | Stress and chaos suite on both drivers (killed connections and processes, DB restart, SQL Server failover); **72 h soak per driver before GA** | 6 | NFR-REL-01..06 |
| 7.3 | River compatibility goldens: one suite for the catalog (every version up and down), the state bitmask, the unique-key vectors, notification channels and payloads, and the job rows each outcome leaves. No River client, CLI or River UI is run (ADR-008) | 4 | NFR-COMP-05 |
| 7.4 | Managed-service verification: RDS, Azure Flexible, Neon/Supabase, PgBouncer; **Azure SQL Database and Managed Instance** | 4 | NFR-COMP-02a, -04 |
| 7.5 | Trimming and Native AOT validation | 2 | NFR-COMP-06 |
| 7.6 | Security review on both drivers | 2.5 | NFR-SEC-01..05 |
| 7.7 | Docs polish, upgrade guide, Hangfire/Quartz migration guides, CHANGELOG | 3 | NFR-API-03 |
| 7.8 | Bug-fix buffer | 6 | — |
| 7.9 | Fetch settings per queue: poll interval and cooldown ([#185](https://github.com/sujanto-gaws/KopiQueue/issues/185)) | 1 | FR-QUE-06 |
| 7.10 | Generated API reference, covering every public member ([#196](https://github.com/sujanto-gaws/KopiQueue/issues/196)) | 2 | NFR-API-03 |
| 7.11 | Check the other time settings for values too long for .NET timers, and handle any problems found ([#202](https://github.com/sujanto-gaws/KopiQueue/issues/202)) | not estimated | FR-DEF-04, FR-EXE-05, FR-HST-02, FR-HST-03, FR-MNT-01, FR-MNT-02 |
| 7.12 | Handle retention and rescue times that are too long for the database ([#204](https://github.com/sujanto-gaws/KopiQueue/issues/204)) | not estimated | FR-MNT-03, FR-MNT-04, FR-MNT-05, FR-HST-02 |
| 7.13 | Don't let a cancellation callback that throws make `JobCancelAsync` fail after the cancel is saved ([#210](https://github.com/sujanto-gaws/KopiQueue/issues/210)) | not estimated | FR-ERR-06, FR-EXE-08 |
| 7.14 | Don't let a cancellation callback that throws at a job's timeout end the process ([#211](https://github.com/sujanto-gaws/KopiQueue/issues/211)) | not estimated | FR-EXE-05, FR-EXE-08 |
| 7.15 | Make the fetch and queue maintainer loops wait before retrying when their wait fails ([#212](https://github.com/sujanto-gaws/KopiQueue/issues/212)) | not estimated | FR-EXE-03, NFR-REL-04 |

**Other open issues** (not tasks, and not estimated):

- [#195](https://github.com/sujanto-gaws/KopiQueue/issues/195): the scheduler's on-time test failed once, locally on SQL Server 2025. The cause isn't known, and the failure message was lost. If it fails again, save the evidence before rerunning it.
- [#197](https://github.com/sujanto-gaws/KopiQueue/issues/197): on the SQL Server 2025 version tested locally, Query Store doesn't record delete-many's statements, so the plan-shape tests can't check its delete there, as design §8.1 rule 5 asks. Its `FORCESEEK` hint still rules out a scan. CI's 2025 version hasn't been checked.

**Exit criteria:** the acceptance criteria in §9 of [Requirements](01-requirements.md) are met.

### Post-1.0 backlog (P2, not scheduled)

- SQL Server Service Broker notifier (FR-DB-07, OQ-8).
- Native `json` column type on SQL Server 2025 / Azure SQL (OQ-7).
- SQL Server bulk insert through a table-valued parameter, as an opt-in: about 1.4 times faster for 1,000-job statements, but needs a table type and `EXECUTE` on it (DQ-6, [benchmarks](benchmarks/sqlserver-m5.md)).
- SQLite driver (OQ-4). Dashboard (OQ-5).
- FR-QUE-05, FR-HST-05, FR-DEF-07, FR-EXE-10, FR-MNT-06, FR-TST-04.
- Workflows, sequences, concurrency limits (NG3; reconsider after adoption).

## 5. Effort roll-up

| Milestone | ed |
|-----------|----|
| M0 | 16.5 |
| M1 | 25.5 |
| M2 | 35.5 |
| M3 | 21 |
| M4 | 18.5 |
| M5 | 29.5 |
| M6 | 25 |
| M7 | 38.5 |
| **Total** | **≈ 210 ed** |

At 2 FTE that is about 105 working days, or 21 weeks, of pure task time. The 28-week schedule leaves about 25% slack. Tasks 7.11 to 7.15 aren't estimated yet, so they aren't included.
Adding SQL Server costs about 44 ed and 4 calendar weeks compared with plan v0.1.

## 6. Engineering practices

| Area | Practice |
|------|----------|
| Branching | Trunk-based. Short-lived feature branches. Squash merge. Conventional Commits |
| Reviews | One approving review required. Two for SQL, public API or concurrency changes. SQL changes need a reviewer who knows that database |
| Definition of done | Code, tests (conformance cases for any new executor operation, **green on both drivers** once M5 is done), XML docs, a CHANGELOG entry, requirement IDs in the PR description |
| Quality gates | Analyzers clean, `PublicAPI.Unshipped.txt` updated, coverage does not drop, no new AOT/trim warnings |
| Versioning | SemVer from git tags (MinVer). Schema versions are tracked per driver, with a documented mapping to package versions |
| Releases | Tag on `main` → full CI → the tested packages are pushed to NuGet (trusted publishing), then a GitHub release is created. See §6.1. No author signing: nuget.org adds its repository signature |
| Supply chain | Central package management, Dependabot, vulnerable-package check, a CycloneDX SBOM per release |

### 6.1 Publishing to NuGet

Releases are published by [`.github/workflows/publish.yml`](../.github/workflows/publish.yml):

1. **Trigger:** a tag `vX.Y.Z` or `vX.Y.Z-pre.N` pushed on a commit on `main`. MinVer sets the package version from the tag.
2. **Checks:** the workflow runs the full CI ([`ci.yml`](../.github/workflows/ci.yml): build, pack, API reference, PostgreSQL 14–18, SQL Server 2019–2025) as a reusable workflow. It then publishes **the exact `.nupkg` files CI built and tested**; nothing is rebuilt. Two guards run before the push:
   - the tag must be on `main`;
   - all 8 package IDs must exist at the tag's version.
3. **Provenance (NFR-SEC-05, task 7.6):** `actions/attest-build-provenance` records, for each `.nupkg` and `.snupkg`, a statement signed with the workflow's GitHub identity through Sigstore: these bytes came from this repository, workflow and commit. No key or certificate is involved. Each package also carries an SPDX 2.2 SBOM at `_manifest/spdx_2.2/manifest.spdx.json`, made at pack time by `Microsoft.Sbom.Targets`; CI checks that every package has one that names it (`tools/check-sbom.py`).
4. **Push:** to nuget.org, with symbol packages, using `--skip-duplicate`, so a re-run after a partial failure is safe. Then a GitHub release is created, with generated notes and the packages and symbol packages attached. A tag containing `-` is marked as a prerelease.
5. **Gate:** the `publish` job runs in the GitHub environment `nuget`. Required reviewers on that environment turn every release into a one-click approval.
6. **Documentation site:** [`docs-site.yml`](../.github/workflows/docs-site.yml) builds the API reference from the latest release's packages, and the user guide of every release from its tag, and publishes them to GitHub Pages. If that fails, the packages are already published, so run the workflow by hand. See [The documentation site](README.md#the-documentation-site).

**GitHub Pages, one-time setup.** Until this is done, publishing the documentation site fails, but the packages aren't affected:

1. In *Settings*, *Pages*, set *Source* to *GitHub Actions*.
2. In *Settings*, *Environments*, open `github-pages`, or create it if it isn't there. Limit deployments to selected branches and tags, and allow the branch `main` and the tags `v*`. Releases deploy from their tag, so they need the tag rule. Changes to the user guide deploy from `main`.

**Credentials.** No long-lived key is needed once trusted publishing works:

| Option | Setup |
|--------|-------|
| **Trusted publishing** (preferred) | On nuget.org, open your profile, then *Trusted Publishing*, and add a policy: owner `sujanto-gaws`, repository `KopiQueue`, workflow file `publish.yml`, environment `nuget`. In GitHub, set the **repository variable** `NUGET_USER` to the nuget.org profile name (not the email address). The workflow then exchanges its OIDC token for an API key that is valid for 1 hour |
| API key (fallback) | Create a nuget.org API key with only *Push new packages and package versions* rights, glob `KopiQueue*`, and the shortest expiry that is practical. Store it as the **environment secret** `NUGET_API_KEY` on `nuget`. Used only when `NUGET_USER` is not set. Delete it once trusted publishing has succeeded |

nuget.org's documentation does not say whether a trusted publishing policy covers the *first* push of a brand-new package ID. If the first release fails at the push step, use the API-key fallback for that one release.

**Release checklist**

1. `main` is green. `CHANGELOG.md` is updated, the user guide's install commands and `Home.md` name the version being released (see [The user guide](README.md#the-user-guide)), and `PublicAPI.Unshipped.txt` entries move to `Shipped` for stable releases. The API freeze (task 6.9) already moved the entries that existed then, so for 1.0.0 only later additions are left to move.
2. Tag and push: `git tag v0.1.0-alpha.1 && git push origin v0.1.0-alpha.1`.
3. If the environment has reviewers, approve the `publish` run.
4. Check the packages on nuget.org. Validation and indexing take a few minutes.
5. Check the provenance: download a package from the GitHub release and run `gh attestation verify KopiQueue.<version>.nupkg --repo sujanto-gaws/KopiQueue`. Use the release's file: nuget.org adds its repository signature to each package, which changes its bytes, so a package downloaded from nuget.org won't match.
6. Check that the [API reference](https://sujanto-gaws.github.io/KopiQueue/) shows the new version. If it doesn't, publish it again (see [The API reference](README.md#the-api-reference)).
7. Check that the [user guide](https://sujanto-gaws.github.io/KopiQueue/guide/) opens the new version's pages, and that the version menu lists it. Nothing is copied by hand: the site builds the pages from the tag (see [The documentation site](README.md#the-documentation-site)).

**Versions are permanent.** A published version cannot be deleted, only unlisted, and its number can never be reused. A broken release is fixed by publishing the next version.

**Package names and the prefix (OQ-2).** The first release claims all 8 IDs: `KopiQueue`, `.Npgsql`, `.SqlServer`, `.Hosting`, `.EntityFrameworkCore`, `.OpenTelemetry`, `.Testing` and `.Cli`. Once there are public packages, which are the evidence nuget.org's criteria ask for, apply for the `KopiQueue.*` prefix reservation (email account@nuget.org) to block look-alike IDs and get the verified mark. The planned first release is `0.1.0-alpha.1` at the end of M1. An earlier placeholder prerelease is only worth it if a squatter appears.

## 7. Test strategy

| Suite | Runs | Scope | Target |
|-------|------|-------|--------|
| Unit | Every PR | Pure logic with `FakeTimeProvider` | < 30 s |
| Driver conformance | Every PR: PG 14–18 and SQL Server 2019/2022/2025. Nightly: Azure SQL | Every executor operation; transaction rollback per test | < 3 min per database version |
| Integration | Every PR (PG 18 + SQL Server 2022), nightly (full matrix) | Host with real producers, completer and elector | < 5 min per driver |
| Stress/chaos | Nightly, plus 72 h per driver before GA | Multi-process clients, kill -9, killed sessions (`pg_terminate_backend` / `KILL`), DB restart; invariant checker | No invariant violations |
| River compatibility | Every PR | Against recorded River v0.51.2 goldens: the catalog per migration version, the state bitmask, the unique-key vectors, notification channels and payloads, the job row each outcome leaves, and queue rows (task 7.3). River itself is never run (ADR-008) | Pass |
| Native AOT | Every PR: PostgreSQL 18 and SQL Server 2022, on net10.0 and net11.0 | `tests/KopiQueue.AotSmoke` published with `PublishAot`, its warnings checked, the executable run (task 7.5, NFR-COMP-06) | No trim or AOT warning from KopiQueue; every check passes |
| Benchmarks | Weekly and before each release | BenchmarkDotNet plus `kopi bench`, per driver | Regressions > 10% fail the release checklist |

**Local development:** tests read `KOPI_TEST_PG` / `KOPI_TEST_MSSQL` connection strings for existing local servers. When these are unset they start Testcontainers, which needs Docker.

**Invariants checked by the stress suite** (both drivers):

1. No job id is ever executing on two clients at once.
2. Every inserted job ends up finalised or still retryable. None is lost.
3. `finalized_at` is consistent with the job state.
4. There is at most one leader at any time, apart from the documented overlap window.
5. There is never more than one occupied row per unique key.

## 8. Risks

| # | Risk | Likelihood | Impact | Mitigation |
|---|------|-----------|--------|------------|
| R1 | Licence contamination from MPL-2.0 River code | Low | High | Clean-room policy; schema derived by introspection (spike 0.8); legal review |
| R2 | The River schema changes upstream | Medium | Medium | A pinned schema version; nightly compatibility suite |
| R3 | LISTEN/NOTIFY is unreliable in some hosted PostgreSQL environments | High | Medium | First-class `PollOnly` mode, documented and tested |
| R4 | Performance targets missed | Medium | Medium | Benchmarks from M2; batch completer; prepared statements |
| R5 | Concurrency bugs (double execution, lost jobs) | Medium | High | DB-enforced invariants, chaos suite, two reviewers |
| R6 | Table and index bloat (PG) or fragmentation (SQL Server) at high throughput | Medium | Medium | Cleaner batches, filtered indexes, optional reindexer, documented tuning |
| R7 | API churn after previews | Medium | Medium | API freeze at M6 (after SQL Server), `[Experimental]` seams |
| R8 | Scope creep | High | Medium | NG3 explicit; changes go through the requirements doc |
| R9 | Team capacity (bus factor of 2; two databases to know deeply) | Medium | High | ADRs, paired reviews, per-database docs pages |
| R10 | **SQL Server locking semantics** (READPAST under RCSI/SNAPSHOT, lock escalation, deadlocks between fetch and completer) | Medium → **Low** after spikes 0.9/0.10 | High | Done: READPAST verified under RCSI on and off; pool-leaked SNAPSHOT handled by a batch-scoped SET; plan flip and escalation fixed with FORCESEEK and a 2,000-row cap; no deadlocks seen. Remaining: plan-shape tests (5.8), deadlock retry (1205), chaos suite, Azure SQL check |
| R11 | **SQL Server pickup latency** from cross-process polling disappoints users | Medium | Medium | LocalWaker plus EF interceptor; poll interval down to 100 ms; documented trade-off; Service Broker on the post-1.0 backlog |
| R12 | Driver abstraction leaks PostgreSQL assumptions and SQL Server needs core changes late | Medium | High | SQL Server spikes in M0; interface review in M1; conformance suite from M1; API freeze after M5 |

## 9. Communication and governance

- **Weekly:** a 30-minute sync covering milestone burn-down, blockers and decisions. Decisions are recorded as ADRs.
- **Per milestone:** a demo of the samples on each supported database, a preview release and a retro.
- **Requirement changes:** a PR against `01-requirements.md` that bumps the doc version and updates this plan.

## 10. Immediate next steps

1. ~~Reserve the `KopiQueue` NuGet prefix~~ → **publish first, reserve later** (OQ-2, §6.1). Publish workflow added. Before the first release:
   - create the nuget.org account or organization;
   - add the trusted publishing policy and the `NUGET_USER` variable (`NUGET_USER` set 2026-11-26);
   - ~~create the `nuget` environment~~ (done 2026-11-26).
   First release: `v0.1.0-alpha.1` at the end of M1 ([#81](https://github.com/sujanto-gaws/KopiQueue/issues/81)).
2. ~~M0 tasks 0.1–0.6~~: **done 2026-11-26.** Solution skeleton (8 src projects, `net10.0;net11.0`), central packages, MinVer, PublicApiAnalyzers, repo-local `nuget.config`, CI workflow, DB fixtures, licence and contributor docs. Tests run on Microsoft.Testing.Platform (xunit.v3 4.x requires it). CI first ran green on 2026-11-26 (github.com/sujanto-gaws/KopiQueue).
3. ~~Spikes 0.9–0.10 (SQL Server)~~: **done 2026-11-26** ([0.9](spikes/0.9-sqlserver-fetch-and-locking.md), [0.10](spikes/0.10-sqlserver-unique-bulk-poll.md)). Design updated (§8.1, ADR-011 revised, ADR-014), NFR-PERF-07 set.
4. ~~Spikes 0.7–0.8 (PostgreSQL)~~: **done 2026-11-26** ([0.7](spikes/0.7-npgsql-listen-notify.md), [0.8](spikes/0.8-river-schema-and-unique-keys.md)). River schema pinned at `main` v8 (v0.51.2); unique-key algorithm reconstructed and verified on 22 golden vectors; notifier rules (non-pooled, Keepalive, resync). Design updated (§3, §4.1, §4.3, §5.6, §7, ADR-002, DQ-4 closed, DQ-8 new). **PgBouncer not run** (no Docker): moved to task 2.11.
5. ~~M0~~: **done**; the PgBouncer check moved to M2 (task 2.11).
6. ~~M1 tasks 1.1–1.11~~: **done 2026-11-26** (migrations, Npgsql driver, insert and bulk insert, EF Core insert, args serialisation, conformance suite; DQ-2 closed). `CHANGELOG.md` cut for `0.1.0-alpha.1`. Released as `v0.1.0-alpha.1` on 2026-11-26 ([#81](https://github.com/sujanto-gaws/KopiQueue/issues/81)).
7. ~~M2 tasks 2.1–2.11~~: **done 2026-11-26** (#108–#118). `0.2.0-alpha.1` was skipped ([#82](https://github.com/sujanto-gaws/KopiQueue/issues/82), not planned): the executor, job control and completer (#111–#113) were written after reading River's source, are disclosed, and wait for a clean-room rewrite by another contributor. The next release (`v0.3.0-alpha.1`, [#83](https://github.com/sujanto-gaws/KopiQueue/issues/83)) waits for that rewrite too.
8. **Clean-room, 2026-11-27 ([#123](https://github.com/sujanto-gaws/KopiQueue/pull/123)):** River is a reference only. KQ's tests and CI no longer run a River client, River's CLI or River UI; compatibility is checked against recorded goldens (task 7.3 rewritten, acceptance criterion 6, OQ-5).
9. **M3: done 2026-11-27.**
   - Done 2026-11-27: 3.1 elector (#119), 3.2 maintenance host (#120), the queue cleaner of 3.5 (#121), 3.6 queues and pause/resume (#122). Of 3.8: the leadership, queue and pause tests, and a 3-node cluster that survives killing the leader's process (#127). The pause exit criterion is met.
   - Done from the behaviour specs in design §5.7–5.8 (#129–#132), by a clean-room contributor: 3.3 scheduler (#136), 3.4 rescuer with the rescue-after-crash test of 3.8 (#137), the job cleaner of 3.5 with its retention tests of 3.8 (#138), and 3.7 external cancel with its tests of 3.8 (#139). The exit criterion "stuck jobs are rescued" is met.
10. **M4: done 2026-11-27.**
   - Done 2026-11-27: 4.1 unique key builder and state bitmask, with DQ-8 closed (#140), 4.2 unique insert, single and in bulk (#141), 4.3 periodic jobs, with DQ-5 closed (#142), 4.4 the admin API with keyset cursors and transaction variants (#143), 4.5 args-level default insert options (#144), and 4.6 the M4 test sweep, with the bulk unique insert deadlock fixed (#145).
   - Exit criteria met: UC-3 across a killed leader, UC-4 with concurrent single and bulk inserts, UC-7 through the transaction variants; the conformance suite calls every `IKopiExecutor` operation, which `ConformanceCoverageTests` keeps true.
   - `CHANGELOG.md` cut for `0.4.0-beta.1`, which also lists M2 and M3, never released. The release issue ([#84](https://github.com/sujanto-gaws/KopiQueue/issues/84)) is closed; tagging `v0.4.0-beta.1` publishes it.
11. **M5: done 2026-11-28.**
   - Exit criteria met: the conformance and integration suites pass on SQL Server 2019, 2022 and 2025 in CI, and both samples run on SQL Server by configuration alone.
   - Done 2026-11-27: 5.1 the SQL Server migration line, the `sp_getapplock` migration lock, schema and prefix substitution, and the session-options check ([#47](https://github.com/sujanto-gaws/KopiQueue/issues/47)). `SqlServerDriver` exists with `CreateMigrator()`.
   - Done 2026-11-28: 5.2 `SqlServerDriver` is an `IKopiDriver`: poll-only capabilities, executors on pooled connections or a caller's `SqlTransaction`, the session check on every session, and the job and queue row readers with UTC times ([#48](https://github.com/sujanto-gaws/KopiQueue/issues/48)). It reads jobs by ID and queues by name; the other operations throw `NotSupportedException` naming the task that adds them (5.3-5.7).
   - Done 2026-11-28: 5.3 insert, fetch and complete on SQL Server, as OPENJSON batches of up to 1,000 rows, with larger batches split in one transaction ([#49](https://github.com/sujanto-gaws/KopiQueue/issues/49)).
     - The fast insert path came with it, because on SQL Server it is the same batched insert without reading rows back (ADR-014). Task 5.5 keeps the throughput check against spike 0.10 and any statement tuned for it.
     - The 23 conformance cases for insert, fetch and complete pass on SQL Server 2019, run locally through a temporary fixture. Task 5.8 adds the real one. Its committed-jobs count must read with `READPAST`, because SQL Server's locking READ COMMITTED waits on a caller's uncommitted rows where PostgreSQL's MVCC does not.
   - Done 2026-11-28: 5.4 unique inserts on SQL Server ([#50](https://github.com/sujanto-gaws/KopiQueue/issues/50)). Each batch takes a transaction-owned `sp_getapplock` per key, in key order, then reads the holders with `READCOMMITTEDLOCK`. 8 of the 9 unique conformance cases pass locally; the ninth needs `JobCancelAsync` (task 5.6), and `SqlServerUniqueTests` covers its scenario with a direct state change.
   - Done 2026-11-28: 5.5 bulk insert throughput on SQL Server ([#51](https://github.com/sujanto-gaws/KopiQueue/issues/51)). The fast path now has its own statement without `OUTPUT`. Locally it inserts about 30,000–31,800 jobs/s, and `InsertManyAsync` about 26,500, on the full schema. Spike 0.10's higher figure came from a table without the `ISJSON` checks and two of the indexes (design §8.1). A test checks that a large insert in an open caller transaction holds row locks only and blocks no fetcher.
   - Done 2026-11-28: 5.6 leader, maintenance, queue and admin statements on SQL Server ([#52](https://github.com/sujanto-gaws/KopiQueue/issues/52)). Every executor operation except `JobListCancelAttemptedAsync` (task 5.7) now runs on SQL Server. The core caps the scheduler's batch at `MaxRowsPerStatement`. Locally, 102 of the 107 conformance cases pass with READ_COMMITTED_SNAPSHOT on; the other five need task 5.7.
     - With READ_COMMITTED_SNAPSHOT off, one more fails: `Schedule_skips_a_job_another_transaction_holds...` reads the held row with `JobGetByIdAsync` while the other transaction still holds it, and SQL Server's locking READ COMMITTED waits for it. Task 5.8 should run the suite with RCSI on, or move that read after the holder ends, along with the `READPAST` count noted above.
   - Done 2026-11-28: 5.7 poll-only control paths and the EF Core commit interceptor ([#53](https://github.com/sujanto-gaws/KopiQueue/issues/53)). Every executor operation now runs on SQL Server. Cancels and pauses from other clients take effect within the poll interval, tested end to end. `AddKopiQueueCommitInterceptor()` wakes the inserting client's producers when an EF Core transaction with jobs commits. Locally the whole conformance suite passes on SQL Server with READ_COMMITTED_SNAPSHOT on; with it off, only the schedule case noted above fails.
   - 5.8 ([#54](https://github.com/sujanto-gaws/KopiQueue/issues/54)) is delivered in four parts:
     - Done 2026-11-28, part 1: the conformance suite runs on SQL Server with READ_COMMITTED_SNAPSHOT off, with it on, and with SNAPSHOT callers and pooled sessions, and passes all three. Pooled-SNAPSHOT-session tests and plan-shape tests were added. Every statement now sets READ COMMITTED for its batch, and the two deletes force their seek. The schedule case reads the held row through its holder.
     - Done 2026-11-28, part 2: the client-level integration tests moved into 14 suites shared by both drivers (design §11), 62 cases, and SQL Server passes them. The four that need LISTEN/NOTIFY skip there. The insert-notification, `pg_stat_activity`, jsonb, leader-kill and hosting tests stay PostgreSQL-only; hosting moves with part 3.
     - Done 2026-11-28, part 3: `UseSqlServer` for `KopiQueueBuilder` (a connection string, or a function of the services), the hosting tests shared by both drivers, and the WorkerService sample on SQL Server by configuration alone (`Sample:Database=SqlServer`).
     - Done 2026-11-28, part 4: the `MinimalApi.EfCore` sample. An ASP.NET Core minimal API saves orders with EF Core and inserts their jobs in the same transaction, with the commit interceptor, on PostgreSQL or SQL Server by configuration alone (`Sample:Database`).
   - Done 2026-11-28: 5.9 SQL Server benchmarks ([#55](https://github.com/sujanto-gaws/KopiQueue/issues/55), [report](benchmarks/sqlserver-m5.md)). `bench/KopiQueue.Benchmarks` measures through the driver: per-statement server cost from the plan cache, bulk insert, end-to-end throughput and pickup latency, plus DQ-6 and DQ-7. `bench.yml` runs it weekly on SQL Server 2019, 2022 and 2025.
     - Busy-fetch cost: 750 logical reads per 25 jobs through the driver (spike 0.10's 950 was on its own table), now 545. Completing 25 went from 909 to 554. The unique index is filtered to jobs with a key, and the complete statement skips its second query when every job changed.
     - DQ-7 closed (`varchar(16)`). DQ-6 closed by the owner (OPENJSON). A table-valued parameter is about 1.4 times faster for 1,000-job inserts, but adds a table type and a permission. It is in the post-1.0 backlog as an opt-in.
     - NFR-PERF-07: its insert target was revised to ≥ 20,000 jobs/s with 60-byte args, and all four targets are met on CI for SQL Server 2019, 2022 and 2025. On the development machine, batched insert is at 18,000 to 22,000 jobs/s, varying between runs. CI numbers come from `bench.yml`.
   - `CHANGELOG.md` cut for `0.5.0-beta.1`. `v0.5.0-beta.1` is tagged at `cf3f187`; its publish run succeeded on 2026-11-28, and the release issue ([#85](https://github.com/sujanto-gaws/KopiQueue/issues/85)) is closed. `v0.4.0-beta.1` is tagged at `2e88bb7`, but its publish run was cancelled.
12. **M6: done 2026-11-30.**
   - Done 2026-11-29: 6.1 worker and insert middleware pipelines ([#56](https://github.com/sujanto-gaws/KopiQueue/issues/56)). `IWorkerMiddleware` wraps each attempt inside its timeout and DI scope; `IJobInsertMiddleware` wraps each single, bulk or fast insert and may change the jobs' options before they are validated. Both register on `KopiClientOptions` or the builder, the first outermost (design §5.2, §6.4). Insert middleware also runs for periodic jobs, as a follow-up that closed DQ-9 (design §6.4).
   - Done 2026-11-29: 6.2 error handler hooks ([#57](https://github.com/sujanto-gaws/KopiQueue/issues/57)). `IJobErrorHandler` hears about every failed attempt, with its exception and whether it came from the worker, a timeout or setup (no worker, bad args, a worker that cannot be built), and may cancel the job instead of retrying or discarding it (design §5.2).
   - Done 2026-11-29: 6.3 event subscriptions ([#58](https://github.com/sujanto-gaws/KopiQueue/issues/58)). `Subscribe(kinds)` returns a bounded channel of `JobCompleted`, `JobFailed`, `JobCancelled`, `JobSnoozed`, `QueuePaused` and `QueueResumed` events for this client, published after the outcome is stored, with the stored row and queue-wait, run and complete durations (design §10).
   - Done 2026-11-29: 6.4 part 1, logging and metrics ([#59](https://github.com/sujanto-gaws/KopiQueue/issues/59)). A unit test pins every log event's ID, level and name, and design §10 now lists the ID ranges in use. The `KopiQueue` meter has §10's instruments plus `kopi.jobs.started`, each with the driver's `db.system.name`.
   - Done 2026-11-29: 6.4 part 2, tracing ([#59](https://github.com/sujanto-gaws/KopiQueue/issues/59)). The `KopiQueue` activity source has spans for inserts, attempts and maintenance batches. An insert saves its W3C trace context in the job's metadata, and each attempt starts its own trace with a link to it. `StartAsync` keeps the trace that starts the client out of its background work (design §10).
   - Done 2026-11-29: 6.5 `KopiQueue.OpenTelemetry` and health checks ([#60](https://github.com/sujanto-gaws/KopiQueue/issues/60)). `AddKopiQueueInstrumentation()` collects the spans and metrics, and needs only `OpenTelemetry.Api`. `AddHealthChecks().AddKopiQueue()` adds checks for the database, the producers and the notifier, which is degraded rather than unhealthy while disconnected and reports its last reconnect. Design §10 has the rules.
   - Done 2026-11-29: 6.6 part 1, insertion assertions ([#61](https://github.com/sujanto-gaws/KopiQueue/issues/61)). `KopiQueue.Testing` has `RequireInsertedAsync`, `RequireManyInsertedAsync` and `RequireNotInsertedAsync`, with predicates on the typed job. They work on both databases and inside the caller's transaction (design §11.1).
   - Done 2026-11-29: 6.6 part 2, the worker harness ([#61](https://github.com/sujanto-gaws/KopiQueue/issues/61)). `TestWorker.Create` makes a harness that runs one job through the real insert path and executor, either in memory or in the caller's transaction on either database. It can run a new job or a stored one, and returns the outcome, the row and any exception. A new driver operation, `JobStartAsync`, starts one job by ID (design §11.1).
   - Fixed 2026-11-30: a cancel that arrived while the fetch that took its job was still in progress was missed (FR-ERR-06, task 3.7). Found by reading the code for the API review, and reproduced on both databases. The producer now remembers it and cancels the job's token before the worker starts (design §5.8).
   - Fixed 2026-11-30: on a small SQL Server jobs table, batch complete and the rescue scanned the table and locked other jobs. A save could wait for another transaction, and a fetch could skip an available job. Found from a CI failure on the 0.6 release PR, and reproduced on SQL Server 2019. Both now seek, and so does the scheduler's update (design §8.1).
   - Done 2026-11-30: 6.6 part 3, the fake client ([#61](https://github.com/sujanto-gaws/KopiQueue/issues/61)). `FakeKopiClient` inserts through the real client into memory, with unique jobs, and records the transaction each job was given. It can't follow commits and rollbacks, and supports only inserts, `JobGetAsync` and `Subscribe`. The insertion assertions work on it, and a shared suite compares its jobs with both databases' (design §11.1). This completes 6.6.
   - Done 2026-11-30: 6.7 the `kopi` tool, the EF Core migration helper and migrate-on-startup ([#62](https://github.com/sujanto-gaws/KopiQueue/issues/62)). `kopi migrate get` and the helper share one renderer, which needs no connection and also records each version, so `KopiMigrator` sees a schema installed either way. A test of the PostgreSQL line showed that version 4 must be committed before version 6 (55P04), so the helper runs version 4 outside EF Core's transaction, and `get` warns about it (design §8).
   - Drafted 2026-11-30: 6.8 the user guide ([#63](https://github.com/sujanto-gaws/KopiQueue/issues/63)), as GitHub wiki pages in `docs/wiki/`. The hello world has 25 lines (NFR-API-04). Testing the database permissions they list is part of task 7.6 (NFR-SEC-04).
   - Done 2026-11-30: 6.8, the XML docs that users see no longer have internal references such as `FR-INS-01` ([#63](https://github.com/sujanto-gaws/KopiQueue/issues/63)). Internal code keeps them, and `CONTRIBUTING.md` has the rule.
   - Done 2026-11-30: 6.8, the user guide is published in the [GitHub wiki](https://github.com/sujanto-gaws/KopiQueue/wiki), before 0.6 as the owner decided. The owner also decided that its list of the main types is enough of an API reference for 0.6. A generated one is task 7.10, for 1.0 (NFR-API-03).
   - Decided 2026-11-30 by the owner, for the API review ([#64](https://github.com/sujanto-gaws/KopiQueue/issues/64)): pauses and external cancels keep their behaviour, and the requirements now describe it. A fetch in progress may still take jobs after a pause (FR-QUE-03). Without notifications, the limit on pauses, resumes and cancels reaching other clients includes the polling reads (FR-QUE-04, FR-DB-05). See design §3.8 and §5.8.
   - Done 2026-11-30: 6.9 part 1, the API review ([#64](https://github.com/sujanto-gaws/KopiQueue/issues/64)). The owner approved its changes: bulk deletes without a filter must ask for all jobs, bulk inserts have separate overloads for the caller's transaction, migrating down needs a target, `QueueListAsync` returns a cursor, and some types were renamed or made smaller. Design §6.3 has the rules that keep the API compatible after the freeze.
     - FR-EXE-07: 1.0 provides the client to workers through dependency injection, in hosted apps. A test on both databases covers it.
     - FR-QUE-06 had no task. It's now task 7.9 ([#185](https://github.com/sujanto-gaws/KopiQueue/issues/185)), and only adds optional properties, so it can follow the freeze.
   - Done 2026-11-30: 6.9 part 2, the API freeze ([#64](https://github.com/sujanto-gaws/KopiQueue/issues/64)). All 994 entries moved to the `PublicAPI.Shipped.txt` files. 275 of them are the experimental driver API and keep their `[KQ0001]` marker. `KopiQueue.Cli` is a tool and has no public API. `CONTRIBUTING.md` has the rules for changing the API. This completes 6.9, and M6's API freeze.
   - `CHANGELOG.md` cut for `0.6.0-beta.1` (release issue [#86](https://github.com/sujanto-gaws/KopiQueue/issues/86)). `v0.6.0-beta.1` is tagged at `1aed7ea`; its publish run succeeded on 2026-11-30. All 8 packages are on NuGet. The notes saying that 0.6 isn't released are removed from `docs/wiki/`.
13. **M7, in progress.**
   - Done 2026-12-08: 7.1 benchmarks and tuning on both drivers ([#65](https://github.com/sujanto-gaws/KopiQueue/issues/65)), in four parts: PostgreSQL ([#233](https://github.com/sujanto-gaws/KopiQueue/pull/233)), SQL Server on CI ([#234](https://github.com/sujanto-gaws/KopiQueue/pull/234)), allocation ([#235](https://github.com/sujanto-gaws/KopiQueue/pull/235)), and tuning ([#236](https://github.com/sujanto-gaws/KopiQueue/pull/236), [#237](https://github.com/sujanto-gaws/KopiQueue/pull/237)). The reports are in [`benchmarks/`](benchmarks/).
     - NFR-PERF-03 is restated (owner, 2026-12-08): 10,000 jobs/s needs a fetch setting raised, because the defaults cap one queue at that rate on each client. The defaults stay.
     - NFR-PERF-05: allocation per job is down about a third, to 1.2–1.5 KB.
     - NFR-PERF-07: SQL Server's batched insert reads bounded text when it fits. It takes 25–34% less server CPU, and meets its 20,000 jobs/s on every CI runner measured.
     - Left for the owner: SQL Server's check constraints take 20–27% of the insert's remaining CPU, likely most of it in the three `ISJSON` checks. Dropping them, or the kind index, would be a schema change. Decided 2026-12-13 by the owner: SQL Server's schema version 2, unreleased, drops the `ISJSON` checks (task 7.8). The kind index stays. The client doesn't check args JSON in their place: a custom `IJobArgsSerializer` must write valid JSON, as its docs say.
   - Decided 2026-12-08 by the owner, for 7.2 ([#66](https://github.com/sujanto-gaws/KopiQueue/issues/66)):
     - The 72 h soak per driver runs the stress suite on a machine with Docker, since a hosted CI job stops after 6 hours. Nightly CI runs the same suite for 20 minutes per driver.
     - SQL Server failover is covered by restarting the server under load. A real failover, of Azure SQL Database or Managed Instance, is tested in task 7.4.
     - The first soaks, started 2026-12-14, don't count: each stopped checking at its first server restart, because `soak.sh` let Docker pick the container's port, and Docker picks a new one at each start. The port is now fixed, a run whose server doesn't come back stops, and the report names the commit tested. Both soaks are to be run again.
   - Done 2026-12-13: 7.6 security review on both drivers ([#70](https://github.com/sujanto-gaws/KopiQueue/issues/70)), in three parts. The report is [`security-review.md`](security-review.md).
     - NFR-SEC-04: the guide's permissions are tested: the conformance suite runs as a migration user and an app user with only those grants ([#247](https://github.com/sujanto-gaws/KopiQueue/pull/247)).
     - NFR-SEC-03 was not met: stored errors had no hook and no size limit. The error handler can now replace them, and they are cut to 2,000 and 8,000 characters (owner's choice, [#248](https://github.com/sujanto-gaws/KopiQueue/pull/248)).
     - NFR-SEC-05: each package has an SBOM, and each release records build provenance. Decided by the owner on 2026-12-13: provenance attestations instead of author signing, which would need a code-signing certificate.
     - Left for the owner: NFR-OPS-01 says the core depends only on `*.Abstractions` packages, but it also uses `Microsoft.Extensions.Options` and Cronos. Decided 2026-12-13 by the owner: NFR-OPS-01 is restated to allow both (task 7.8), and a unit test now checks the core's references.
   - Done 2026-12-13: 7.7 docs ([#71](https://github.com/sujanto-gaws/KopiQueue/issues/71), [#250](https://github.com/sujanto-gaws/KopiQueue/pull/250)): the user guide's Upgrading page, with every schema version and what it locks (NFR-OPS-03), pages for moving from Hangfire and Quartz.NET (NFR-API-03), and a CI check of the links between the guide's pages.
   - Decided 2026-12-13 by the owner, for 7.8: FR-SCH-02 is restated. It said scheduled jobs become eligible "within ≤ 5 s", which the default 5 s interval with its ±10% jitter can exceed. It now says within `SchedulerInterval` + 10%, plus one pass, while a client leads. The default stays 5 s.
   - 7.8, acceptance criterion 1 ([#72](https://github.com/sujanto-gaws/KopiQueue/issues/72)): every P0 and P1 requirement was traced to the tests. All but two had an integration test that runs on both drivers, or are client-only and tested without a database (FR-DEF-*, FR-INS-09, FR-OBS-02, startup validation). Decided 2026-12-13 by the owner: client-only requirements count as met with unit tests, as criterion 1 now says. The two gaps are filled:
     - FR-INS-03: the EF Core insert tests ran only with the Npgsql provider. They are now shared, and run with the SQL Server provider too.
     - FR-PER-03: adding and removing periodic jobs at runtime had only unit tests. The shared periodic suite now checks it on both databases.

# KopiQueue — Project Documentation

KopiQueue is a background job queue for .NET, backed by PostgreSQL or SQL Server. Its design follows
[riverqueue/river](https://github.com/riverqueue/river), a job queue written in Go. On PostgreSQL it is schema-compatible with River.

| # | Document | Purpose | Status |
|---|----------|---------|--------|
| 1 | [Requirements](01-requirements.md) | What we are building and why: goals, scope, functional and non-functional requirements, acceptance criteria | Draft v0.5 |
| 2 | [Design](02-design.md) | How it works: architecture, packages, database schemas, job lifecycle, algorithms, public API, key decisions | Draft v0.5 |
| 3 | [Plan](03-plan.md) | How we deliver it: milestones, work breakdown, engineering practices, testing, risks, release | Draft v0.5 |

User guide: the [GitHub wiki](https://github.com/sujanto-gaws/KopiQueue/wiki) (task 6.8). Its source is in [`wiki/`](wiki). See [The user guide](#the-user-guide).

Spike reports (M0): [0.7 Npgsql LISTEN/NOTIFY](spikes/0.7-npgsql-listen-notify.md) · [0.8 River schema and unique keys](spikes/0.8-river-schema-and-unique-keys.md) · [0.9 SQL Server fetch and locking](spikes/0.9-sqlserver-fetch-and-locking.md) · [0.10 SQL Server unique, bulk, polling](spikes/0.10-sqlserver-unique-bulk-poll.md) · raw results: [PostgreSQL](spikes/postgres-raw-results.md), [SQL Server](spikes/sqlserver-raw-results.md)

Security review (task 7.6): [M7](security-review.md)

Benchmark reports: [SQL Server, M5](benchmarks/sqlserver-m5.md) (task 5.9; the tool is `bench/KopiQueue.Benchmarks`), [SQL Server tempdb](benchmarks/sqlserver-tempdb.md) (#219), [SQL Server job index latches](benchmarks/sqlserver-job-latches.md) (#223), [PostgreSQL, M7](benchmarks/postgres-m7.md) and [SQL Server, M7](benchmarks/sqlserver-m7.md) and [allocation per job, M7](benchmarks/allocation-m7.md) (task 7.1)

## Reading order

New contributors should read them in order. Requirements carry stable IDs (`FR-INS-01`, `NFR-PERF-02`, ...).
The design and the plan refer back to those IDs, so every requirement can be traced to a component and to a milestone.

## Conventions

- **MUST / SHOULD / MAY** follow RFC 2119.
- "River" means the upstream Go project. "KopiQueue" or "KQ" means this project.
- Code samples are illustrative until the API is frozen at milestone M6. See [Plan](03-plan.md).
- Open questions are tracked at the end of each document as `OQ-n`.

## The user guide

The pages in `docs/wiki/` are the source of the GitHub wiki. Wiki pages can be changed without a review, so change them here in a pull request, and publish them after it's merged.

- **Each file is one page.** Its name is the page's title, with hyphens for spaces. `_Sidebar.md` is the menu on every page. Don't add other files, such as a README, because they would become pages too.
- **Link to other pages by name, without `.md`**, as in `[PostgreSQL](PostgreSQL#permissions)`. These links only work in the wiki, so CI checks them with `tools/check-wiki-links.py`: every page and heading they name must exist. Link to files in this repository with their full GitHub URL.
- **The wiki describes one version**, which `Home.md` names. Publish pages for a new version when that version is released. Between releases, `docs/wiki/` on `main` describes the next release, so it can be ahead of the published wiki. `Home.md` and the repository's README say so.
- **Mark what's new.** A feature added after the last release gets "(since 1.0)", with its version, where the page introduces it.
- **Install commands name the release.** Pages use `--version <the release>`, not `--prerelease`, so a tutorial keeps working when a later prerelease changes something. Every page must name the same version, and it must be a release of the version `Home.md` names; CI checks both with `tools/check-wiki-links.py`. Change them all when you prepare a release.
- **C# examples are compiled.** CI builds every `csharp` block against the projects in `src/` with [`tools/check-wiki-examples.py`](../tools/check-wiki-examples.py), and an error names the page and the line. To run it yourself: `python -I -X utf8 tools/check-wiki-examples.py docs/wiki`.
  - **A block can use the types that its own page declares.** Anything else it names, such as `SendEmailArgs` or the variables `client` and `builder`, comes from [`tools/wiki-examples/Prelude.cs`](../tools/wiki-examples/Prelude.cs). Add what a new example needs there.
  - **A comment on the line above a block changes how it's built**, and doesn't show in the wiki. `<!-- example: skip: why -->` leaves the block out, for example when it shows another library's API. `<!-- example: separate -->` keeps the block's types to itself, for a page that declares a type twice. `<!-- example: continues kq -->` is for a block that starts in the middle of a call chain. The script's first comment has the details.
  - **Getting started's program is also a sample:** [`samples/GettingStarted`](../samples/GettingStarted), and [`samples/GettingStarted.SqlServer`](../samples/GettingStarted.SqlServer) for the page's SQL Server version. The script fails unless each `Program.cs` is the same as the page's. Change the page, then run the script with `--write-samples`. The PostgreSQL and SQL Server tests run both programs on an empty database and wait for `Hello, world!`.
- **To publish,** clone `https://github.com/sujanto-gaws/KopiQueue.wiki.git`. Before copying anything, check the wiki for changes that aren't in `docs/wiki/`, so you don't overwrite them. Then copy the files **from the release's tag**, not from `main`, which may already describe later changes. Check that the install commands name that release. Delete any pages that were removed, and push to its `master` branch.

## The API reference

The [API reference](https://sujanto-gaws.github.io/KopiQueue/) covers every public type and member in the latest release (NFR-API-03, [#196](https://github.com/sujanto-gaws/KopiQueue/issues/196)). It's published with GitHub Pages, which must be set up first: see [plan §6.1](03-plan.md#61-publishing-to-nuget).

- **How it's made:** [`tools/api-reference.py`](../tools/api-reference.py) builds it with docfx, whose version is pinned in `.config/dotnet-tools.json`. It uses the DLLs and XML docs from KopiQueue's packages. The site's settings and home page are in [`api-reference/`](api-reference).
- **What's checked:** the site must match the `PublicAPI` files exactly, every type and member must have a summary, and experimental APIs must be marked. The comment at the top of the script has the details and the exceptions. The build also fails on docfx warnings, such as broken links.
- **In CI:** the `build + pack` job builds and checks the site on every run. The site is in the run's `api-reference` artifact for 14 days. Releases run the same job, so **a failure there stops the release**.
- **It's updated by each release.** After the packages are published, `publish.yml` runs [`api-reference.yml`](../.github/workflows/api-reference.yml), which builds and checks the site again from the packages attached to the GitHub release, then publishes it. It does nothing if there's a newer release. Prereleases count, so `1.1.0-alpha.1` would replace `1.0.0`.
- **To publish it again,** open *Actions*, *api-reference*, *Run workflow*. Under *Use workflow from*, choose the release's tag, and enter the same tag below. `v0.6.0-beta.1` doesn't have the workflow, so use `main` for that release. This works only while `main` has the same public API as the release.
- **To build it yourself,** you need Python 3. Delete any old packages from `artifacts/packages` first, because the script needs exactly one of each. Then run:

  ```
  dotnet pack KopiQueue.slnx -c Release -o artifacts/packages
  python -I -X utf8 tools/api-reference.py
  python -m http.server --bind 127.0.0.1 --directory artifacts/api-reference/site
  ```

  Then open http://127.0.0.1:8000.
- **When you add an experimental type to a new namespace,** add a page like `drivers.md` for that namespace. List the page under `overwrite` in `docfx.json` and in the script's list of files to copy, and add the namespace to `LABELLED` in the script. The check fails until the menu and the namespace's page both say that it's experimental.

## Document history

| Version | Date | Change |
|---------|------|--------|
| 0.1 | 2026-11-26 | Initial drafts of requirements, design and plan |
| 0.2 | 2026-11-26 | Decided: River compatibility (PostgreSQL), MIT licence. Added SQL Server as a 1.0 driver (FR-DB-*, design §4.4 and §8.1, ADR-010..013, milestone M5). M0 started |
| 0.3 | 2026-11-26 | SQL Server spikes 0.9/0.10 done: fetch rules (isolation prefix, FORCESEEK, 2,000-row cap), unique inserts via applock (ADR-011 revised), SqlBulkCopy dropped for OPENJSON batches (ADR-014), NFR-PERF-07 targets |
| 0.4 | 2026-11-26 | PostgreSQL spikes 0.7/0.8 done: River schema pinned (`main` v8, River v0.51.2) with DDL fixes, schema-qualified channels, unique-key algorithm (FR-UNQ-06, DQ-8), notifier rules (NFR-REL-04a). M0 complete |
| 0.5 | 2026-11-27 | Clean-room tightened (ADR-008, C2): River is a reference only, and KQ never runs River, its CLI or River UI; compatibility is checked against recorded goldens (plan 7.3 and §7, acceptance criterion 6, OQ-5 decided: own dashboard). M1 released, M2 done, M3 in progress (plan §10) |

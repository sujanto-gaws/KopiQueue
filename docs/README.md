# KopiQueue — Project Documentation

KopiQueue is a background job queue for .NET, backed by PostgreSQL or SQL Server. Its design follows
[riverqueue/river](https://github.com/riverqueue/river), a job queue written in Go. On PostgreSQL it is schema-compatible with River.

| # | Document | Purpose | Status |
|---|----------|---------|--------|
| 1 | [Requirements](01-requirements.md) | What we are building and why: goals, scope, functional and non-functional requirements, acceptance criteria | Draft v0.5 |
| 2 | [Design](02-design.md) | How it works: architecture, packages, database schemas, job lifecycle, algorithms, public API, key decisions | Draft v0.5 |
| 3 | [Plan](03-plan.md) | How we deliver it: milestones, work breakdown, engineering practices, testing, risks, release | Draft v0.5 |

User guide: [https://sujanto-gaws.github.io/KopiQueue/guide/](https://sujanto-gaws.github.io/KopiQueue/guide/), with the pages of each release (task 6.8, [#277](https://github.com/sujanto-gaws/KopiQueue/issues/277)). Its source is in [`wiki/`](wiki). See [The user guide](#the-user-guide) and [The documentation site](#the-documentation-site).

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

The pages in `docs/wiki/` are the only source of the [user guide](https://sujanto-gaws.github.io/KopiQueue/guide/). They're written as GitHub wiki pages, because the guide was a wiki until [#277](https://github.com/sujanto-gaws/KopiQueue/issues/277), and [`tools/guide-site.py`](../tools/guide-site.py) turns them into the site. Change them here in a pull request. [The documentation site](#the-documentation-site) says how they're published.

- **Each file is one page.** Its name is the page's title, with hyphens for spaces. The site adds that title as the page's heading, so a page doesn't start with one. `Home.md` is the first page, and `_Sidebar.md` is the menu on every page: a line in bold starts a group, and each list item is a link. Don't add other files, such as a README, because they would become pages too.
- **Link to other pages by name, without `.md`**, as in `[PostgreSQL](PostgreSQL#permissions)`. The site's build turns them into links between its pages. CI checks them with `tools/check-wiki-links.py`: every page and heading they name must exist. The site's build then checks them again in the pages it made. Link to files in this repository with their full GitHub URL.
- **The pages describe one version**, which `Home.md` names. Between releases, `docs/wiki/` on `main` describes the next release. The site shows those pages as *Unreleased*, and shows each release's pages as they were at its tag.
- **A release's pages come from its tag,** so a correction that's merged later shows under *Unreleased*, and in the release's own pages with the next patch release of that version. To correct them sooner, add the version to [`guide-site/sources.json`](guide-site/sources.json). Every entry has a `why`, and the script's first comment has the format. 0.6 uses both kinds:
  - **`commit`** reads the version's pages from a commit instead of the tag. The commit must come after the tag. Choose the earliest one that has the correction, because later ones can describe features the release doesn't have. At the 0.6 tag, the pages still said that 0.6 wasn't released.
  - **`corrections`** replace a piece of text in one page. Use them for what no commit has: by the time the sentence was corrected on `main`, the pages described the next version. The old text must be in the page exactly once, or the build fails. **A correction must be true of the release,** so check it against that version's behaviour, not against `main`. 0.6 has its install commands pinned to `0.6.0-beta.1`, and its first page says that attempts can overlap.
- **One guide per minor version, not per release.** Patch releases don't change what the guide describes, and a prerelease's guide is the draft of its release's, so `1.0.1` replaces `1.0.0`, which replaces `1.0.0-rc.1`, under `/guide/v1.0/`. The pages of an earlier release are still in the repository at its tag.
- **Mark what's new.** A feature added after the last release gets "(since 1.0)", with its version, where the page introduces it.
- **Install commands name the release.** Pages use `--version <the release>`, not `--prerelease`, so a tutorial keeps working when a later prerelease changes something. Every page must name the same version, and it must be a release of the version `Home.md` names; CI checks both with `tools/check-wiki-links.py`. Change them all when you prepare a release.
- **C# examples are compiled.** CI builds every `csharp` block against the projects in `src/` with [`tools/check-wiki-examples.py`](../tools/check-wiki-examples.py), and an error names the page and the line. To run it yourself: `python -I -X utf8 tools/check-wiki-examples.py docs/wiki`.
  - **A block can use the types that its own page declares.** Anything else it names, such as `SendEmailArgs` or the variables `client` and `builder`, comes from [`tools/wiki-examples/Prelude.cs`](../tools/wiki-examples/Prelude.cs). Add what a new example needs there.
  - **A comment on the line above a block changes how it's built**, and doesn't show in the wiki. `<!-- example: skip: why -->` leaves the block out, for example when it shows another library's API. `<!-- example: separate -->` keeps the block's types to itself, for a page that declares a type twice. `<!-- example: continues kq -->` is for a block that starts in the middle of a call chain. The script's first comment has the details.
  - **Getting started's program is also a sample:** [`samples/GettingStarted`](../samples/GettingStarted), and [`samples/GettingStarted.SqlServer`](../samples/GettingStarted.SqlServer) for the page's SQL Server version. The script fails unless each `Program.cs` is the same as the page's. Change the page, then run the script with `--write-samples`. The PostgreSQL and SQL Server tests run both programs on an empty database and wait for `Hello, world!`.

## The documentation site

[https://sujanto-gaws.github.io/KopiQueue/](https://sujanto-gaws.github.io/KopiQueue/) is published with GitHub Pages, which must be set up first: see [plan §6.1](03-plan.md#61-publishing-to-nuget). It has two parts:

| Address | What | Built by |
|---|---|---|
| `/` | The API reference of the latest release | `tools/api-reference.py`, see [The API reference](#the-api-reference) |
| `/guide/v1.0/`, one per minor version | The user guide of that version, from `docs/wiki` at the newest tag of the version, or at the commit that `guide-site/sources.json` names for it. `1.0.0` replaces `1.0.0-rc.1`, and `1.0.1` replaces `1.0.0` | [`tools/guide-site.py`](../tools/guide-site.py) |
| `/guide/main/` | The user guide on `main`, marked *Unreleased* | the same |
| `/guide/` and `/guide/latest/<page>.html` | Go to the latest release's guide, and to that page of it. **Link to these from outside,** so the link doesn't name a version | the same |
| `/guide/versions.json` | The list of versions, which the menu on every page reads | the same |

- **Every page says its version:** in the bar at the top and in the browser's title. The menu beside it switches to the same page of another version, or to that version's first page if it doesn't have the page. A page that isn't from the latest release says so at its top, with a link to the latest.
- **A deployment replaces the whole site, so every deployment builds all of it again.** [`docs-site.yml`](../.github/workflows/docs-site.yml) builds the reference from the packages attached to the latest GitHub release, and each version's guide from its tag. Nothing is kept from the deployment before, so an old version's pages can't be lost. They're there for as long as the tag is.
- **Only published releases count.** A tag without a GitHub release has no guide. A version without `docs/wiki` at its tag has none either, so the oldest guide is 0.6.
- **When it runs:** after each release (`publish.yml` runs it once the packages are published), when a push to `main` changes `docs/wiki`, the site's settings or the two scripts, and by hand. To run it by hand, open *Actions*, *docs-site*, *Run workflow*, and leave *Use workflow from* on `main`.
- **How a guide is built:** docfx, with the settings in [`guide-site/`](guide-site). The version menu and the notice are in `guide-site/template/public/main.js`. The script's first comment says how wiki pages become docfx's.
- **In CI:** the `build + pack` job builds the guide of every release, and of the pull request's own `docs/wiki`. A broken link or a docfx warning in `docs/wiki` fails it. In a release's pages they're only printed, because those pages can't be changed. The site is in the run's `guide-site` artifact for 14 days.
- **To build it yourself,** you need Python 3 and the repository's tags:

  ```
  python -I -X utf8 tools/guide-site.py
  python -m http.server --bind 127.0.0.1 --directory artifacts/guide-site/site
  ```

  Then open http://127.0.0.1:8000.
- **The GitHub wiki** was the user guide until #277. Its pages are replaced by one that links to the site, so old links to the wiki still lead somewhere. Don't publish pages there again.

## The API reference

The [API reference](https://sujanto-gaws.github.io/KopiQueue/) covers every public type and member in the latest release (NFR-API-03, [#196](https://github.com/sujanto-gaws/KopiQueue/issues/196)). It's the first part of [the documentation site](#the-documentation-site).

- **How it's made:** [`tools/api-reference.py`](../tools/api-reference.py) builds it with docfx, whose version is pinned in `.config/dotnet-tools.json`. It uses the DLLs and XML docs from KopiQueue's packages. The site's settings and home page are in [`api-reference/`](api-reference).
- **What's checked:** the site must match the `PublicAPI` files exactly, every type and member must have a summary, and experimental APIs must be marked. The comment at the top of the script has the details and the exceptions. The build also fails on docfx warnings, such as broken links.
- **In CI:** the `build + pack` job builds and checks the site on every run. The site is in the run's `api-reference` artifact for 14 days. Releases run the same job, so **a failure there stops the release**.
- **It's updated by each release.** After the packages are published, `publish.yml` runs [`docs-site.yml`](../.github/workflows/docs-site.yml), which builds and checks the reference again from the packages attached to the latest GitHub release, then publishes the site. Prereleases count, so `1.1.0-alpha.1` would replace `1.0.0`.
- **Between releases it's built again without the check.** A change to the guide on `main` publishes the whole site, so the latest release's reference is built from a later commit, with `--build-only`. The `PublicAPI` files there can describe a newer API than the release has, so the check is left out, and docfx's warnings don't fail the build. The release was checked when it was made.
- **To publish it again,** run `docs-site.yml` by hand: see [The documentation site](#the-documentation-site). To run the check as well, choose the latest release's tag under *Use workflow from*. That works for tags that have the workflow, which `v0.6.0-beta.1` doesn't.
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

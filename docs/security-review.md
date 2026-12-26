# Security review, M7 (task 7.6)

Plan task 7.6 ([#70](https://github.com/sujanto-gaws/KopiQueue/issues/70)), reviewed on 2026-12-13 against `main` at `2a17929`, on both drivers. It covers the security requirements NFR-SEC-01 to -05 ([requirements §7.5](01-requirements.md)).

| Requirement | Result | Changes |
|---|---|---|
| NFR-SEC-01: parameterised SQL, validated and quoted identifiers | Met | None |
| NFR-SEC-02: args only into the registered type | Met | None |
| NFR-SEC-03: stored errors can be truncated or redacted through a hook | **Not met; fixed** | [#248](https://github.com/sujanto-gaws/KopiQueue/pull/248) |
| NFR-SEC-04: least-privilege runtime | Met; **now tested** | [#247](https://github.com/sujanto-gaws/KopiQueue/pull/247) |
| NFR-SEC-05: signed, deterministic, SourceLink, SBOM, few dependencies | **Partly met; SBOM and provenance added**. Author signing not done (owner's decision) | Part 3 |

## NFR-SEC-01: SQL construction

**Met.** Every SQL statement the drivers run was reviewed: the embedded `.sql` files, and every `NpgsqlCommand`, `NpgsqlBatchCommand` and `SqlCommand` in `src/`.

- **Values are always parameters.** That includes job args, metadata, kinds, queues, IDs, unique keys, leader IDs and migration versions.
- **Identifiers.** The schema name and table prefix are the only identifiers taken from the app. `SchemaIdentifiers` (`src/KopiQueue/Migrations/MigrationTemplate.cs`) validates both before any SQL is rendered:
  - schema: `^[A-Za-z_][A-Za-z0-9_]{0,62}$`
  - prefix: `^[a-z_][a-z0-9_]{0,31}$`

  The drivers then quote the schema, PostgreSQL with doubled `"`, SQL Server with `QUOTENAME` rules. Both drivers validate in their constructors, before the statements are rendered.
- **Text the driver composes at run time:**
  - **Job list order.** The `ORDER BY` and cursor clauses are built once per sort, from an enum, out of fixed strings. An undefined enum value throws.
  - **SQL Server's `MetadataContains`.** `SqlServerJsonContainment` compiles the filter into nested `EXISTS (… OPENJSON …)` predicates. Every key and value is a parameter, and the only generated names are its own aliases (`m0`, `m1`, …). A filter needing more than 2,000 parameters is refused.
  - **`LISTEN` channels.** They are made from the validated schema, or from `current_schema()` when none is set, and quoted with doubled `"`.
  - **The migration record in a rendered script** (`NpgsqlMigrationDialect`, `SqlServerMigrationDialect`). It writes the line name as a literal. Line names come only from embedded resource names, which must match `^[a-z][a-z0-9_]*`.
- **Code analysis.** `CA2100` is suppressed in the two executors and the two migration drivers, each with a justification that matches the above.
- **Connection strings.** No log or exception message includes one. The CLI parses the connection string before using it, so that a parse error can't echo it.

**Low-risk observation:** `SqlServerJsonContainment` recurses once per nesting level of the filter. Nested arrays add no parameters, so the 2,000-parameter limit doesn't bound the depth. A filter built in code thousands of levels deep could exhaust the stack. The filter comes from the application's own code, not from the database or another client. A depth limit could be added if the owner wants one.

## NFR-SEC-02: args deserialisation

**Met.**

- **Only the registered type.** `WorkerRegistration<TArgs>.CreateWorkUnit` deserialises a job's args into `TArgs`, the type registered for the job's kind, and checks the kind first. A kind with no registration is a setup error, and its args aren't read.
- **No type names.** `SystemTextJsonArgsSerializer` uses System.Text.Json, which never reads type names from the JSON. Polymorphism happens only if an app's own args type opts in with `[JsonPolymorphic]`, and then only into the derived types that type lists.
- **Untrusted text an admin API parses.** `JobListCursor.Decode` accepts only its own format and throws `ArgumentException` for anything else. Stored errors are read field by field, and a missing or mistyped field gets its default.
- A custom `IJobArgsSerializer` is the app's responsibility. The interface passes it the registered type.

## NFR-SEC-03: errors stored with a job

**Not met before this review; fixed in [#248](https://github.com/sujanto-gaws/KopiQueue/pull/248).**

**What was wrong:** each failed attempt stored the exception's message and its full `ToString()`. Nothing could change them, and nothing limited their size. Design §4.1 and `AttemptError.Trace`'s docs both said the trace was truncated, but it wasn't.

- **Risk 1:** a secret in an exception message, such as a connection string or a token, was stored in the job table. Anyone who can read that table can read it.
- **Risk 2:** a job with long traces and many attempts could grow its row by megabytes.

**The fix (owner's choice of design):**

- `JobErrorResult.Error` and `Trace` let the error handler replace what is recorded. An empty `Trace` records none.
- Everything recorded is cut to 2,000 characters for the message (`AttemptError.MaxErrorLength`) and 8,000 for the trace (`MaxTraceLength`).

**Traces:** the attempt's span first reported the exception's own message and `ToString()` even when the handler had replaced them, so a redacted secret still reached the tracing backend. The span now reports what is stored.

**Withholding by default:** the handler removes what the app remembers to remove, and replacing only the message left the exception's stack trace in place. `KopiClientOptions.RedactErrors`, off by default, turns this round for apps that need it: a failed attempt stores and traces only the exception's type, and the handler adds what is safe. It also covers the exception that ends a job cancelled from outside, and the spans of failed inserts and maintenance batches. It does not cover cancel reasons, which the app writes itself, log events that carry an exception object (errors of the database and of the app's own callbacks), or the app's own spans and logs.

**What is left:** the error handler doesn't run for `JobControl.Cancel`, snoozes or external cancels. A cancel reason comes from the app's own code, so it is only cut, not redactable. The user guide tells apps to keep secrets out of cancel reasons.

## NFR-SEC-04: least privilege

**Met. Before this review it was untested; now it is tested on both databases ([#247](https://github.com/sujanto-gaws/KopiQueue/pull/247)).**

The user guide lists the permissions for a migration user and an app user. `LeastPrivilegeTests` grants exactly those, and runs the driver conformance suite on every PR, on PostgreSQL 14–18 and SQL Server 2019, 2022 and 2025:

- the migration cases run as the migration user;
- every executor operation runs as the app user;
- a client running as the app user listens, leads, runs the scheduler and works jobs;
- the app user can't create a table.

The listed permissions were enough on both databases, so the guide's grants didn't change.

**Beyond DML, the app user needs:**

- **PostgreSQL:** `USAGE` on the job ID sequence. It also uses the job state type and the bitmask function, which PostgreSQL lets every user use by default. `LISTEN` and `NOTIFY` need no grant.
- **SQL Server:** application locks (`sp_getapplock`) and the session check's read of `sys.databases` need no grant.
- **Both:** `kopi validate` also needs `SELECT` on the migration table, and `MigrateOnStartup` needs the migration user's permissions. The guide says both.

## NFR-SEC-05: packages

| Item | Status |
|---|---|
| Deterministic build | Yes: `Deterministic` everywhere, and `ContinuousIntegrationBuild` on CI, so paths are normalised. The assemblies can be rebuilt bit for bit. The `.nupkg` files can't, because the SBOM inside records when it was made and a random document namespace |
| SourceLink | Yes: `PublishRepositoryUrl`, `EmbedUntrackedSources` and symbol packages (`.snupkg`). Checked: the PDBs map sources to `raw.githubusercontent.com/sujanto-gaws/KopiQueue/<commit>/` |
| SBOM | **Added:** an SPDX 2.2 SBOM in every package, at `_manifest/spdx_2.2/manifest.spdx.json`, made by `Microsoft.Sbom.Targets` 4.1.13 at pack time. CI checks that each package has one, that it names the package and its version, and that its hash file matches (`tools/check-sbom.py`) |
| Signing | **Build provenance added; author signing not done (owner, 2026-12-13).** On each release, `actions/attest-build-provenance` signs a statement through Sigstore, with the workflow's GitHub identity: each `.nupkg` and `.snupkg` came from this repository, `publish.yml` and the tagged commit. No key or certificate is involved. Verify with `gh attestation verify <file> --repo sujanto-gaws/KopiQueue`, using the GitHub release's file: nuget.org adds its repository signature, which changes the bytes. Every package on nuget.org carries nuget.org's repository signature, but there is no author signature, which would need a code-signing certificate |
| Few dependencies | Core: `Microsoft.Extensions.DependencyInjection.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, `Microsoft.Extensions.Options` and `Cronos`, which has no dependencies (DQ-5). Each other package adds only what its integration needs: `Npgsql`, `Microsoft.Data.SqlClient`, `Microsoft.Extensions.Hosting.Abstractions` with options configuration and health checks, `OpenTelemetry.Api`, or `Microsoft.EntityFrameworkCore.Relational`. Versions are pinned centrally, with transitive pinning; `System.Text.Json` is pinned past two advisories for the tests (#243) |

**For the owner:**

- **NFR-OPS-01's wording.** The core depends on `Microsoft.Extensions.Options`, not only on `*.Abstractions` packages: `KopiQueueBuilder.Configure` calls `services.Configure`. It also depends on Cronos, by DQ-5's decision. Either the requirement's wording or the dependencies need to change. **Decided 2026-12-13:** the requirement now allows both, and `CoreDependencyTests` checks the core's references.
- **Build-only tools in the SBOM.** The SBOMs also list build-time packages that aren't shipped as dependencies: MinVer, the analyzers, ILLink and the SBOM tool itself. The SBOM tool reads them from the restore graph.

## Not in scope

- Running KopiQueue against managed services: task 7.4.
- Rotating the nuget.org credentials: plan §6.1 recommends trusted publishing.
- Each app's own database hardening, such as TLS settings in connection strings, network access, and who else can read the job table. The user guide's permissions pages cover KopiQueue's part.

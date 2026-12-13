# KopiQueue.AotSmoke

A Native AOT app that uses KopiQueue as an application would (plan task 7.5, NFR-COMP-06). CI publishes it with `PublishAot` for each database and target framework, checks the publish for trim and AOT warnings, and runs the executable against a real database.

What it uses:

- **Hosting:** `AddKopiQueue` with options bound from configuration, `UseJsonContext`, workers created by DI (`AddWorker<TArgs, TWorker>`), a worker middleware and an error handler resolved by type, an insert middleware, a periodic job, the health check, and OpenTelemetry tracing (`AddKopiQueueInstrumentation`).
- **Jobs:** they complete, fail and are retried, snooze, cancel themselves, time out and are discarded, and are cancelled from outside and then retried. Inserts: single, unique, many, many fast (`COPY` or bulk copy), and in the caller's transaction, committed and rolled back.
- **Admin:** queue pause, resume, list, get and update; job get, list, retry, cancel and delete.
- **Migrations:** up, and down to 0 at the end.

It exits 0 only if every check passes. `--require-aot` makes it fail when it runs on the JIT, so CI can't pass by running the wrong build.

## Run it

Native AOT needs the platform's native toolchain: clang and zlib on Linux, or Visual Studio's C++ tools on Windows.

```sh
dotnet publish tests/KopiQueue.AotSmoke -c Release -f net10.0 -r linux-x64 -o out 2>&1 | tee publish.log
python3 -I -X utf8 tests/KopiQueue.AotSmoke/check-aot-warnings.py publish.log postgresql
KOPI_TEST_PG="Host=...;Username=...;Password=..." out/KopiQueue.AotSmoke --require-aot
```

For SQL Server, publish with `-p:AotDatabase=SqlServer`, check with `sqlserver`, and set `KOPI_TEST_MSSQL`. The app creates a schema of its own and removes it at the end.

## Warnings

- **PostgreSQL:** none at all. The build treats warnings as errors.
- **SQL Server:** Microsoft.Data.SqlClient isn't trim- or AOT-safe and warns about itself, and about the System.Configuration code it uses. `check-aot-warnings.py` allows those, and fails on any other warning, including any from KopiQueue. SqlClient also refuses `InvariantGlobalization` ("Globalization Invariant Mode is not supported"), so the app keeps globalization on.

Without the native toolchain, `dotnet publish` still runs the whole-program analysis (ILC) and reports every warning before the link step fails, so the warning check works on any machine.

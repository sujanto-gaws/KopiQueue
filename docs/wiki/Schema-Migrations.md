KopiQueue needs its tables before your app starts. There are four ways to create and update them. **Use only one at a time.**

| Method | Good for |
|---|---|
| [The `kopi` tool](#the-kopi-tool) | Deployments, or creating SQL scripts for tools such as Flyway and DbUp |
| [EF Core migrations](#ef-core-migrations) | Apps that already use EF Core migrations |
| [Code](#in-code) | Your own deployment tools |
| [When the app starts](#when-the-app-starts) | Development and small apps |

The latest schema version is **8 on PostgreSQL** and **2 on SQL Server**. If you use your own schema, such as `queue`, create it first. KopiQueue only creates what goes inside it.

> **Migrating down to version 0 permanently deletes KopiQueue's tables and every job in them.** Other down migrations can lose data too, so make a backup first.

To upgrade KopiQueue, and for what each schema version changes, see [Upgrading](Upgrading).

## The `kopi` tool

```bash
dotnet tool install --global KopiQueue.Cli --version 1.0.0-rc.1
```

Put the connection string in the `KOPI_CONNECTION` environment variable. There's also a `--connection` option, but other users on the machine might be able to see it in the list of running processes.

```bash
kopi migrate up --provider postgres --schema queue
kopi validate --provider postgres --schema queue
```

| Command | What it does |
|---|---|
| `kopi migrate up` | Updates to the latest version, or to `--target` |
| `kopi migrate down` | Goes back to `--target`, which is required |
| `kopi migrate list` | Lists the versions and when each was applied |
| `kopi migrate get` | Prints the migrations as SQL, without connecting to a database |
| `kopi validate` | Checks that the schema is up to date |

- **`--provider`** is always required: `postgres` or `sqlserver`.
- **`--schema` and `--table-prefix`** must match your driver options, for [PostgreSQL](PostgreSQL#options) or [SQL Server](SQL-Server-and-Azure-SQL#options).
- **`--dry-run`** shows what `up` or `down` would do, without changing anything.
- **`--lock-timeout`** is how many seconds `up` or `down` waits for another migration to finish. The default is 30.
- **Exit codes** are 0 for success, 1 for a failure or an out-of-date schema, and 2 for an invalid command. You can use `kopi validate` as a deployment check.

Run `kopi --help` for every option.

### Create SQL scripts

```bash
kopi migrate get --provider postgres --schema queue --from 0 --target 8 > kopiqueue.sql
```

The script also records each version, so `kopi validate` still works after you've run it.

**On PostgreSQL, version 4 must be committed before version 6 runs.** If your tool runs each script in one transaction, use separate scripts: one up to version 4 (`--from 0 --target 4`), and one for the rest (`--from 4 --target 8`).

## EF Core migrations

Install `KopiQueue.EntityFrameworkCore` and the KopiQueue package for your database. Then create an empty migration **just for KopiQueue**, and fill it in. This one is for PostgreSQL:

```csharp
public partial class AddKopiQueue : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.AddKopiQueueSchema(version: 8);

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.RemoveKopiQueueSchema(version: 8);
}
```

- **For SQL Server**, use `version: 2`.
- **If you use your own schema**, call `migrationBuilder.EnsureSchema("queue")` first, and pass `schema: "queue"` to both KopiQueue methods.
- **`Down` deletes every job** here, because it goes back to version 0.
- **To upgrade later**, add another migration that starts from the current version, with `version` and `fromVersion`. Undo it with `version` and `toVersion`.
- **Don't run these at the same time as another migration method.** They don't use KopiQueue's migration lock.

### If it fails on PostgreSQL

Version 4 has to be committed before version 6, so EF Core can't run everything in one transaction. If a later step fails, versions 1 to 4 stay in place, but EF Core doesn't record the migration. Before you try again:

1. Go back to the version that the migration started from. **For a new install only**, that's `kopi migrate down --provider postgres --target 0`. **This deletes every job**, so don't use 0 if you're upgrading. Add `--schema` and `--table-prefix` if you use them.
2. Undo anything else the migration did before its KopiQueue step. If it only contains KopiQueue's schema, there's little or nothing else to undo.

## In code

```csharp
var driver = new NpgsqlDriver(dataSource, new NpgsqlDriverOptions { Schema = "queue" });
var migrator = driver.CreateMigrator();

await migrator.MigrateAsync(MigrationDirection.Up);
```

`SqlServerDriver` works the same way.

- **`MigrateOptions`** has `TargetVersion`, `DryRun` and `LockTimeout`. `TargetVersion` is optional for `Up` and required for `Down`.
- **`ValidateAsync`** checks that the schema is up to date, and **`GetVersionsAsync`** lists its versions.
- **Migrations that run at the same time take turns**, using a database lock.

## When the app starts

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .Configure(options => options.MigrateOnStartup = true));
```

This is off by default. It runs before any hosted service starts, and also works in apps that only insert jobs.

- **The app's database user needs permission to change the schema.** For production, it's safer to migrate during deployment, with a separate user.
- **If the migration fails, the app doesn't start.**
- **Instances that start together take turns**, with a time limit on how long each one waits.
- **If the schema is newer than the app**, for example after you roll back a deployment, the app logs a warning and starts without changing it.

## Permissions

Migrations need more permissions than your app does. See the page for [PostgreSQL](PostgreSQL#permissions) or [SQL Server](SQL-Server-and-Azure-SQL#permissions).

If you use PgBouncer in transaction mode, [run migrations through a different connection](PostgreSQL#pgbouncer).

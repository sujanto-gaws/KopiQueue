using System.Data.Common;
using System.Globalization;
using System.Reflection;
using KopiQueue.Migrations;
using KopiQueue.Npgsql;
using KopiQueue.Npgsql.Migrations;
using KopiQueue.SqlServer;
using KopiQueue.SqlServer.Migrations;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace KopiQueue.Cli;

/// <summary>The <c>kopi</c> tool (FR-MIG-03). It never prints the connection string.</summary>
/// <param name="output">Standard output: results, and the SQL of <c>migrate get</c>.</param>
/// <param name="error">Standard error: problems and warnings.</param>
/// <param name="environment">Reads an environment variable.</param>
internal sealed class KopiCli(TextWriter output, TextWriter error, Func<string, string?> environment)
{
    public const int Success = 0;

    /// <summary>The command failed, or <c>kopi validate</c> found that the schema isn't current.</summary>
    public const int Failure = 1;

    /// <summary>The command line is not valid.</summary>
    public const int Usage = 2;

    /// <summary>Holds the connection string when <c>--connection</c> isn't given, which keeps it out of process lists.</summary>
    public const string ConnectionVariable = "KOPI_CONNECTION";

    private const string Postgres = "postgres";
    private const string SqlServer = "sqlserver";

    private const string Help =
        """
        kopi: manages KopiQueue's database schema.

        Usage:
          kopi migrate up    Migrate up to the latest version, or to --target.
          kopi migrate down  Migrate down to --target, which is required. 0 removes KopiQueue's tables and all jobs.
          kopi migrate list  List the versions, and when each was applied.
          kopi migrate get   Print the migrations as SQL, without connecting, for Flyway, DbUp, SSDT or EF Core.
          kopi validate      Check that the schema is current. Exits with 1 if it isn't.

        Options:
          --provider postgres|sqlserver  The database. Required.
          --connection <string>          The ADO.NET connection string (not for 'get'). Prefer the KOPI_CONNECTION
                                         environment variable: other users can see a process's arguments.
          --schema <name>                The schema, which must exist. Default: the search_path (postgres), dbo (sqlserver).
          --table-prefix <prefix>        Default: river_ (postgres), kopi_ (sqlserver).
          --target <version>             up, down, get: the version to end at.
          --dry-run                      up, down: show what would run, and change nothing.
          --lock-timeout <seconds>       up, down: how long to wait for another migration to finish. Default: 30.
          --direction up|down            get: default up.
          --from <version>               get: the version the schema is at. Default: 0 for up, the latest for down.

        'kopi migrate get' also records each version, so kopi knows which are applied. It prints everything from --from
        (by default, a new schema) to --target (by default, the latest; required for down).

        Exit codes: 0 success, 1 failure or (validate) not current, 2 invalid command line.

        """;

    /// <summary>Runs the command in <paramref name="args"/>.</summary>
    /// <returns>The process's exit code.</returns>
    public async Task<int> RunAsync(IReadOnlyList<string> args, CancellationToken cancellationToken)
    {
        if (args.Count == 0 || args.Any(a => a is "--help" or "-h") || args is ["help"])
        {
            output.Write(Help);
            return args.Count == 0 ? Usage : Success;
        }

        if (args is ["--version"])
        {
            var version = typeof(KopiCli).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
            output.WriteLine(version);
            return Success;
        }

        try
        {
            var line = CommandLine.Parse(args);
            var provider = line.GetChoice(CommandLine.Provider, Postgres, SqlServer)
                ?? throw new UsageException($"{CommandLine.Provider} is required: {Postgres} or {SqlServer}.");
            return line.Command switch
            {
                "migrate up" => await MigrateAsync(line, provider, MigrationDirection.Up, cancellationToken).ConfigureAwait(false),
                "migrate down" => await MigrateAsync(line, provider, MigrationDirection.Down, cancellationToken).ConfigureAwait(false),
                "migrate list" => await ListAsync(line, provider, cancellationToken).ConfigureAwait(false),
                "migrate get" => Get(line, provider),
                _ => await ValidateAsync(line, provider, cancellationToken).ConfigureAwait(false),
            };
        }
        catch (UsageException ex)
        {
            error.WriteLine($"kopi: {ex.Message} See 'kopi --help'.");
            return Usage;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            error.WriteLine("kopi: cancelled.");
            return Failure;
        }
        catch (Exception ex) when (ex is KopiQueueMigrationException or KopiQueueConfigurationException or DbException
            or ArgumentException or InvalidOperationException or TimeoutException)
        {
            error.WriteLine($"kopi: {ex.Message}");
            return Failure;
        }
    }

    private Task<int> MigrateAsync(CommandLine line, string provider, MigrationDirection direction, CancellationToken cancellationToken)
    {
        var target = line.GetNumber(CommandLine.Target, minimum: 0);
        if (direction == MigrationDirection.Down && target is null)
        {
            // The API's default of one step would drop every table on SQL Server, which has one version so far.
            throw new UsageException($"'kopi migrate down' needs {CommandLine.Target}, the version to end at. 0 removes KopiQueue's tables and all jobs.");
        }

        var options = new MigrateOptions
        {
            TargetVersion = target,
            DryRun = line.Has(CommandLine.DryRun),
            LockTimeout = line.GetNumber(CommandLine.LockTimeout, minimum: 1) is { } seconds
                ? TimeSpan.FromSeconds(seconds)
                : MigrateOptions.DefaultLockTimeout,
        };
        return WithMigratorAsync(line, provider, async migrator =>
        {
            var result = await migrator.MigrateAsync(direction, options, cancellationToken).ConfigureAwait(false);
            foreach (var step in result.Steps)
            {
                output.WriteLine(result.DryRun
                    ? $"Would migrate {Name(direction)}: {step.Version} ({step.Name})"
                    : $"Migrated {Name(direction)}: {step.Version} ({step.Name}) in {step.Duration.TotalMilliseconds:0} ms");
            }

            output.WriteLine(result switch
            {
                { Steps.Count: 0 } when result.VersionBefore > result.LatestVersion =>
                    $"Nothing to do: the schema is at version {result.VersionBefore}, newer than {result.LatestVersion}, the latest this kopi knows.",
                { Steps.Count: 0 } => $"Nothing to do: the schema is at version {result.VersionBefore}.",
                { DryRun: true } => $"The schema would go from version {result.VersionBefore} to {result.VersionAfter}. Nothing was changed.",
                _ => $"The schema went from version {result.VersionBefore} to {result.VersionAfter}.",
            });
            return Success;
        });
    }

    private Task<int> ListAsync(CommandLine line, string provider, CancellationToken cancellationToken) =>
        WithMigratorAsync(line, provider, async migrator =>
        {
            output.WriteLine($"{"Version",-9}{"Applied (UTC)",-21}Name");
            foreach (var version in await migrator.GetVersionsAsync(cancellationToken).ConfigureAwait(false))
            {
                var applied = version.AppliedAt?.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) ?? "pending";
                output.WriteLine($"{version.Version,-9}{applied,-21}{version.Name ?? "(newer than this kopi)"}");
            }

            return Success;
        });

    private Task<int> ValidateAsync(CommandLine line, string provider, CancellationToken cancellationToken) =>
        WithMigratorAsync(line, provider, async migrator =>
        {
            var result = await migrator.ValidateAsync(cancellationToken).ConfigureAwait(false);
            output.WriteLine(result.Message);
            return result.IsCurrent ? Success : Failure;
        });

    /// <summary>Prints the SQL. Lines end with <c>\n</c> on every platform, so the output can be checked in and compared.</summary>
    private int Get(CommandLine line, string provider)
    {
        MigrationDialect dialect = provider == Postgres ? new NpgsqlMigrationDialect() : new SqlServerMigrationDialect();
        var direction = line.GetChoice(CommandLine.Direction, "up", "down") == "down" ? MigrationDirection.Down : MigrationDirection.Up;
        var up = direction == MigrationDirection.Up;
        var from = line.GetNumber(CommandLine.From, minimum: 0) ?? (up ? 0 : dialect.LatestVersion);
        var target = line.GetNumber(CommandLine.Target, minimum: 0)
            ?? (up ? dialect.LatestVersion : throw new UsageException($"'kopi migrate get {CommandLine.Direction} down' needs {CommandLine.Target}, the version to end at."));
        var migrations = dialect.Render(direction, from, target, line.Get(CommandLine.Schema), line.Get(CommandLine.TablePrefix));

        if (dialect.SessionSettings is { } settings)
        {
            WriteBatch(settings);
        }

        foreach (var migration in migrations)
        {
            output.Write(string.Create(
                CultureInfo.InvariantCulture, $"-- KopiQueue {Name(direction)} {migration.Version}: {migration.Name}\n"));
            if (!migration.InTransaction)
            {
                output.Write("-- Run this version outside a transaction.\n");
            }

            foreach (var batch in migration.Batches)
            {
                WriteBatch(batch);
            }

            if (migration.CommitAfter && migration != migrations[^1])
            {
                var warning = string.Create(
                    CultureInfo.InvariantCulture, $"Commit version {migration.Version} before running later versions: they fail in the same transaction.");
                output.Write($"-- {warning}\n\n");
                error.WriteLine(
                    $"kopi: warning: {warning} If your tool runs each file in one transaction, put the later versions in another file ({CommandLine.From}, {CommandLine.Target}).");
            }
        }

        return Success;

        void WriteBatch(string batch)
        {
            output.Write(batch.ReplaceLineEndings("\n").Trim('\n') + "\n");
            output.Write(dialect.BatchSeparator is { } separator ? separator + "\n\n" : "\n");
        }
    }

    private async Task<int> WithMigratorAsync(CommandLine line, string provider, Func<KopiMigrator, Task<int>> run)
    {
        var connection = line.Get(CommandLine.Connection) ?? environment(ConnectionVariable);
        if (string.IsNullOrWhiteSpace(connection))
        {
            throw new UsageException($"A connection string is required: set the {ConnectionVariable} environment variable, or use {CommandLine.Connection}.");
        }

        CheckConnectionString(connection, provider);
        var schema = line.Get(CommandLine.Schema);
        var prefix = line.Get(CommandLine.TablePrefix);
        if (provider == SqlServer)
        {
            return await run(new SqlServerDriver(connection, new SqlServerDriverOptions
            {
                Schema = schema ?? SqlServerMigrationDriver.DefaultSchema,
                TablePrefix = prefix ?? SqlServerMigrationDriver.DefaultTablePrefix,
            }).CreateMigrator()).ConfigureAwait(false);
        }

        var dataSource = NpgsqlDataSource.Create(connection);
        await using (dataSource.ConfigureAwait(false))
        {
            return await run(new NpgsqlDriver(dataSource, new NpgsqlDriverOptions
            {
                Schema = schema,
                TablePrefix = prefix ?? NpgsqlMigrationDriver.DefaultTablePrefix,
            }).CreateMigrator()).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Parses the connection string first, so that its errors never reach the output: they can name a "keyword" that is
    /// really the end of a password with a semicolon in it.
    /// </summary>
    private static void CheckConnectionString(string connection, string provider)
    {
        try
        {
            DbConnectionStringBuilder _ = provider == Postgres
                ? new NpgsqlConnectionStringBuilder(connection)
                : new SqlConnectionStringBuilder(connection);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException
            or InvalidCastException or OverflowException or NotSupportedException)
        {
            throw new UsageException(
                $"The connection string isn't a valid ADO.NET connection string for {provider}. URLs such as postgres://... aren't supported. Quote values that contain semicolons.");
        }
    }

    private static string Name(MigrationDirection direction) => direction == MigrationDirection.Up ? "up" : "down";
}

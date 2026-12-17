using System.Data.Common;
using System.Security.Cryptography;
using KopiQueue.Migrations;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace KopiQueue.StressTests;

/// <summary>
/// A run's own schema (PostgreSQL) or database (SQL Server), on the test server that <c>KOPI_TEST_PG</c> or
/// <c>KOPI_TEST_MSSQL</c> names, migrated, and dropped afterwards unless kept. Every connection of the run carries an
/// application name starting <see cref="SessionPrefix"/>, so the runner kills only its own sessions; its checks use
/// <see cref="Admin"/>, whose name doesn't, so they are never killed.
/// </summary>
internal sealed class StressDatabase : IAsyncDisposable
{
    private readonly StressSettings _settings;
    private readonly string _serverConnectionString;

    private StressDatabase(StressSettings settings, string serverConnectionString, string runId)
    {
        _settings = settings;
        _serverConnectionString = serverConnectionString;
        RunId = runId;
        Schema = settings.Driver == StressDriver.Postgres ? $"kopi_stress_{runId}" : "dbo";
        Database = settings.Driver == StressDriver.SqlServer ? $"kopi_stress_{runId}" : null;
        Admin = Dialect(ConnectionString($"kopi-admin-{runId}"));
    }

    public string RunId { get; }

    /// <summary>The schema of KopiQueue's tables: the run's own on PostgreSQL, <c>dbo</c> in the run's database on SQL Server.</summary>
    public string Schema { get; }

    /// <summary>The run's database on SQL Server.</summary>
    public string? Database { get; }

    /// <summary>The start of the application name of every session the runner may kill.</summary>
    public string SessionPrefix => $"kopi-stress-{RunId}-";

    /// <summary>The runner's own connections: never killed.</summary>
    public Dialect Admin { get; }

    public static string? ServerVariable(StressDriver driver) => driver == StressDriver.Postgres ? "KOPI_TEST_PG" : "KOPI_TEST_MSSQL";

    public static async Task<StressDatabase> CreateAsync(StressSettings settings)
    {
        var variable = ServerVariable(settings.Driver)!;
        var server = Environment.GetEnvironmentVariable(variable) is { Length: > 0 } value
            ? value
            : throw new InvalidOperationException($"Set {variable} to the test server's connection string.");
        var database = new StressDatabase(settings, server, RandomNumberGenerator.GetHexString(8, lowercase: true));
        await database.CreateAsync();
        return database;
    }

    /// <summary>A connection string for the run, with an application name of its own.</summary>
    public string ConnectionString(string applicationName)
    {
        var connectionString = Database is null
            ? _serverConnectionString
            : new SqlConnectionStringBuilder(_serverConnectionString) { InitialCatalog = Database }.ConnectionString;
        return StressTests.Dialect.WithApplicationName(_settings.Driver, connectionString, applicationName);
    }

    /// <summary>The connection string of a session the runner may kill: <see cref="SessionPrefix"/> and a name.</summary>
    public string KillableConnectionString(string name) => ConnectionString(SessionPrefix + name);

    public Dialect Dialect(string connectionString) => StressTests.Dialect.For(_settings.Driver, connectionString, Schema);

    /// <summary>The server's version, for the report.</summary>
    public async Task<string> ServerVersionAsync()
    {
        var sql = _settings.Driver == StressDriver.Postgres ? "SELECT version()" : "SELECT @@VERSION";
        var rows = await Sql.RowsAsync(Admin, sql, r => r.GetString(0));
        return rows[0].Split('\n')[0].Trim();
    }

    public async ValueTask DisposeAsync()
    {
        await Admin.DisposeAsync();
        NpgsqlConnection.ClearAllPools();
        SqlConnection.ClearAllPools();
        if (_settings.Keep)
        {
            return;
        }

        await using var server = StressTests.Dialect.For(_settings.Driver, StressTests.Dialect.WithApplicationName(_settings.Driver, _serverConnectionString, $"kopi-admin-{RunId}"), Schema);
        try
        {
            await Sql.ExecAsync(server, _settings.Driver == StressDriver.Postgres
                ? $"DROP SCHEMA {Schema} CASCADE"
                : $"ALTER DATABASE [{Database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{Database}];");
        }
        catch (DbException e)
        {
            // Said, not thrown: an exception here would hide how the run ended, as when the server is gone.
            await Console.Error.WriteLineAsync($"Couldn't drop {Database ?? Schema}, so drop it yourself: {e.Message}");
        }
    }

    private async Task CreateAsync()
    {
        await using var server = StressTests.Dialect.For(_settings.Driver, StressTests.Dialect.WithApplicationName(_settings.Driver, _serverConnectionString, $"kopi-admin-{RunId}"), Schema);
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var probe = await server.OpenAsync(); // a server still starting, as in CI
                break;
            }
            catch (Exception e) when (attempt < 30 && e is NpgsqlException or SqlException)
            {
                await Task.Delay(TimeSpan.FromSeconds(2));
            }
        }

        if (_settings.Driver == StressDriver.Postgres)
        {
            await Sql.ExecAsync(server, $"CREATE SCHEMA {Schema}");
        }
        else
        {
            await Sql.ExecAsync(server, $"CREATE DATABASE [{Database}]");
            if (_settings.ReadCommittedSnapshot)
            {
                await Sql.ExecAsync(server, $"ALTER DATABASE [{Database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE");
            }
        }

        await Admin.CreateDriver().CreateMigrator().MigrateAsync(MigrationDirection.Up);
        await Sql.ExecAsync(Admin, Admin.CreateRunsSql);
    }
}

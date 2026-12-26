using Npgsql;
using Testcontainers.PostgreSql;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// A fresh PostgreSQL database per test class.
/// Server: <c>KOPI_TEST_PG</c> (an admin connection string), otherwise a Testcontainers <c>postgres</c> container
/// (image overridable with <c>KOPI_TEST_PG_IMAGE</c>), started once per test run.
/// </summary>
public sealed class PostgresFixture : DatabaseFixture
{
    public const string EnvironmentVariable = "KOPI_TEST_PG";
    public const string ImageEnvironmentVariable = "KOPI_TEST_PG_IMAGE";
    public const string DefaultImage = "postgres:18";

    private static readonly Lazy<Task<TestServer>> SharedServer = new(() =>
        TestEnvironment.ResolveAsync(EnvironmentVariable, StartContainerAsync, ProbeAsync));

    private static PostgreSqlContainer? _container;

    /// <summary>Creates a data source for this fixture's database. The caller disposes it.</summary>
    public NpgsqlDataSource CreateDataSource() => NpgsqlDataSource.Create(ConnectionString);

    protected override Task<TestServer> GetServerAsync() => SharedServer.Value;

    protected override async Task CreateDatabaseAsync(string adminConnectionString, CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(adminConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{DatabaseName}\"", conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Drops the database after the run's last test when the test project registered <see cref="DeferredDatabaseDrops"/>,
    /// and at once otherwise. Until then the database takes no connections and has none, so what a test left running
    /// can't use up the server's connections.
    /// </summary>
    protected override async Task DropDatabaseAsync(string adminConnectionString, CancellationToken ct)
    {
        if (!DeferredDatabaseDrops.IsRegistered)
        {
            await DropNowAsync(adminConnectionString, DatabaseName, ct);
            return;
        }

        var name = DatabaseName;
        await using (var conn = new NpgsqlConnection(adminConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand(
                $"""
                ALTER DATABASE "{name}" WITH ALLOW_CONNECTIONS false;
                SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{name}' AND pid <> pg_backend_pid();
                """, conn);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        DeferredDatabaseDrops.Add(later => DropNowAsync(adminConnectionString, name, later));
    }

    private static async Task DropNowAsync(string adminConnectionString, string name, CancellationToken ct)
    {
        // Every pool of the process, so only without other tests running or, as before, when drops are not deferred.
        NpgsqlConnection.ClearAllPools();
        await using var conn = new NpgsqlConnection(adminConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)", conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <remarks>
    /// Idle connections are closed after 10 seconds, not Npgsql's 5 minutes: with the drops deferred, nothing else closes
    /// the ones that tests leave in pools they never dispose, and the classes that run in parallel would use up the
    /// server's connections.
    /// </remarks>
    protected override string BuildConnectionString(string adminConnectionString, string databaseName) =>
        new NpgsqlConnectionStringBuilder(adminConnectionString)
        {
            Database = databaseName,
            ConnectionIdleLifetime = 10,
            ConnectionPruningInterval = 5,
        }.ConnectionString;

    private static async Task<string> StartContainerAsync()
    {
        var image = Environment.GetEnvironmentVariable(ImageEnvironmentVariable) ?? DefaultImage;
        _container = new PostgreSqlBuilder(image).Build();
        await _container.StartAsync();
        return _container.GetConnectionString();
    }

    private static async Task ProbeAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(ct);
    }
}

using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using KopiQueue.TestInfrastructure.Conformance;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// The driver conformance suite on SQL Server with the permissions the user guide lists (NFR-SEC-04, plan task 7.6):
/// migrations as a migration user, everything else as an app user.
/// </summary>
public sealed class SqlServerLeastPrivilegeTests(SqlServerLeastPrivilegeFixture fixture)
    : LeastPrivilegeTests<SqlServerLeastPrivilegeFixture>(fixture), IClassFixture<SqlServerLeastPrivilegeFixture>;

/// <summary>
/// A fresh database with two users of its own, granted exactly what <c>docs/wiki/SQL-Server-and-Azure-SQL.md</c> lists.
/// Their logins belong to the server, not the database, so each fixture's have random names and are dropped with it.
/// </summary>
public sealed class SqlServerLeastPrivilegeFixture : LeastPrivilegeConformanceFixture
{
    private readonly SqlServerFixture _database = new();
    private readonly string _migrator = "kq_mig_" + Guid.NewGuid().ToString("N")[..12];
    private readonly string _app = "kq_app_" + Guid.NewGuid().ToString("N")[..12];
    private readonly string _password = "Kq1!" + Guid.NewGuid().ToString("N");

    /// <inheritdoc />
    public override void SkipIfUnavailable() => _database.SkipIfUnavailable();

    /// <inheritdoc />
    public override async ValueTask InitializeAsync()
    {
        await _database.InitializeAsync();
        if (string.IsNullOrEmpty(_database.ConnectionString))
        {
            return;
        }

        foreach (var user in new[] { _migrator, _app })
        {
            await _database.ExecuteAsync($"CREATE LOGIN [{user}] WITH PASSWORD = N'{_password}', CHECK_POLICY = OFF");
            await _database.ExecuteAsync($"CREATE USER [{user}] FOR LOGIN [{user}]");
        }
    }

    /// <inheritdoc />
    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        var admin = _database.AdminConnectionString;
        await _database.DisposeAsync(); // drops the database, its users and their sessions
        if (!string.IsNullOrEmpty(admin))
        {
            await using var connection = new SqlConnection(admin);
            await connection.OpenAsync();
            foreach (var user in new[] { _migrator, _app })
            {
                await using var drop = new SqlCommand($"IF SUSER_ID(N'{user}') IS NOT NULL DROP LOGIN [{user}]", connection);
                await drop.ExecuteNonQueryAsync();
            }
        }
    }

    /// <inheritdoc />
    public override async Task CreateTableAsync(ConformanceSchema schema, CancellationToken cancellationToken)
    {
        var name = ((SqlServerDriver)schema.Driver).Schema;
        await using var connection = new SqlConnection(ConnectionStringFor(_app));
        await connection.OpenAsync(cancellationToken);
        await using var cmd = new SqlCommand($"CREATE TABLE [{name}].not_allowed (id bigint)", connection);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <inheritdoc />
    /// <remarks>229: permission denied on an object; 262: permission denied in the database; 2760: no such schema, or no permission on it.</remarks>
    public override bool IsPermissionDenied(Exception exception) =>
        exception is SqlException { Number: 229 or 262 or 2760 };

    /// <summary>A schema the migration user may create tables in, and a driver on it as that user.</summary>
    protected override async Task<ConformanceSchema> CreateSchemaCoreAsync(CancellationToken cancellationToken)
    {
        var name = "c_" + Guid.NewGuid().ToString("N")[..12];
        await _database.ExecuteAsync($"CREATE SCHEMA [{name}]");
        await _database.ExecuteAsync(
            $"""
            GRANT CREATE TABLE TO [{_migrator}];
            GRANT ALTER, SELECT, INSERT, UPDATE, DELETE ON SCHEMA::[{name}] TO [{_migrator}];
            """);
        return Schema(name, _migrator);
    }

    /// <summary>Grants the app user the guide's permissions on the migrated schema, and returns a driver as that user.</summary>
    protected override async Task<ConformanceSchema> AfterMigrationAsync(ConformanceSchema migrated, CancellationToken cancellationToken)
    {
        var name = ((SqlServerDriver)migrated.Driver).Schema;
        await _database.ExecuteAsync(
            $"""
            GRANT SELECT, INSERT, UPDATE, DELETE ON [{name}].kopi_job TO [{_app}];
            GRANT SELECT, INSERT, UPDATE, DELETE ON [{name}].kopi_leader TO [{_app}];
            GRANT SELECT, INSERT, UPDATE, DELETE ON [{name}].kopi_queue TO [{_app}];
            """);
        return Schema(name, _app);
    }

    /// <summary>A driver on <paramref name="name"/> as <paramref name="user"/>; the suite's own reads and writes run as the admin.</summary>
    private ConformanceSchema Schema(string name, string user)
    {
        var cs = ConnectionStringFor(user);
        var admin = _database.ConnectionString;
        return new ConformanceSchema(
            new SqlServerDriver(cs, new SqlServerDriverOptions { Schema = name }),
            async ct =>
            {
                var connection = new SqlConnection(cs);
                await connection.OpenAsync(ct);
                return new CallerTransaction(connection, await connection.BeginTransactionAsync(ct));
            },
            async (kind, ct) =>
            {
                // READPAST: under locking READ COMMITTED a plain count would wait for a caller's uncommitted inserts.
                await using var conn = new SqlConnection(admin);
                await conn.OpenAsync(ct);
                await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM [{name}].kopi_job WITH (READPAST) WHERE kind = @kind", conn);
                cmd.Parameters.AddWithValue("@kind", kind);
                return (long)(await cmd.ExecuteScalarAsync(ct))!;
            },
            () => ValueTask.CompletedTask,
            async (id, key, states, ct) =>
            {
                await using var conn = new SqlConnection(admin);
                await conn.OpenAsync(ct);
                await using var cmd = new SqlCommand($"UPDATE [{name}].kopi_job SET unique_key = @key, unique_states = @states WHERE id = @id", conn);
                cmd.Parameters.AddWithValue("@id", id);
                cmd.Parameters.AddWithValue("@key", key);
                cmd.Parameters.AddWithValue("@states", states);
                await cmd.ExecuteNonQueryAsync(ct);
            });
    }

    private string ConnectionStringFor(string user) =>
        new SqlConnectionStringBuilder(_database.ConnectionString) { UserID = user, Password = _password, IntegratedSecurity = false }.ConnectionString;
}

using KopiQueue.TestInfrastructure;
using KopiQueue.TestInfrastructure.Conformance;
using Npgsql;

namespace KopiQueue.Npgsql.Tests;

/// <summary>
/// The driver conformance suite on PostgreSQL with the permissions the user guide lists (NFR-SEC-04, plan task 7.6):
/// migrations as a migration user, everything else as an app user.
/// </summary>
public sealed class NpgsqlLeastPrivilegeTests(NpgsqlLeastPrivilegeFixture fixture)
    : LeastPrivilegeTests<NpgsqlLeastPrivilegeFixture>(fixture), IClassFixture<NpgsqlLeastPrivilegeFixture>;

/// <summary>
/// A fresh database with two login roles of its own, granted exactly what <c>docs/wiki/PostgreSQL.md</c> lists. Roles
/// belong to the server, not the database, so each fixture's have random names and are dropped with it.
/// </summary>
public sealed class NpgsqlLeastPrivilegeFixture : LeastPrivilegeConformanceFixture
{
    private readonly PostgresFixture _database = new();
    private readonly string _migrator = "kq_mig_" + Guid.NewGuid().ToString("N")[..12];
    private readonly string _app = "kq_app_" + Guid.NewGuid().ToString("N")[..12];
    private readonly string _password = Guid.NewGuid().ToString("N");
    private NpgsqlDataSource? _admin;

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

        _admin = _database.CreateDataSource();
        foreach (var role in new[] { _migrator, _app })
        {
            await ExecuteAsync($"CREATE ROLE {role} LOGIN PASSWORD '{_password}'", CancellationToken.None);
            await ExecuteAsync($"GRANT CONNECT ON DATABASE \"{_database.DatabaseName}\" TO {role}", CancellationToken.None);
        }
    }

    /// <inheritdoc />
    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        if (_admin is not null)
        {
            await _admin.DisposeAsync();
        }

        var admin = _database.AdminConnectionString;
        await _database.DisposeAsync(); // drops the database, and with it everything the roles own or were granted
        if (string.IsNullOrEmpty(admin))
        {
            return;
        }

        if (DeferredDatabaseDrops.IsRegistered)
        {
            // The database is dropped after the run's last test; the roles can only go after it, so they wait in line behind it.
            DeferredDatabaseDrops.Add(ct => DropRolesAsync(admin, ct));
        }
        else
        {
            await DropRolesAsync(admin, CancellationToken.None);
        }
    }

    private async Task DropRolesAsync(string admin, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync(ct);
        await using var drop = new NpgsqlCommand($"DROP ROLE IF EXISTS {_migrator}, {_app}", connection);
        await drop.ExecuteNonQueryAsync(ct);
    }

    /// <inheritdoc />
    public override async Task CreateTableAsync(ConformanceSchema schema, CancellationToken cancellationToken)
    {
        var name = ((NpgsqlDriver)schema.Driver).Schema;
        await using var dataSource = NpgsqlDataSource.Create(ConnectionStringFor(_app));
        await using var cmd = dataSource.CreateCommand($"CREATE TABLE {name}.not_allowed (id bigint)");
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <inheritdoc />
    public override bool IsPermissionDenied(Exception exception) =>
        exception is PostgresException { SqlState: PostgresErrorCodes.InsufficientPrivilege };

    /// <summary>A schema the migration user may create objects in, and a driver on it as that user.</summary>
    protected override async Task<ConformanceSchema> CreateSchemaCoreAsync(CancellationToken cancellationToken)
    {
        var name = "c_" + Guid.NewGuid().ToString("N")[..12];
        await ExecuteAsync($"CREATE SCHEMA {name}", cancellationToken);
        await ExecuteAsync($"GRANT USAGE, CREATE ON SCHEMA {name} TO {_migrator}", cancellationToken);
        return Schema(name, _migrator);
    }

    /// <summary>Grants the app user the guide's permissions on the migrated schema, and returns a driver as that user.</summary>
    protected override async Task<ConformanceSchema> AfterMigrationAsync(ConformanceSchema migrated, CancellationToken cancellationToken)
    {
        var name = ((NpgsqlDriver)migrated.Driver).Schema!;
        await ExecuteAsync(
            $"""
            GRANT USAGE ON SCHEMA {name} TO {_app};
            GRANT SELECT, INSERT, UPDATE, DELETE ON {name}.river_job, {name}.river_leader, {name}.river_queue TO {_app};
            GRANT USAGE ON SEQUENCE {name}.river_job_id_seq TO {_app};
            """,
            cancellationToken);
        return Schema(name, _app);
    }

    /// <summary>A driver on <paramref name="name"/> as <paramref name="role"/>; the suite's own reads and writes run as the admin.</summary>
    private ConformanceSchema Schema(string name, string role)
    {
        var dataSource = NpgsqlDataSource.Create(ConnectionStringFor(role));
        var admin = _admin!;
        return new ConformanceSchema(
            new NpgsqlDriver(dataSource, new NpgsqlDriverOptions { Schema = name }),
            async ct =>
            {
                var connection = await dataSource.OpenConnectionAsync(ct);
                return new CallerTransaction(connection, await connection.BeginTransactionAsync(ct));
            },
            async (kind, ct) =>
            {
                await using var cmd = admin.CreateCommand($"SELECT count(*) FROM {name}.river_job WHERE kind = $1");
                cmd.Parameters.Add(new NpgsqlParameter { Value = kind });
                return (long)(await cmd.ExecuteScalarAsync(ct))!;
            },
            dataSource.DisposeAsync,
            async (id, key, states, ct) =>
            {
                await using var cmd = admin.CreateCommand(
                    $"UPDATE {name}.river_job SET unique_key = $2, unique_states = $3::integer::bit(8) WHERE id = $1");
                cmd.Parameters.Add(new NpgsqlParameter { Value = id });
                cmd.Parameters.Add(new NpgsqlParameter { Value = key });
                cmd.Parameters.Add(new NpgsqlParameter { Value = (int)states });
                await cmd.ExecuteNonQueryAsync(ct);
            });
    }

    private string ConnectionStringFor(string role) =>
        new NpgsqlConnectionStringBuilder(_database.ConnectionString) { Username = role, Password = _password }.ConnectionString;

    private async Task ExecuteAsync(string sql, CancellationToken cancellationToken)
    {
        await using var cmd = _admin!.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }
}

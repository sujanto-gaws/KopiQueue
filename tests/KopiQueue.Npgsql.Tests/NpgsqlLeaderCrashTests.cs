using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.TestInfrastructure;
using Npgsql;

namespace KopiQueue.Npgsql.Tests;

/// <summary>
/// The lease after a crash of the server (design §5.5; FR-MNT-01, NFR-REL-05). The leader table is UNLOGGED, so a crash
/// empties it while a leader may still think it leads. While it is empty, nobody wins until the server has been up for a
/// whole lease. A test can't crash the server, so it asks for a lease longer than the server has been up.
/// </summary>
public sealed class NpgsqlLeaderCrashTests(PostgresFixture db) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_empty_lease_table_is_won_only_once_the_server_has_been_up_for_a_whole_lease()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var executor = (await MigratedAsync(ds)).Driver.GetExecutor();
        var up = await UptimeAsync(ds);
        var longer = new LeaderElectParams { LeaderId = "a", Ttl = up + TimeSpan.FromHours(1) };
        var shorter = new LeaderElectParams { LeaderId = "b", Ttl = up / 2 };
        Assert.SkipWhen(shorter.Ttl < TimeSpan.FromSeconds(1), "The server started less than 2 s ago.");

        // No lease, and the server is younger than the lease asked for: as just after a crash.
        Assert.False(await executor.LeaderAttemptElectAsync(longer, Ct));

        // A lease the server has been up long enough for is won.
        Assert.True(await executor.LeaderAttemptElectAsync(shorter, Ct));

        // Once a lease row exists, the usual rules apply whatever the length: its holder wins it again.
        var holderLonger = new LeaderElectParams { LeaderId = shorter.LeaderId, Ttl = longer.Ttl };
        Assert.True(await executor.LeaderAttemptElectAsync(holderLonger, Ct));
        Assert.False(await executor.LeaderAttemptElectAsync(longer, Ct));

        // A resignation expires the lease and keeps the row, so another client wins it at once, however young the server.
        Assert.True(await executor.LeaderResignAsync(holderLonger.LeaderId, Ct));
        Assert.False(await executor.LeaderAttemptReelectAsync(holderLonger, Ct));
        Assert.False(await executor.LeaderResignAsync(holderLonger.LeaderId, Ct));
        Assert.True(await executor.LeaderAttemptElectAsync(longer, Ct));
    }

    /// <summary>
    /// A promoted standby has an empty lease table but started long ago, so the first election there writes a lease for
    /// nobody (design §5.5). A test can't promote a standby, so it writes that lease itself: nobody holds it or renews it,
    /// and once it has expired it is taken over like any other. On this server, which is no promoted standby, an empty
    /// table is won at once, as the test above shows.
    /// </summary>
    [Fact]
    public async Task The_lease_for_nobody_that_a_promoted_standby_gets_is_won_only_once_it_has_expired()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, schema) = await MigratedAsync(ds);
        var executor = driver.GetExecutor();
        const string Nobody = "kopiqueue: nobody leads until this lease ends (standby promoted)";
        Assert.Contains($"'{Nobody}'", ElectStatement(), StringComparison.Ordinal);
        await using (var cmd = ds.CreateCommand($"INSERT INTO {schema}.river_leader (leader_id, elected_at, expires_at) VALUES ('{Nobody}', now(), now() + interval '2 seconds')"))
        {
            await cmd.ExecuteNonQueryAsync(Ct);
        }

        var a = new LeaderElectParams { LeaderId = "a", Ttl = TimeSpan.FromSeconds(30) };
        Assert.False(await executor.LeaderAttemptElectAsync(a, Ct));
        Assert.False(await executor.LeaderAttemptReelectAsync(a, Ct));

        await Task.Delay(TimeSpan.FromSeconds(2.5), Ct);

        Assert.True(await executor.LeaderAttemptElectAsync(a, Ct));
        Assert.False(await executor.LeaderAttemptElectAsync(new LeaderElectParams { LeaderId = "b", Ttl = a.Ttl }, Ct));
        await using var read = ds.CreateCommand($"SELECT leader_id FROM {schema}.river_leader");
        Assert.Equal("a", await read.ExecuteScalarAsync(Ct));
    }

    /// <summary>
    /// A client is told it won only for its own lease: the statement must return no row when it wrote the lease for
    /// nobody. Its test for a promoted standby is false here, so this checks the statement's text.
    /// </summary>
    [Fact]
    public void The_election_returns_a_row_only_for_the_clients_own_lease()
    {
        var sql = ElectStatement().ReplaceLineEndings("\n");

        Assert.Contains("WHEN pg_last_xact_replay_timestamp() > pg_postmaster_start_time()", sql, StringComparison.Ordinal);
        Assert.EndsWith("SELECT leader_id FROM won WHERE leader_id = $1;\n", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_renewal_that_waited_behind_the_resignation_does_not_take_the_lease_back()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, schema) = await MigratedAsync(ds);
        var lease = new LeaderElectParams { LeaderId = "a", Ttl = TimeSpan.FromMinutes(1) };
        await using (var cmd = ds.CreateCommand($"INSERT INTO {schema}.river_leader (leader_id, elected_at, expires_at) VALUES ('a', now(), now() + interval '1 minute')"))
        {
            await cmd.ExecuteNonQueryAsync(Ct);
        }

        // A renewal in flight when the client stops: its transaction starts before the resignation's.
        await using var renewing = await ds.OpenConnectionAsync(Ct);
        await using var renewal = await renewing.BeginTransactionAsync(Ct);
        await using (var begin = new NpgsqlCommand("SELECT 1", renewing, renewal))
        {
            await begin.ExecuteScalarAsync(Ct);
        }

        await Task.Delay(50, Ct);
        await using var resigning = await ds.OpenConnectionAsync(Ct);
        await using var resignation = await resigning.BeginTransactionAsync(Ct);
        Assert.True(await driver.GetExecutor(resignation).LeaderResignAsync(lease.LeaderId, Ct));

        // The renewal waits for the resignation's row lock, then finds the lease expired.
        var renewed = driver.GetExecutor(renewal).LeaderAttemptReelectAsync(lease, Ct);
        await Task.Delay(300, Ct);
        Assert.False(renewed.IsCompleted);
        await resignation.CommitAsync(Ct);

        Assert.False(await renewed);
        await renewal.CommitAsync(Ct);
        await using var held = ds.CreateCommand($"SELECT count(*) FROM {schema}.river_leader WHERE expires_at > now()");
        Assert.Equal(0L, (long)(await held.ExecuteScalarAsync(Ct))!);
    }

    private static async Task<TimeSpan> UptimeAsync(NpgsqlDataSource ds)
    {
        await using var cmd = ds.CreateCommand("SELECT now() - pg_postmaster_start_time()");
        return (TimeSpan)(await cmd.ExecuteScalarAsync(Ct))!;
    }

    private static async Task<(IKopiDriver Driver, string Schema)> MigratedAsync(NpgsqlDataSource ds)
    {
        var schema = "k_" + Guid.NewGuid().ToString("N")[..12];
        await using (var cmd = ds.CreateCommand($"CREATE SCHEMA {schema}"))
        {
            await cmd.ExecuteNonQueryAsync(Ct);
        }

        var driver = new NpgsqlDriver(ds, new NpgsqlDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        return (driver, schema);
    }

    /// <summary>The election statement, as the driver embeds it.</summary>
    private static string ElectStatement()
    {
        using var stream = typeof(NpgsqlDriver).Assembly.GetManifestResourceStream("kopi-sql/leader_attempt_elect.sql")
            ?? throw new InvalidOperationException("leader_attempt_elect.sql is not embedded in the driver.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}

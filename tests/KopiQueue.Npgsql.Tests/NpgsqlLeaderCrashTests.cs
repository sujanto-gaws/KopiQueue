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
}

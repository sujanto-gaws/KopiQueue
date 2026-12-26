using KopiQueue.Drivers;
using KopiQueue.Migrations;
using Npgsql;

namespace KopiQueue.Npgsql.Tests;

/// <summary>
/// The lease after a real failover (design §5.5; FR-MNT-01, NFR-REL-05): a primary with a leader, and a streaming standby
/// that the test promotes. The leader table is unlogged, so the promoted server has none of its rows while the leader
/// from before may still think it leads.
/// </summary>
/// <remarks>
/// The servers come from <c>KOPI_TEST_PG_FAILOVER_PRIMARY</c> and <c>KOPI_TEST_PG_FAILOVER_STANDBY</c> (CI starts the pair
/// with <c>tests/pg-failover/start.sh</c>). Without them the test skips, unless <c>KOPI_REQUIRE_PG_FAILOVER=1</c> turns the
/// skip into a failure. A promotion cannot be undone, so the pair serves one run: this class has one test, and a second
/// run against the same pair skips.
/// </remarks>
public sealed class NpgsqlFailoverTests
{
    private const string Nobody = "kopiqueue: nobody leads until this lease ends (standby promoted)";
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(5);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_promoted_standby_gives_no_client_the_lease_until_a_whole_lease_has_passed()
    {
        await using var primary = NpgsqlDataSource.Create(Server("KOPI_TEST_PG_FAILOVER_PRIMARY"));
        await using var standby = NpgsqlDataSource.Create(Server("KOPI_TEST_PG_FAILOVER_STANDBY"));
        await ClaimAsync(primary);
        Assert.True(
            await ScalarAsync<bool>(standby, "SELECT pg_is_in_recovery()"),
            "The standby was promoted before: start a new pair with tests/pg-failover/start.sh.");

        // Before the failover: a client leads on the primary. Each server has been up for a lease, so the rule for a crash
        // (no lease from an empty table on a server younger than the lease) decides nothing below.
        var schema = "k_" + Guid.NewGuid().ToString("N")[..12];
        await ExecuteAsync(primary, $"CREATE SCHEMA {schema}");
        var options = new NpgsqlDriverOptions { Schema = schema };
        IKopiDriver before = new NpgsqlDriver(primary, options);
        await before.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        await WaitAsync(async () => await UptimeAsync(primary) > Ttl && await UptimeAsync(standby) > Ttl, "both servers have been up for a lease");
        var old = new LeaderElectParams { LeaderId = "old", Ttl = Ttl };
        Assert.True(await before.GetExecutor().LeaderAttemptElectAsync(old, Ct));

        // The standby has replayed everything the primary wrote, the schema included, and is then promoted.
        var written = await ScalarAsync<string>(primary, "SELECT pg_current_wal_lsn()::text");
        await WaitAsync(
            () => ScalarAsync<bool>(standby, $"SELECT pg_last_wal_replay_lsn() >= '{written}'::pg_lsn"), "the standby replayed the primary's writes");
        Assert.True(await ScalarAsync<bool>(standby, "SELECT pg_promote(true, 60)"));
        Assert.False(await ScalarAsync<bool>(standby, "SELECT pg_is_in_recovery()"));

        // After it: the lease is gone, the server is older than a lease, and the old leader has not stepped down yet.
        Assert.Equal(0L, await ScalarAsync<long>(standby, $"SELECT count(*) FROM {schema}.river_leader"));
        Assert.True(await UptimeAsync(standby) > Ttl);
        var after = ((IKopiDriver)new NpgsqlDriver(standby, options)).GetExecutor();
        var next = new LeaderElectParams { LeaderId = "new", Ttl = Ttl };

        // No client wins: the first election writes a lease for nobody. The old leader cannot renew here either.
        Assert.False(await after.LeaderAttemptElectAsync(next, Ct));
        Assert.Equal(Nobody, await ScalarAsync<string>(standby, $"SELECT leader_id FROM {schema}.river_leader"));
        Assert.False(await after.LeaderAttemptReelectAsync(old, Ct));
        Assert.False(await after.LeaderAttemptElectAsync(old, Ct));
        Assert.False(await after.LeaderAttemptElectAsync(next, Ct));

        // The lease for nobody lasts a whole lease from the first election, and is not extended by the attempts since.
        var left = await ScalarAsync<double>(standby, $"SELECT extract(epoch FROM expires_at - now())::float8 FROM {schema}.river_leader");
        Assert.InRange(left, 0.0, Ttl.TotalSeconds);
        await Task.Delay(TimeSpan.FromSeconds(left + 0.5), Ct);

        // Then it is taken over like any expired lease, by one client.
        Assert.True(await after.LeaderAttemptElectAsync(next, Ct));
        Assert.False(await after.LeaderAttemptElectAsync(old, Ct));
        Assert.Equal("new", await ScalarAsync<string>(standby, $"SELECT leader_id FROM {schema}.river_leader"));
    }

    private static string Server(string variable)
    {
        var value = Environment.GetEnvironmentVariable(variable);
        if (string.IsNullOrEmpty(value))
        {
            var message = $"No primary and standby to fail over: set {variable} (CI starts the pair with tests/pg-failover/start.sh).";
            if (Environment.GetEnvironmentVariable("KOPI_REQUIRE_PG_FAILOVER") == "1")
            {
                Assert.Fail(message);
            }

            Assert.Skip(message);
        }

        return value;
    }

    /// <summary>
    /// Claims the pair for this run, or skips: the test project runs on two runtimes at once against one pair, and only
    /// one of them can promote the standby. Which runtime runs the test does not matter, since the rule is the server's.
    /// </summary>
    private static async Task ClaimAsync(NpgsqlDataSource primary)
    {
        try
        {
            await ExecuteAsync(primary, "CREATE SCHEMA kopi_failover_claimed");
        }
        catch (PostgresException e) when (e.SqlState is PostgresErrorCodes.DuplicateSchema or PostgresErrorCodes.UniqueViolation)
        {
            Assert.Skip("Another run of this test has this pair: start a new one with tests/pg-failover/start.sh.");
        }
    }

    private static async Task<TimeSpan> UptimeAsync(NpgsqlDataSource ds) =>
        TimeSpan.FromSeconds(await ScalarAsync<double>(ds, "SELECT extract(epoch FROM now() - pg_postmaster_start_time())::float8"));

    private static async Task<T> ScalarAsync<T>(NpgsqlDataSource ds, string sql)
    {
        await using var command = ds.CreateCommand(sql);
        return (T)(await command.ExecuteScalarAsync(Ct))!;
    }

    private static async Task ExecuteAsync(NpgsqlDataSource ds, string sql)
    {
        await using var command = ds.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(Ct);
    }

    private static async Task WaitAsync(Func<Task<bool>> condition, string what)
    {
        var limit = DateTime.UtcNow.AddSeconds(60);
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < limit, $"Not within 60 s: {what}.");
            await Task.Delay(200, Ct);
        }
    }
}

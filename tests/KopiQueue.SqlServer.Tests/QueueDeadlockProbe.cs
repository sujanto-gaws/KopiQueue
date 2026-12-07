using System.Collections.Concurrent;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// TEMPORARY probe for #229, removed before the PR is merged: repeats the concurrent writes to the queue table that
/// deadlocked in CI, so the CI step that reports deadlocks has graphs to show. It fails if any call failed, with how many.
/// </summary>
public sealed class QueueDeadlockProbe(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private const int Rounds = 200;
    private const int Clients = 12;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Concurrent_queue_writes_do_not_deadlock()
    {
        db.SkipIfUnavailable();
        await db.ExecuteAsync("ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON");
        var schema = await db.CreateSchemaAsync();
        var cs = new SqlConnectionStringBuilder(db.ConnectionString) { MaxPoolSize = 4 * Clients }.ConnectionString;
        var driver = new SqlServerDriver(cs, new SqlServerDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        var executor = driver.Executor();
        var failures = new ConcurrentQueue<string>();
        var calls = new ConcurrentDictionary<string, int>();

        async Task TryAsync(string what, Func<Task> call)
        {
            calls.AddOrUpdate(what, 1, (_, n) => n + 1);
            try
            {
                await call();
            }
            catch (SqlException e)
            {
                failures.Enqueue($"{what}: error {e.Number}: {e.Message}");
            }
        }

        Task Together(int clients, string what, Func<Task> call) =>
            Task.WhenAll(Enumerable.Range(0, clients).Select(_ => Task.Run(() => TryAsync(what, call), Ct)));

        for (var round = 0; round < Rounds; round++)
        {
            // The snapshot-session test's case: clients creating the same new queues at once on pooled sessions left in
            // SNAPSHOT, then refreshing them.
            await LeaveSnapshotAsync(driver.Connections.ConnectionString, Clients);
            string[] names = [.. Enumerable.Range(0, 10).Select(i => $"r{round:D3}_q{i}")];
            await Together(Clients, "create the same queues", () => executor.QueueCreateOrSetUpdatedAtManyAsync(names, Ct));
            await Together(Clients, "refresh the same queues", () => executor.QueueCreateOrSetUpdatedAtManyAsync(names, Ct));

            // Clients creating different new queues whose names interleave, so they fall in the same gaps of the index.
            await Task.WhenAll(Enumerable.Range(0, Clients).Select(c => Task.Run(() => TryAsync(
                "create interleaved queues",
                () => executor.QueueCreateOrSetUpdatedAtManyAsync([.. Enumerable.Range(0, 5).Select(i => $"r{round:D3}_i{i}_{c:D2}")], Ct)), Ct)));

            // #226's case: the queue cleaner deleting a stale queue while a client creates its own queue, which sorts
            // between the stale queue and a recent one.
            await db.ExecuteAsync(
                $"""
                INSERT INTO [{schema}].kopi_queue (name, created_at, updated_at)
                VALUES (N'c{round:D3}_abandoned', DATEADD(day, -2, SYSUTCDATETIME()), DATEADD(day, -2, SYSUTCDATETIME())),
                       (N'c{round:D3}_recent', SYSUTCDATETIME(), SYSUTCDATETIME())
                """);
            await Task.WhenAll(
                Together(2, "delete expired queues", () => executor.QueueDeleteExpiredAsync(
                    new QueueDeleteExpiredParams { Retention = TimeSpan.FromDays(1), Max = 1_000 }, Ct)),
                Together(2, "create a queue beside the cleaner", () => executor.QueueCreateOrSetUpdatedAtManyAsync([$"c{round:D3}_cleaner_work"], Ct)));
        }

        Assert.True(
            failures.IsEmpty,
            $"{failures.Count} of {calls.Values.Sum()} calls failed ({string.Join(", ", calls.Select(c => $"{c.Key}: {c.Value}"))}):"
            + Environment.NewLine + string.Join(Environment.NewLine, failures.Take(20)));
    }

    /// <summary>Opens <paramref name="sessions"/> pooled sessions at once and leaves each in SNAPSHOT, as the snapshot-session tests do.</summary>
    private static async Task LeaveSnapshotAsync(string connectionString, int sessions)
    {
        var connections = new List<SqlConnection>();
        try
        {
            for (var i = 0; i < sessions; i++)
            {
                var connection = new SqlConnection(connectionString);
                connections.Add(connection);
                await connection.OpenAsync(Ct);
                await using var cmd = new SqlCommand("SET TRANSACTION ISOLATION LEVEL SNAPSHOT", connection);
                await cmd.ExecuteNonQueryAsync(Ct);
            }
        }
        finally
        {
            foreach (var connection in connections)
            {
                await connection.DisposeAsync();
            }
        }
    }
}

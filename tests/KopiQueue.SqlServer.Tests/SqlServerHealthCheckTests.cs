using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// The database health check with READ_COMMITTED_SNAPSHOT off, SQL Server's default, where reads wait for writers (plan
/// task 6.5: FR-OBS-05). The shared hosting suite covers the rest.
/// </summary>
public sealed class SqlServerHealthCheckTests(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_open_transaction_that_changed_a_queue_does_not_hold_up_the_database_check()
    {
        db.SkipIfUnavailable();
        var schema = "x_" + Guid.NewGuid().ToString("N")[..12];
        await db.ExecuteAsync($"CREATE SCHEMA [{schema}]");
        var options = new SqlServerDriverOptions { Schema = schema };
        IKopiDriver driver = new SqlServerDriver(db.ConnectionString, options);
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        await driver.GetExecutor().QueueCreateOrSetUpdatedAtManyAsync(["jobs"], Ct);
        var services = new ServiceCollection().AddLogging();
        services.AddKopiQueue(kq => kq.UseSqlServer(db.ConnectionString, options));
        services.AddHealthChecks().AddKopiQueue(timeout: TimeSpan.FromSeconds(10));
        await using var provider = services.BuildServiceProvider();
        await using var connection = await db.OpenConnectionAsync(Ct);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
        await using (var update = new SqlCommand($"UPDATE [{schema}].kopi_queue SET paused_at = SYSUTCDATETIME() WHERE name = N'jobs'", connection, transaction))
        {
            Assert.Equal(1, await update.ExecuteNonQueryAsync(Ct));
        }

        // The control: a read of that queue does wait for the transaction.
        var locked = provider.GetRequiredService<IKopiClient>().QueueGetAsync("jobs", Ct);
        await Task.Delay(500, Ct);
        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync(Ct);
        var waited = !locked.IsCompleted;
        await transaction.RollbackAsync(Ct);

        Assert.NotNull(await locked);
        Assert.True(waited, "The read of the changed queue did not wait, so this test shows nothing.");
        Assert.Equal(HealthStatus.Healthy, report.Entries["kopiqueue-database"].Status);
    }
}

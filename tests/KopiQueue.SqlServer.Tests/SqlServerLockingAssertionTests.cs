using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.Testing;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// The insertion assertions with READ_COMMITTED_SNAPSHOT off, SQL Server's default, where reads wait for writers (plan
/// task 6.6: FR-TST-01). The shared suite covers the rest, with it on.
/// </summary>
public sealed class SqlServerLockingAssertionTests(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_read_in_the_transaction_does_not_wait_for_it_and_one_outside_does()
    {
        db.SkipIfUnavailable();
        var schema = "x_" + Guid.NewGuid().ToString("N")[..12];
        await db.ExecuteAsync($"CREATE SCHEMA [{schema}]");
        var driver = new SqlServerDriver(db.ConnectionString, new SqlServerDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        var client = new KopiClient(driver);
        await using var connection = await db.OpenConnectionAsync(Ct);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
        await client.InsertAsync(new LockedArgs(5), transaction, cancellationToken: Ct);

        var job = await client.RequireInsertedAsync<LockedArgs>(transaction: transaction, cancellationToken: Ct);
        var outside = client.RequireNotInsertedAsync<LockedArgs>(cancellationToken: Ct);
        await Task.Delay(500, Ct);
        var waited = !outside.IsCompleted;
        await transaction.RollbackAsync(Ct);
        await outside;

        Assert.Equal(5, job.Args.Id);
        Assert.True(waited);
    }

    [JobKind("assert_locked")]
    public sealed record LockedArgs(int Id) : IJobArgs;
}

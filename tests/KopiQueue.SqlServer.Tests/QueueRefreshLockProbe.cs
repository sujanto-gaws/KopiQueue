using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// TEMPORARY (#226): which queue rows an open queue refresh locks, and the plan of its insert. Always fails, so CI prints
/// the report.
/// </summary>
public sealed partial class QueueRefreshLockProbe(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Report_the_locks_an_open_queue_refresh_holds()
    {
        db.SkipIfUnavailable();
        var report = new StringBuilder();
        foreach (var created in new[] { "a_new_queue", "cleaner_work" })
        {
            var schema = await db.CreateSchemaAsync();
            var driver = new SqlServerDriver(db.ConnectionString, new SqlServerDriverOptions { Schema = schema });
            await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
            await db.ExecuteAsync($"""
                INSERT INTO [{schema}].kopi_queue (name, created_at, updated_at) VALUES
                  (N'abandoned', DATEADD(day, -2, SYSUTCDATETIME()), DATEADD(day, -2, SYSUTCDATETIME())),
                  (N'recent', DATEADD(hour, -1, SYSUTCDATETIME()), DATEADD(hour, -1, SYSUTCDATETIME()))
                """);

            await using var connection = await db.OpenConnectionAsync(Ct);
            await using var tx = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
            await ((IKopiDriver)driver).GetExecutor(tx).QueueCreateOrSetUpdatedAtManyAsync([created], Ct);

            report.AppendLine(CultureInfo.InvariantCulture, $"refresh of {created}, transaction open; KEY locks on kopi_queue:");
            await using (var cmd = new SqlCommand(
                $"""
                SELECT l.request_mode, l.request_status, l.resource_description,
                       ISNULL((SELECT TOP (1) q.name FROM [{schema}].kopi_queue AS q WITH (NOLOCK) WHERE %%lockres%% = l.resource_description), N'(no row: end of index or uncommitted)')
                FROM sys.dm_tran_locks AS l
                JOIN sys.partitions AS p ON p.hobt_id = l.resource_associated_entity_id
                WHERE l.request_session_id = @@SPID AND l.resource_database_id = DB_ID() AND l.resource_type = 'KEY'
                  AND p.object_id = OBJECT_ID(N'[{schema}].kopi_queue')
                ORDER BY 4
                """,
                connection,
                tx))
            {
                await using var reader = await cmd.ExecuteReaderAsync(Ct);
                while (await reader.ReadAsync(Ct))
                {
                    report.AppendLine(CultureInfo.InvariantCulture, $"  {reader.GetString(0),-10} {reader.GetString(1),-6} {reader.GetString(2).Trim(),-16} {reader.GetString(3)}");
                }
            }

            await tx.RollbackAsync(Ct);

            var plans = await db.StringsAsync($"""
                SELECT CAST(p.query_plan AS nvarchar(max))
                FROM sys.dm_exec_query_stats AS s
                CROSS APPLY sys.dm_exec_sql_text(s.sql_handle) AS t
                CROSS APPLY sys.dm_exec_text_query_plan(s.plan_handle, s.statement_start_offset, s.statement_end_offset) AS p
                WHERE t.text LIKE N'%{schema}%' AND t.text LIKE N'%NOT EXISTS%'
                  AND SUBSTRING(t.text, s.statement_start_offset / 2 + 1, 40) LIKE N'INSERT%'
                """);
            foreach (var plan in plans)
            {
                report.AppendLine("  insert plan: " + string.Join(" > ", Operator().Matches(plan).Select(m => m.Groups[1].Value + (m.Groups[2].Success ? $" [{m.Groups[2].Value}]" : ""))));
                report.AppendLine("  insert plan objects: " + string.Join(", ", ObjectRef().Matches(plan).Select(m => m.Value)));
            }

            if (plans.Count == 0)
            {
                report.AppendLine("  insert plan: not found in the plan cache");
            }
        }

        Assert.Fail(Environment.NewLine + report);
    }

    [GeneratedRegex("PhysicalOp=\"([^\"]+)\"(?:[^>]*LogicalOp=\"([^\"]+)\")?")]
    private static partial Regex Operator();

    [GeneratedRegex("<Object [^>]*kopi_queue[^>]*/>")]
    private static partial Regex ObjectRef();
}

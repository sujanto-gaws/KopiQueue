using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Migrations;
using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// TEMPORARY (#219): delete-many before and after its table variable went, alternating on the same server. Each run is
/// rolled back. Reports each statement's time and the tempdb pages its session allocated. Always fails, so CI prints it.
/// </summary>
public sealed class DeleteManyTempdbProbe(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private const string OldSql = """
-- One statement of a delete for the admin API (FR-ADM-03). Filters as for job_list.sql, each null for any. @max the most
-- jobs, at most 1,000; the driver runs larger deletes as several statements in one transaction.
--
-- Deletes up to @max matching jobs in id order, never a running one. The jobs are found first, without locks, skipping
-- rows another transaction holds, such as a job a producer is fetching; the delete then checks the state again as it
-- holds each row. Returns the deleted jobs; the driver sorts them by id.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @matched TABLE (id bigint PRIMARY KEY);

INSERT INTO @matched (id)
SELECT TOP (@max) j.id
FROM {{schema}}{{prefix}}job AS j WITH (READPAST)
WHERE j.state <> 'running'
  AND (@ids IS NULL OR j.id IN (SELECT f.id FROM OPENJSON(@ids) WITH (id bigint '$') AS f))
  AND (@kinds IS NULL OR j.kind IN (SELECT f.kind COLLATE Latin1_General_100_BIN2 FROM OPENJSON(@kinds) WITH (kind nvarchar(128) '$') AS f))
  AND (@queues IS NULL OR j.queue IN (SELECT f.queue COLLATE Latin1_General_100_BIN2 FROM OPENJSON(@queues) WITH (queue nvarchar(128) '$') AS f))
  AND (@states IS NULL OR j.state IN (SELECT f.state COLLATE Latin1_General_100_BIN2 FROM OPENJSON(@states) WITH (state varchar(16) '$') AS f))
  AND (@priorities IS NULL OR j.priority IN (SELECT f.priority FROM OPENJSON(@priorities) WITH (priority smallint '$') AS f))
  AND @@metadata@@
ORDER BY j.id
OPTION (RECOMPILE);

DELETE j
OUTPUT
    deleted.id, deleted.kind, deleted.queue, deleted.state, deleted.priority, deleted.args, deleted.metadata,
    deleted.tags, deleted.attempt, deleted.max_attempts, deleted.attempted_at, deleted.attempted_by,
    deleted.errors, deleted.created_at, deleted.scheduled_at, deleted.finalized_at
-- FORCESEEK: the table variable is compiled with its real row count (SQL Server 2019 and later), and at 1,000 ids the
-- optimiser would rather scan the job table and hash-join, a locking scan of every row (design §8.1 rule 3).
FROM {{schema}}{{prefix}}job AS j WITH (READPAST, ROWLOCK, FORCESEEK)
JOIN @matched AS m ON m.id = j.id
WHERE j.state <> 'running';
""";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Report_delete_many_before_and_after()
    {
        db.SkipIfUnavailable();
        var schema = await db.CreateSchemaAsync();
        var driver = new SqlServerDriver(db.ConnectionString, new SqlServerDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        var executor = ((IKopiDriver)driver).GetExecutor();
        foreach (var (kind, count) in new[] { ("other", 6_000), ("probe_1000", 1_000), ("probe_10", 10) })
        {
            for (var i = 0; i < count; i += 1_000)
            {
                await executor.JobInsertManyAsync([.. Enumerable.Range(0, Math.Min(1_000, count - i)).Select(_ => Job(kind))], Ct);
            }
        }

        var statements = new Dictionary<string, string>
        {
            ["before"] = OldSql.Replace("{{schema}}", $"[{schema}].", StringComparison.Ordinal).Replace("{{prefix}}", "kopi_", StringComparison.Ordinal),
            ["after"] = new SqlServerStatements(schema, SqlServerMigrationDriver.DefaultTablePrefix).JobDeleteMany,
        };
        var report = new StringBuilder();
        report.AppendLine(CultureInfo.InvariantCulture, $"server {await db.ScalarAsync("SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(30))")}");
        foreach (var size in new[] { 10, 1_000 })
        {
            var times = statements.Keys.ToDictionary(k => k, _ => new List<double>());
            var pages = statements.Keys.ToDictionary(k => k, _ => new List<(long User, long Internal)>());
            var deleted = statements.Keys.ToDictionary(k => k, _ => new HashSet<int>());
            for (var round = 0; round < 40; round++)
            {
                foreach (var name in round % 2 == 0 ? new[] { "before", "after" } : new[] { "after", "before" })
                {
                    var (ms, rows, user, @internal) = await RunAsync(statements[name], $"probe_{size}", size);
                    if (round >= 5)
                    {
                        times[name].Add(ms);
                        pages[name].Add((user, @internal));
                    }

                    deleted[name].Add(rows);
                }
            }

            foreach (var name in statements.Keys)
            {
                var t = times[name].Order().ToList();
                report.AppendLine(CultureInfo.InvariantCulture,
                    $"  {size,5} jobs {name,-6}: median {t[t.Count / 2]:0.0} ms, p95 {t[(int)(t.Count * 0.95)]:0.0} ms, max {t[^1]:0.0} ms; rows deleted {string.Join("/", deleted[name])}; tempdb pages per run: user {string.Join("/", pages[name].Select(p => p.User).Distinct().Order())}, internal {string.Join("/", pages[name].Select(p => p.Internal).Distinct().Order())}");
            }
        }

        Assert.Fail(Environment.NewLine + report);
    }

    private async Task<(double Ms, int Rows, long User, long Internal)> RunAsync(string sql, string kind, int max)
    {
        await using var connection = await db.OpenConnectionAsync(Ct);
        var before = await SpaceAsync(connection);
        var watch = Stopwatch.StartNew();
        var rows = 0;
        await using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct))
        {
            await using (var cmd = new SqlCommand(sql.Replace(SqlServerStatements.MetadataPlaceholder, "1 = 1", StringComparison.Ordinal), connection, transaction))
            {
                cmd.Parameters.AddRange(SqlServerExecutor.FilterParameters(new JobDeleteManyParams { Kinds = [kind] }, []));
                cmd.Parameters.Add(new SqlParameter("@max", SqlDbType.Int) { Value = max });
                await using var reader = await cmd.ExecuteReaderAsync(Ct);
                do
                {
                    while (await reader.ReadAsync(Ct))
                    {
                        rows++;
                    }
                }
                while (await reader.NextResultAsync(Ct));
            }

            watch.Stop();
            await transaction.RollbackAsync(Ct);
        }

        var after = await SpaceAsync(connection);
        return (watch.Elapsed.TotalMilliseconds, rows, after.User - before.User, after.Internal - before.Internal);
    }

    private static async Task<(long User, long Internal)> SpaceAsync(SqlConnection connection)
    {
        await using var cmd = new SqlCommand(
            "SELECT CAST(user_objects_alloc_page_count AS bigint), CAST(internal_objects_alloc_page_count AS bigint) FROM sys.dm_db_session_space_usage WHERE session_id = @@SPID",
            connection);
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        await reader.ReadAsync(Ct);
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static JobInsertParams Job(string kind) => new()
    {
        Kind = kind,
        ArgsJson = "{}",
        Queue = "default",
        State = JobState.Available,
        Priority = 1,
        MaxAttempts = 25,
        ScheduledAt = DateTimeOffset.UtcNow.AddHours(-1),
    };
}

using System.Data;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Migrations;
using KopiQueue.SqlServer.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// Plan-shape tests (plan task 5.8, design §8.1 rules 3–5, spike 0.9 D5): every statement the driver runs against the job
/// table reaches it through seeks, at small and at full (1,000-row) sizes on a table far larger than one statement, and
/// no statement's locks escalate. Without <c>FORCESEEK</c>, spike 0.9 saw the fetch flip to a clustered scan at larger
/// limits, read every row under <c>UPDLOCK</c> and escalate to a table lock that blocked every other producer.
/// </summary>
/// <remarks>
/// Query Store records the plans, including those of statements compiled with <c>OPTION (RECOMPILE)</c>, which the plan
/// cache does not keep. Delete-many's are the exception: the tests run its batch with <c>SET STATISTICS XML ON</c> and
/// check the actual plans (see <see cref="DeleteManyPlansAsync"/>). The lock promotions come from
/// <c>sys.dm_db_index_operational_stats</c>.
/// </remarks>
public sealed class SqlServerPlanShapeTests(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private const int Full = 1_000;

    /// <summary>The test's own statement, which Query Store records too (it drops comments, so a marker wouldn't do).</summary>
    private const string TestSetup = "SET finalized_at = DATEADD(day, -2, finalized_at)";

    /// <summary>
    /// Marks the reads that may scan: the admin list and delete-many's first step, compiled per call for their arbitrary
    /// filters. They read with <c>READPAST</c> or plain READ COMMITTED and lock nothing they don't delete.
    /// </summary>
    private const string FilteredRead = "OPTION (RECOMPILE)";

    /// <summary>
    /// Part of each statement that locks jobs, with its whitespace collapsed. The tests wait for all of them: a plan that
    /// Query Store hasn't recorded yet isn't checked, and a number of plans doesn't show which one is missing.
    /// </summary>
    private static readonly string[] LockingStatements =
    [
        "j.id AS i, j.scheduled_at AS s,", // schedule: locks the due jobs
        "UPDATE j SET state = CASE WHEN c.id IS NULL", // schedule
        "WITH locked AS (", // fetch
        "UPDATE j SET attempt = CASE", // save
        "UPDATE j SET state = r.state", // rescue
        ".kopi_job SET state = CASE WHEN state = 'running'", // cancel
        ".kopi_job SET state = 'available'", // retry
        ".kopi_job OUTPUT deleted.id", // delete
        ") AS expired JOIN", // the job cleaner
    ];

    /// <summary>Part of delete-many's delete, which locks the jobs it deletes. Its first step finds them and may scan.</summary>
    private const string DeleteManyDelete = "FROM OPENJSON(@matched)";

    /// <summary>Starts one job by ID, for the worker test harness. Only the small-table test runs it.</summary>
    private const string StartStatement = ".kopi_job SET state = 'running', attempt = attempt + 1";

    private static readonly XNamespace Showplan = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";

    private static readonly DateTimeOffset Past = DateTimeOffset.UtcNow.AddHours(-1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Every_job_statement_seeks_and_none_escalates()
    {
        db.SkipIfUnavailable();
        await db.ExecuteAsync(
            "ALTER DATABASE CURRENT SET QUERY_STORE = ON (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL)");
        var schema = await db.CreateSchemaAsync();
        var driver = new SqlServerDriver(db.ConnectionString, new SqlServerDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        var executor = driver.Executor();

        await RunEveryJobStatementAsync(executor, schema);

        var plans = await PlansAsync(schema, LockingStatements);
        Assert.True(plans.Count >= 20, $"Query Store recorded only {plans.Count} plans.");
        await ReportDeleteManyInQueryStoreAsync(plans);

        // After Query Store is read: see DeleteManyPlansAsync. The bulk queue still holds more than Full jobs.
        plans.AddRange(await DeleteManyPlansAsync(schema, "bulk", 10));
        plans.AddRange(await DeleteManyPlansAsync(schema, "bulk", Full));
        var scans = plans
            .Where(p => !p.Text.Contains(TestSetup, StringComparison.Ordinal) && !p.Text.Contains(FilteredRead, StringComparison.Ordinal))
            .SelectMany(p => JobTableAccess(p.Plan, schema).Where(op => !op.EndsWith("Seek", StringComparison.Ordinal)).Select(op => $"{op}: {Shorten(p.Text)}"))
            .Distinct()
            .ToList();
        Assert.True(scans.Count == 0, "Statements that scan the job table:\n" + string.Join("\n", scans));
        Assert.Equal(0L, await LockPromotionsAsync(schema));
    }

    [Fact]
    public async Task Statements_that_lock_jobs_seek_on_a_small_table_too()
    {
        // On a table of a few jobs, a scan is cheaper than a seek, so only a hint prevents it. Its locks on other jobs make
        // fetches skip them (READPAST) although they are available.
        db.SkipIfUnavailable();
        await db.ExecuteAsync(
            "ALTER DATABASE CURRENT SET QUERY_STORE = ON (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL)");
        var (schema, executor, _) = await CreateAsync();
        await executor.JobInsertManyAsync([Job(JobState.Available), Job(JobState.Available), Job(JobState.Available), Job(JobState.Scheduled)], Ct);

        await executor.JobScheduleAsync(new JobScheduleParams { Max = 10 }, Ct);
        var saved = Assert.Single(await FetchAsync(executor));
        await executor.JobSetStateIfRunningManyAsync([Completed(saved)], Ct);
        var running = Assert.Single(await FetchAsync(executor));

        // The server's clock can be the same for several statements (#158), so the job may not count as stuck yet. The
        // rescue takes the fetched job instead of the list's: for an empty list, it wouldn't run its statement.
        var now = (await executor.JobListStuckAsync(new JobListStuckParams { StuckAfter = TimeSpan.FromTicks(10), Max = 10 }, Ct)).Now;
        Assert.Single(await executor.JobRescueManyAsync(
            [new JobRescueParams
            {
                Id = running.Id, AttemptedAt = running.AttemptedAt!.Value, State = JobState.Retryable, ScheduledAt = Past,
                Error = new AttemptError { At = now, Attempt = running.Attempt, Error = "stuck" },
            }], Ct));
        await executor.JobStartAsync(new JobStartParams { Id = saved.Id, ClientId = "c" }, Ct);
        await executor.JobCancelAsync(saved.Id, Ct);
        await executor.JobRetryAsync(saved.Id, Ct);
        await executor.JobDeleteAsync(saved.Id, Ct);
        await executor.JobDeleteFinalizedAsync(new JobDeleteFinalizedParams { CompletedRetention = TimeSpan.FromDays(1), Max = 10 }, Ct);

        var plans = await PlansAsync(schema, [.. LockingStatements, StartStatement]);
        plans.AddRange(await DeleteManyPlansAsync(schema, "default", 10)); // in place of a call of the driver's delete-many
        var locking = plans
            .Where(p => Regex.IsMatch(p.Text, @"\b(UPDATE|DELETE|UPDLOCK)\b") && JobTableAccess(p.Plan, schema).Any())
            .ToList();
        Assert.True(locking.Count >= 10, $"Only {locking.Count} plans of statements that lock jobs were checked.");
        var scans = locking
            .SelectMany(p => JobTableAccess(p.Plan, schema).Where(op => !op.EndsWith("Seek", StringComparison.Ordinal)).Select(op => $"{op}: {Shorten(p.Text)}"))
            .Distinct()
            .ToList();
        Assert.True(scans.Count == 0, "Statements that lock jobs and scan a small job table:\n" + string.Join("\n", scans));
    }

    [Theory]
    [InlineData("save")]
    [InlineData("rescue")]
    [InlineData("schedule")]
    public async Task Updating_a_job_on_a_small_table_does_not_wait_for_a_job_another_transaction_inserted(string update)
    {
        db.SkipIfUnavailable();
        var (_, executor, driver) = await CreateAsync();
        await executor.JobInsertManyAsync([Job(update == "schedule" ? JobState.Scheduled : JobState.Available)], Ct);
        var running = update == "schedule" ? null : Assert.Single(await FetchAsync(executor));
        await using var connection = await db.OpenConnectionAsync(Ct);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
        await ((IKopiDriver)driver).GetExecutor(transaction).JobInsertManyAsync([Job(JobState.Available)], Ct);

        using var limit = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        limit.CancelAfter(TimeSpan.FromSeconds(10));
        var changed = update switch
        {
            "save" => (await executor.JobSetStateIfRunningManyAsync([Completed(running!)], limit.Token)).Count,
            "rescue" => (await executor.JobRescueManyAsync(
                [new JobRescueParams
                {
                    Id = running!.Id, AttemptedAt = running.AttemptedAt!.Value, State = JobState.Retryable, ScheduledAt = Past,
                    Error = new AttemptError { At = Past, Attempt = 1, Error = "stuck" },
                }], limit.Token)).Count,
            _ => (await executor.JobScheduleAsync(new JobScheduleParams { Max = 10 }, limit.Token)).Count,
        };

        Assert.Equal(1, changed);
        await transaction.RollbackAsync(Ct);
    }

    private static Task<IReadOnlyList<JobRow>> FetchAsync(IKopiExecutor executor) =>
        executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = "default", Max = 1, ClientId = "c" }, Ct);

    private static JobSetStateParams Completed(JobRow job) =>
        new() { Id = job.Id, State = JobState.Completed, FinalizedAt = DateTimeOffset.UtcNow };

    private async Task<(string Schema, IKopiExecutor Executor, SqlServerDriver Driver)> CreateAsync()
    {
        var schema = await db.CreateSchemaAsync();
        var driver = new SqlServerDriver(db.ConnectionString, new SqlServerDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        return (schema, driver.Executor(), driver);
    }

    /// <summary>Runs each statement that touches the job table, with as many rows as one statement may touch.</summary>
    private async Task RunEveryJobStatementAsync(IKopiExecutor executor, string schema)
    {
        // Far more rows than one statement touches, in several states, so a scan would show and a scan's locks escalate.
        for (var i = 0; i < 4; i++)
        {
            await executor.JobInsertFastAsync([.. Enumerable.Range(0, Full).Select(_ => Job(JobState.Available, queue: "bulk"))], Ct);
        }

        await executor.JobInsertManyAsync([.. Enumerable.Range(0, Full).Select(_ => Job(JobState.Scheduled))], Ct);
        await executor.JobInsertManyAsync([.. Enumerable.Range(0, Full).Select(i => Job(JobState.Available, key: Key(i)))], Ct);
        await executor.JobInsertManyAsync([.. Enumerable.Range(0, 10).Select(i => Job(JobState.Available, key: Key(i)))], Ct); // duplicates

        foreach (var max in new[] { 10, Full })
        {
            await executor.JobScheduleAsync(new JobScheduleParams { Max = max }, Ct);
        }

        var running = new List<JobRow>();
        foreach (var max in new[] { 10, Full })
        {
            running.AddRange(await executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = "default", Max = max, ClientId = "c" }, Ct));
        }

        Assert.Equal(10 + Full, running.Count);
        await executor.JobListCancelAttemptedAsync([.. running.Take(Full).Select(j => j.Id).Order()], Ct);
        await executor.JobCancelAsync(running[0].Id, Ct);

        var stuck = await executor.JobListStuckAsync(new JobListStuckParams { StuckAfter = TimeSpan.FromTicks(10), Max = Full }, Ct);
        Assert.NotEmpty(stuck.Jobs);
        await executor.JobRescueManyAsync(
            [.. stuck.Jobs.Take(500).Select(j => new JobRescueParams
            {
                Id = j.Id, AttemptedAt = j.AttemptedAt!.Value, State = JobState.Retryable, ScheduledAt = Past,
                Error = new AttemptError { At = stuck.Now, Attempt = j.Attempt, Error = "stuck" },
            })], Ct);
        await executor.JobSetStateIfRunningManyAsync(
            [.. running.Skip(500).Take(Full).Select(j => new JobSetStateParams { Id = j.Id, State = JobState.Completed, FinalizedAt = DateTimeOffset.UtcNow })], Ct);
        await executor.JobScheduleAsync(new JobScheduleParams { Max = Full }, Ct); // the rescued retryable jobs

        await db.ExecuteAsync($"UPDATE [{schema}].kopi_job {TestSetup} WHERE state = 'completed'");
        foreach (var max in new[] { 10, Full })
        {
            await executor.JobDeleteFinalizedAsync(new JobDeleteFinalizedParams { CompletedRetention = TimeSpan.FromDays(1), Max = max }, Ct);
        }

        var one = running[^1].Id;
        await executor.JobGetByIdAsync(one, Ct);
        await executor.JobRetryAsync(one, Ct);
        await executor.JobDeleteAsync(one, Ct);
        await executor.JobListAsync(new JobListQuery { Filter = new JobListParams { Queues = ["bulk"] }, Max = 100 }, Ct);
        await executor.JobListAsync(new JobListQuery { Filter = new JobListParams { Queues = ["bulk"] }, OrderBy = JobListOrderBy.ScheduledAt, Max = 100 }, Ct);
        foreach (var max in new[] { 10, Full })
        {
            await executor.JobDeleteManyAsync(new JobDeleteManyQuery { Filter = new JobDeleteManyParams { Queues = ["bulk"] }, Max = max }, Ct);
        }
    }

    /// <summary>
    /// The actual plans of delete-many's statements at <paramref name="max"/> jobs of <paramref name="queue"/>, from
    /// running the driver's own statement and parameters with <c>SET STATISTICS XML ON</c>, in a transaction that is then
    /// rolled back. Fails unless the delete's plan is among them.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Query Store on SQL Server 2025 RTM (17.0.1000.7) records none of this batch's statements, nor <c>job_list.sql</c>'s
    /// (#197). Each has a statement compiled with <c>OPTION (RECOMPILE)</c> that reads a filter through <c>OPENJSON</c>;
    /// with a filter set, no plan of the batch is cached either, on 2019 as well. Query Store on 2019 records them anyway.
    /// </para>
    /// <para>
    /// On 2025 RTM, such batches also put Query Store in read-only state now and then (<c>readonly_reason</c> 262144), and
    /// it then records nothing more. So the tests run this only after reading Query Store.
    /// </para>
    /// </remarks>
    private async Task<List<(string Text, string Plan)>> DeleteManyPlansAsync(string schema, string queue, int max)
    {
        var sql = new SqlServerStatements(schema, SqlServerMigrationDriver.DefaultTablePrefix).JobDeleteMany
            .Replace(SqlServerStatements.MetadataPlaceholder, "1 = 1", StringComparison.Ordinal); // as for a filter without metadata
        await using var connection = await db.OpenConnectionAsync(Ct);
        await using (var on = new SqlCommand("SET STATISTICS XML ON", connection))
        {
            await on.ExecuteNonQueryAsync(Ct);
        }

        var plans = new List<(string Text, string Plan)>();
        await using (var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct))
        {
            await using var cmd = new SqlCommand(sql, connection, transaction);
            cmd.Parameters.AddRange(SqlServerExecutor.FilterParameters(new JobDeleteManyParams { Queues = [queue] }, []));
            cmd.Parameters.Add(new SqlParameter("@max", SqlDbType.Int) { Value = max });
            await using (var reader = await cmd.ExecuteReaderAsync(Ct))
            {
                do
                {
                    var showplan = reader.FieldCount == 1 && reader.GetName(0).Contains("Showplan", StringComparison.Ordinal);
                    while (await reader.ReadAsync(Ct))
                    {
                        if (showplan)
                        {
                            plans.AddRange(XDocument.Parse(reader.GetString(0)).Descendants(Showplan + "StmtSimple")
                                .Select(s => ((string?)s.Attribute("StatementText") ?? string.Empty, s.ToString())));
                        }
                    }
                }
                while (await reader.NextResultAsync(Ct));
            }

            await transaction.RollbackAsync(Ct);
        }

        await using (var off = new SqlCommand("SET STATISTICS XML OFF", connection))
        {
            await off.ExecuteNonQueryAsync(Ct);
        }

        Assert.True(
            plans.Any(p => Flatten(p.Text).Contains(DeleteManyDelete, StringComparison.Ordinal)),
            $"No actual plan of delete-many's delete among {plans.Count}:\n" + string.Join("\n", plans.Select(p => Shorten(p.Text))));
        return plans;
    }

    /// <summary>
    /// Writes to the test's output whether Query Store recorded delete-many's delete, which it doesn't on every server
    /// (see <see cref="DeleteManyPlansAsync"/>). Its plan is checked either way.
    /// </summary>
    private async Task ReportDeleteManyInQueryStoreAsync(List<(string Text, string Plan)> plans)
    {
        var version = await db.ScalarAsync("SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128))");
        var recorded = plans.Any(p => Flatten(p.Text).Contains(DeleteManyDelete, StringComparison.Ordinal));
        TestContext.Current.TestOutputHelper?.WriteLine(
            $"SQL Server {version}: Query Store {(recorded ? "recorded" : "did not record")} delete-many's delete.");
    }

    /// <summary>
    /// The text and plan of every statement Query Store recorded on <paramref name="schema"/>'s tables, once they include
    /// each of <paramref name="expected"/>, within 30 s.
    /// </summary>
    /// <remarks>
    /// Query Store records plans in the background, so on a busy server the latest ones can be missing at first. A
    /// statement can have several plans, so its text isn't enough: this also waits for a query that it runs last.
    /// </remarks>
    private async Task<List<(string Text, string Plan)>> PlansAsync(string schema, IEnumerable<string> expected)
    {
        await db.ScalarAsync($"SELECT COUNT(*) AS last_query FROM [{schema}].kopi_queue");
        string[] all = [.. expected, "AS last_query"];
        var limit = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            var plans = await RecordedPlansAsync(schema);
            var texts = plans.Select(p => Flatten(p.Text)).ToList();
            var missing = all.Where(e => !texts.Any(t => t.Contains(e, StringComparison.Ordinal))).ToList();
            if (missing.Count == 0)
            {
                return plans;
            }

            if (DateTime.UtcNow >= limit)
            {
                // Read-only with reason 262144 is SQL Server 2025 RTM's state described at DeleteManyPlansAsync.
                var state = await db.ScalarAsync(
                    "SELECT CONCAT(actual_state_desc, ', readonly_reason ', readonly_reason) FROM sys.database_query_store_options");
                Assert.Fail(
                    $"Query Store ({state}; {plans.Count} plans on the schema) didn't record these statements within 30 s:\n"
                    + string.Join("\n", missing));
            }

            await Task.Delay(50, Ct);
        }
    }

    private async Task<List<(string Text, string Plan)>> RecordedPlansAsync(string schema)
    {
        await using var connection = await db.OpenConnectionAsync(Ct);
        await using var cmd = new SqlCommand(
            """
            SELECT t.query_sql_text, p.query_plan
            FROM sys.query_store_query_text AS t
            JOIN sys.query_store_query AS q ON q.query_text_id = t.query_text_id
            JOIN sys.query_store_plan AS p ON p.query_id = q.query_id
            WHERE t.query_sql_text LIKE @schema
            """,
            connection);
        cmd.Parameters.AddWithValue("@schema", "%" + schema + "%");
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        var plans = new List<(string, string)>();
        while (await reader.ReadAsync(Ct))
        {
            plans.Add((reader.GetString(0), reader.GetString(1)));
        }

        return plans;
    }

    /// <summary>The physical operators with which <paramref name="plan"/> reads the job table's indexes.</summary>
    private static IEnumerable<string> JobTableAccess(string plan, string schema) =>
        XDocument.Parse(plan)
            .Descendants(Showplan + "RelOp")
            .Where(op => op.Elements().Any(e => e.Name.LocalName is "IndexScan" or "TableScan" && e.Elements(Showplan + "Object").Any(o =>
                (string?)o.Attribute("Schema") == $"[{schema}]" && (string?)o.Attribute("Table") == "[kopi_job]")))
            .Select(op => (string)op.Attribute("PhysicalOp")!);

    private async Task<long> LockPromotionsAsync(string schema) => (long)(await db.ScalarAsync(
        $"SELECT CAST(ISNULL(SUM(index_lock_promotion_count), 0) AS bigint) FROM sys.dm_db_index_operational_stats(DB_ID(), OBJECT_ID(N'[{schema}].kopi_job'), NULL, NULL)"))!;

    private static string Shorten(string text)
    {
        var flat = Flatten(text);
        return flat.Length <= 160 ? flat : flat[..160] + "…";
    }

    private static string Flatten(string text) =>
        string.Join(' ', text.Split((char[])['\r', '\n', '\t', ' '], StringSplitOptions.RemoveEmptyEntries));

    private static byte[] Key(int i)
    {
        var key = new byte[32];
        BitConverter.TryWriteBytes(key, i);
        return key;
    }

    private static JobInsertParams Job(JobState state, byte[]? key = null, string queue = "default") => new()
    {
        Kind = "k",
        ArgsJson = "{}",
        Queue = queue,
        State = state,
        Priority = 1,
        MaxAttempts = 25,
        ScheduledAt = Past,
        UniqueKey = key,
        UniqueStates = key is null ? null : (byte)0b1111_0101,
    };
}

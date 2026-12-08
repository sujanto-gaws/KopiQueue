using System.Data;
using System.Diagnostics;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace KopiQueue.Benchmarks;

/// <summary>
/// Where the batched insert's server CPU goes (NFR-PERF-07, task 7.1 part 4). The driver's own command and its
/// <c>@jobs</c> value are captured from SqlClient's events, then sent again as they are and changed one way at a time:
/// with the job table's check constraints off, then also its secondary indexes, without the statement's
/// <c>ORDER BY</c>, with <c>OPENJSON</c>'s text columns sized as the table's, and parsing the JSON alone. Each runs
/// <see cref="Calls"/> times; the server's CPU comes from the plan cache.
/// </summary>
/// <remarks>
/// It changes the job table, so it runs last, and puts the table back as it was: constraints checked again, indexes
/// rebuilt, its rows deleted.
/// </remarks>
internal sealed partial class SqlServerInsertCost(BenchDatabase db, BenchSettings settings)
{
    private const string Queue = "insert_cost";

    private int Calls => settings.Quick ? 5 : 30;

    public async Task RunAsync()
    {
        Report.Heading("Batched insert: where the server's CPU goes, 1,000 jobs a statement, args of about 60 bytes");
        var (text, jobs) = await CaptureAsync();
        var withClause = WithClause().Match(text).Groups[1].Value;
        var rows = new List<IReadOnlyList<string>>();

        async Task MeasureAsync(string name, string sql)
        {
            await RunAsync(sql, jobs); // warm up: compile
            var before = await db.SnapshotAsync();
            var times = new List<double>(Calls);
            for (var i = 0; i < Calls; i++)
            {
                var start = Stopwatch.GetTimestamp();
                await RunAsync(sql, jobs);
                times.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            }

            var spent = (await db.SnapshotAsync()).Since(before);
            await db.ExecAsync($"DELETE FROM {BenchDatabase.Job} WHERE queue = @queue", ("@queue", Queue)); // the next starts as this did
            var cpu = spent.Sum(s => s.Cost.CpuMicroseconds) / (double)Calls;
            var reads = spent.Sum(s => s.Cost.Reads) / (double)Calls;
            var plan = spent.MaxBy(s => s.Cost.CpuMicroseconds).Cost.Operators;
            rows.Add([name, Report.N(cpu / 1_000, 1), Report.N(reads), Report.N(times.Order().ElementAt(times.Count / 2), 1), plan]);
        }

        await MeasureAsync("The driver's statement", text);
        await MeasureAsync("Without `ORDER BY i.ordinal`", text.Replace("ORDER BY i.ordinal", "", StringComparison.Ordinal));
        await MeasureAsync("With `kind` and `queue` read as `nvarchar(128)`, not `nvarchar(max)`", Bounded().Replace(text, "$1 nvarchar(128)"));
        await MeasureAsync(
            "With every text column bounded: `kind` and `queue` as `nvarchar(128)`, `args`, `metadata` and `tags` as `nvarchar(4000)`, so the sort carries no LOB",
            Unbounded().Replace(Bounded().Replace(text, "$1 nvarchar(128)"), "$1 nvarchar(4000)"));
        await MeasureAsync("Parsing the JSON alone, every column", $"""
            DECLARE @n bigint, @size bigint;
            SELECT @n = COUNT_BIG(*),
                   @size = SUM(CAST(LEN(i.args) + LEN(i.kind) + LEN(i.metadata) + LEN(i.queue) + LEN(i.tags) + LEN(i.state)
                                    + i.max_attempts + i.priority + i.ordinal + ISNULL(DATEPART(year, i.scheduled_at), 0) AS bigint))
            FROM OPENJSON(@jobs) WITH ({withClause}) AS i;
            """);

        var indexes = await NonclusteredIndexesAsync();
        try
        {
            await db.ExecAsync($"ALTER TABLE {BenchDatabase.Job} NOCHECK CONSTRAINT ALL");
            await MeasureAsync("The driver's statement, the table's check constraints off", text);
            foreach (var index in indexes)
            {
                await db.ExecAsync($"ALTER INDEX [{index}] ON {BenchDatabase.Job} DISABLE");
            }

            await MeasureAsync($"The same, and its {indexes.Count} secondary indexes disabled: the clustered index alone", text);
        }
        finally
        {
            await db.ExecAsync($"ALTER INDEX ALL ON {BenchDatabase.Job} REBUILD");
            await db.ExecAsync($"ALTER TABLE {BenchDatabase.Job} WITH CHECK CHECK CONSTRAINT ALL");
            await db.ExecAsync($"DELETE FROM {BenchDatabase.Job} WHERE queue = @queue", ("@queue", Queue));
        }

        Report.Line($"{Calls} statements each, after one to compile. The server's CPU and logical reads per statement are from the plan cache; the time is the client's, at the median.\n");
        Report.Table(["Statement", "Server CPU, ms", "Logical reads", "Time, ms", "Plan of its costliest part"], rows);
        Report.Line($"Secondary indexes: {string.Join(", ", indexes.Select(i => $"`{i}`"))}. With all of them, an available job is entered in the fetch index and the kind index; the others are filtered to other states.");
    }

    /// <summary>The driver's command for one batch of 1,000, and its <c>@jobs</c>, as SqlClient sent them.</summary>
    private async Task<(string Text, string Jobs)> CaptureAsync()
    {
        (string, string)? captured = null;
        using (new SqlCommandCounter
        {
            CommandSent = command =>
            {
                if (command.Parameters.Contains("@jobs") && command.CommandText.Contains("OPENJSON(@jobs)", StringComparison.Ordinal))
                {
                    captured ??= (command.CommandText, (string)command.Parameters["@jobs"].Value);
                }
            },
        })
        {
            await db.Driver.GetExecutor().JobInsertFastAsync(
                [.. Enumerable.Range(0, 1_000).Select(i => new Drivers.JobInsertParams
                {
                    Kind = NoOpArgs.Kind,
                    ArgsJson = SqlServerBenchmarks.Args(i),
                    Queue = Queue,
                    State = JobState.Available,
                    Priority = 1,
                    MaxAttempts = 25,
                })],
                CancellationToken.None);
        }

        return captured ?? throw new InvalidOperationException("The driver's insert wasn't seen: did SqlClient's events change?");
    }

    private async Task RunAsync(string sql, string jobs)
    {
        await using var connection = await db.OpenAsync();
#pragma warning disable CA2100 // The driver's own statement, and variants of it; the jobs go in a parameter.
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 600 };
#pragma warning restore CA2100
        command.Parameters.Add(new SqlParameter("@jobs", SqlDbType.NVarChar, -1) { Value = jobs });
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.NextResultAsync())
        {
        }
    }

    private async Task<IReadOnlyList<string>> NonclusteredIndexesAsync()
    {
        await using var connection = await db.OpenAsync();
        await using var command = new SqlCommand(
            $"SELECT name FROM sys.indexes WHERE object_id = OBJECT_ID(N'{BenchDatabase.Job}') AND type = 2 ORDER BY name", connection);
        var names = new List<string>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    /// <summary>The column list of the statement's <c>OPENJSON ... WITH (...)</c>.</summary>
    [GeneratedRegex(@"OPENJSON\(@jobs\)\s+WITH\s*\((.*?)\)\s+AS\s+i", RegexOptions.Singleline)]
    private static partial Regex WithClause();

    /// <summary><c>kind</c> or <c>queue</c> declared <c>nvarchar(max)</c> in the WITH clause.</summary>
    [GeneratedRegex(@"\b(kind|queue)\s+nvarchar\(max\)")]
    private static partial Regex Bounded();

    /// <summary><c>args</c>, <c>metadata</c> or <c>tags</c> declared <c>nvarchar(max)</c> in the WITH clause.</summary>
    [GeneratedRegex(@"\b(args|metadata|tags)\s+nvarchar\(max\)")]
    private static partial Regex Unbounded();
}

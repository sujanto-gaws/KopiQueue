using System.Data;
using System.Diagnostics;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace KopiQueue.Benchmarks;

/// <summary>
/// Where the batched insert's server CPU goes (NFR-PERF-07, task 7.1 part 4). The driver's own command and its
/// <c>@jobs</c> value are captured from SqlClient's events, then sent again as they are and changed one way at a time:
/// with its text columns read as <c>nvarchar(max)</c>, as before part 4, without its <c>ORDER BY</c>, parsing the JSON
/// alone, and with the job table's check constraints off, then also its secondary indexes. The server's CPU comes from the
/// plan cache.
/// </summary>
/// <remarks>
/// It changes the job table, so it runs last, and puts the table back as it was: constraints checked again, indexes
/// rebuilt, its rows deleted.
/// </remarks>
internal sealed partial class SqlServerInsertCost(BenchDatabase db, BenchSettings settings)
{
    private const string Queue = "insert_cost";

    /// <summary>Blocks per variant: the stateless variants take turns, a block each, so a slow spell of the runner falls on all of them.</summary>
    private int Blocks => settings.Quick ? 2 : 5;

    /// <summary>Statements per block.</summary>
    private int Calls => settings.Quick ? 3 : 8;

    public async Task RunAsync()
    {
        Report.Heading("Batched insert: where the server's CPU goes, 1,000 jobs a statement, args of about 60 bytes");
        var (text, jobs) = await CaptureAsync();
        var unbounded = BoundedColumn().Replace(text, "$1 nvarchar(max)");
        if (unbounded == text)
        {
            throw new InvalidOperationException("The driver's insert reads no text column as a bounded type: did job_insert_fast.sql change?");
        }

        var withClause = WithClause().Match(text).Groups[1].Value;
        var rows = new List<IReadOnlyList<string>>();

        async Task<(double Cpu, double Reads, double Time, string Plan)> BlockAsync(string sql)
        {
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
            return (spent.Sum(s => s.Cost.CpuMicroseconds) / 1_000.0 / Calls, spent.Sum(s => s.Cost.Reads) / (double)Calls,
                times.Order().ElementAt(times.Count / 2), spent.MaxBy(s => s.Cost.CpuMicroseconds).Cost.Operators);
        }

        void Add(string name, List<(double Cpu, double Reads, double Time, string Plan)> blocks)
        {
            var byCpu = blocks.OrderBy(b => b.Cpu).ToList();
            var median = byCpu[byCpu.Count / 2];
            rows.Add([name, Report.N(median.Cpu, 1), $"{Report.N(byCpu[0].Cpu, 1)}–{Report.N(byCpu[^1].Cpu, 1)}", Report.N(median.Reads),
                Report.N(median.Time, 1), median.Plan]);
        }

        async Task MeasureAsync(params (string Name, string Sql)[] variants)
        {
            var blocks = variants.Select(_ => new List<(double, double, double, string)>()).ToList();
            foreach (var variant in variants)
            {
                await RunAsync(variant.Sql, jobs); // warm up: compile
            }

            for (var b = 0; b < Blocks; b++)
            {
                for (var v = 0; v < variants.Length; v++)
                {
                    blocks[v].Add(await BlockAsync(variants[v].Sql));
                }
            }

            for (var v = 0; v < variants.Length; v++)
            {
                Add(variants[v].Name, blocks[v]);
            }
        }

        await MeasureAsync(
            ("The driver's statement: `kind` and `queue` read as `nvarchar(128)`, `args`, `metadata` and `tags` as `nvarchar(4000)`", text),
            ("As before part 4: every text column read as `nvarchar(max)`, so the sort carries large objects", unbounded),
            ("The driver's statement without `ORDER BY i.ordinal`", text.Replace("ORDER BY i.ordinal", "", StringComparison.Ordinal)),
            ("Parsing the JSON alone, every column", $"""
                DECLARE @n bigint, @size bigint;
                SELECT @n = COUNT_BIG(*),
                       @size = SUM(CAST(LEN(i.args) + LEN(i.kind) + LEN(i.metadata) + LEN(i.queue) + LEN(i.tags) + LEN(i.state)
                                        + i.max_attempts + i.priority + i.ordinal + ISNULL(DATEPART(year, i.scheduled_at), 0) AS bigint))
                FROM OPENJSON(@jobs) WITH ({withClause}) AS i;
                """));

        var indexes = await NonclusteredIndexesAsync();
        try
        {
            await db.ExecAsync($"ALTER TABLE {BenchDatabase.Job} NOCHECK CONSTRAINT ALL");
            await MeasureAsync(("The driver's statement, the table's check constraints off", text));
            foreach (var index in indexes)
            {
                await db.ExecAsync($"ALTER INDEX [{index}] ON {BenchDatabase.Job} DISABLE");
            }

            await MeasureAsync(($"The same, and its {indexes.Count} secondary indexes disabled: the clustered index alone", text));
        }
        finally
        {
            await db.ExecAsync($"ALTER INDEX ALL ON {BenchDatabase.Job} REBUILD");
            await db.ExecAsync($"ALTER TABLE {BenchDatabase.Job} WITH CHECK CHECK CONSTRAINT ALL");
            await db.ExecAsync($"DELETE FROM {BenchDatabase.Job} WHERE queue = @queue", ("@queue", Queue));
        }

        Report.Line($"{Blocks} blocks of {Calls} statements each, after one to compile; the first four variants take turns, a block each. The server's CPU and logical reads per statement are from the plan cache, at the median block, with the range over blocks; the time is the client's, at the median of that block.\n");
        Report.Table(["Statement", "Server CPU, ms", "Range", "Logical reads", "Time, ms", "Plan of its costliest part"], rows);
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

    /// <summary>A text column the WITH clause reads as a bounded type: <c>kind</c> and <c>queue</c>, or <c>args</c>, <c>metadata</c> and <c>tags</c>.</summary>
    [GeneratedRegex(@"\b(args|metadata|tags|kind|queue)\s+nvarchar\((?:4000|128)\)")]
    private static partial Regex BoundedColumn();
}

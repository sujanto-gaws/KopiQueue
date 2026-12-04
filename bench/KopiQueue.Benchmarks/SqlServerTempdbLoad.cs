using System.Collections.Concurrent;
using System.Diagnostics;
using KopiQueue.Drivers;
using Microsoft.Data.SqlClient;

namespace KopiQueue.Benchmarks;

/// <summary>
/// Many sessions running the hot statements at once (#219): what each call takes, how many temporary tables the server
/// creates, and how long sessions wait on page latches, in tempdb and in the benchmark's database. A table variable in a
/// parameterised batch is a tempdb object created and dropped on every run, and concurrent creations contend on tempdb's
/// system pages.
/// </summary>
/// <remarks>
/// Each producer loops: fetch 25 jobs, complete them. One loop inserts 1,000 jobs at a time (200 of them scheduled in
/// the past, for the scheduler) while fewer than 20,000 wait, so the producers always find work. Inserting from one
/// session keeps the job table's last-page latch, which every session inserting would contend on, out of the figures.
/// Beside them, one loop each runs the scheduler, the job cleaner (retention 1 µs, so it always has work) and unique
/// inserts of 10 jobs without pauses, and one refreshes the queues every 100 ms. The temporary-table count and the
/// latch-wait totals are the server's, so other work on the server counts too.
/// </remarks>
internal sealed class SqlServerTempdbLoad(BenchDatabase db, BenchSettings settings)
{
    private const int Batch = 25;
    private const int InsertBatch = 1_000;
    private const int Backlog = 20_000;
    private const int UniqueBatch = 10;

    private static readonly string[] Operations = ["fetch", "complete", "insert", "schedule", "clean", "unique insert", "queue refresh"];

    /// <summary>The jobs inserted and not yet fetched, roughly: a scheduled job counts from its insert.</summary>
    private long _waiting;

    private TimeSpan Duration => settings.Quick ? TimeSpan.FromSeconds(4) : TimeSpan.FromSeconds(15);

    public async Task RunAsync()
    {
        Report.Heading("Tempdb under concurrent load (#219)");
        var memoryOptimized = await db.ScalarAsync<int>("SELECT CAST(ISNULL(SERVERPROPERTY('IsTempdbMetadataMemoryOptimized'), 0) AS int)");
        var files = await db.ScalarAsync<int>("SELECT COUNT(*) FROM sys.master_files WHERE database_id = 2 AND type = 0");
        Report.Line($"Memory-optimised tempdb metadata: {(memoryOptimized == 1 ? "on" : "off")}; tempdb data files: {files}. " +
                    $"Each run lasts {Report.N(Duration.TotalSeconds)} s.\n");

        var seed = settings.Scale(20_000);
        await db.SeedAsync(seed, "available", "load");
        Interlocked.Exchange(ref _waiting, seed);
        foreach (var producers in settings.Quick ? new[] { 8, 32 } : [8, 32, 64])
        {
            await RunAsync(producers);
        }
    }

    private async Task RunAsync(int producers)
    {
        var executor = db.Driver.GetExecutor();
        var times = Operations.ToDictionary(o => o, _ => new ConcurrentBag<double>());
        var completed = 0L;

        // Warm up: compile every statement once, outside the measurement.
        await CycleAsync(executor, times, () => { });
        await InsertAsync(executor, times);
        await OtherAsync(executor, times);
        foreach (var bag in times.Values)
        {
            bag.Clear();
        }

        using var stop = new CancellationTokenSource();
        var before = await ServerAsync();
        var samples = new ConcurrentDictionary<string, int>();
        var watch = Stopwatch.StartNew();
        var sampler = SampleAsync(samples, stop.Token);
        var loops = Enumerable.Range(0, producers)
            .Select(_ => LoopAsync(() => CycleAsync(executor, times, () => Interlocked.Add(ref completed, Batch)), stop.Token))
            .Append(LoopAsync(() => InsertAsync(executor, times), stop.Token))
            .Append(LoopAsync(() => Timed(times["schedule"], () => executor.JobScheduleAsync(new JobScheduleParams { Max = 1_000 }, CancellationToken.None)), stop.Token))
            .Append(LoopAsync(() => Timed(times["clean"], () => executor.JobDeleteFinalizedAsync(
                new JobDeleteFinalizedParams { CompletedRetention = TimeSpan.FromTicks(10), Max = 1_000 }, CancellationToken.None)), stop.Token))
            .Append(LoopAsync(() => Timed(times["unique insert"], () => executor.JobInsertManyAsync(
                [.. Enumerable.Range(0, UniqueBatch).Select(_ => Unique())], CancellationToken.None)), stop.Token))
            .Append(LoopAsync(async () =>
            {
                await Timed(times["queue refresh"], () => executor.QueueCreateOrSetUpdatedAtManyAsync(["load", "unique"], CancellationToken.None));
                await Task.Delay(100, CancellationToken.None);
            }, stop.Token))
            .ToList();
        await Task.Delay(Duration);
        await stop.CancelAsync();
        await Task.WhenAll(loops);
        watch.Stop();
        await sampler;
        var after = await ServerAsync();
        var tempdb = samples.Where(s => s.Key.StartsWith("2:", StringComparison.Ordinal)).ToList();
        var other = samples.Where(s => !s.Key.StartsWith("2:", StringComparison.Ordinal)).ToList();

        Report.Line($"### {producers} producers\n");
        Report.Line($"{Report.N(completed / watch.Elapsed.TotalSeconds)} jobs/s fetched and completed. " +
                    $"Temporary tables created: {Report.N(after.TempTables - before.TempTables)}. " +
                    $"Page-latch waits (server-wide): {Report.N(after.LatchWaits - before.LatchWaits)}, {Report.N(after.LatchWaitMs - before.LatchWaitMs)} ms. " +
                    $"Sessions seen waiting on a page latch, sampled every 20 ms: {Report.N(tempdb.Sum(s => s.Value))} on tempdb{Most(tempdb)}, " +
                    $"{Report.N(other.Sum(s => s.Value))} on the benchmark's database{Most(other)}.\n");
        Report.Table(
            ["Operation", "Calls", "Calls/s", "p50 ms", "p95 ms", "p99 ms", "max ms"],
            Operations.Select(o => (IReadOnlyList<string>)Row(o, [.. times[o]], watch.Elapsed)));
    }

    /// <summary>The three pages most waited on, as database:file:page.</summary>
    private static string Most(List<KeyValuePair<string, int>> pages) =>
        pages.Count == 0 ? "" : $" (most: {string.Join(", ", pages.OrderByDescending(p => p.Value).Take(3).Select(p => $"{p.Key} ×{p.Value}"))})";

    private static string[] Row(string operation, double[] times, TimeSpan elapsed)
    {
        if (times.Length == 0)
        {
            return [operation, "0", "0", "", "", "", ""];
        }

        Array.Sort(times);
        string At(double p) => Report.N(times[Math.Min(times.Length - 1, (int)Math.Ceiling(p * times.Length) - 1)], 1);
        return [operation, Report.N(times.Length), Report.N(times.Length / elapsed.TotalSeconds), At(0.50), At(0.95), At(0.99), Report.N(times[^1], 1)];
    }

    /// <summary>One producer cycle: fetch 25, complete them.</summary>
    private async Task CycleAsync(IKopiExecutor executor, Dictionary<string, ConcurrentBag<double>> times, Action onCompleted)
    {
        IReadOnlyList<JobRow> fetched = [];
        await Timed(times["fetch"], async () => fetched = await executor.JobGetAvailableAsync(
            new JobGetAvailableParams { Queue = "load", Max = Batch, ClientId = "bench" }, CancellationToken.None));
        if (fetched.Count == 0)
        {
            await Task.Delay(5);
            return;
        }

        await Timed(times["complete"], () => executor.JobSetStateIfRunningManyAsync(
            [.. fetched.Select(j => new JobSetStateParams { Id = j.Id, State = JobState.Completed, FinalizedAt = DateTimeOffset.UtcNow })],
            CancellationToken.None));
        Interlocked.Add(ref _waiting, -fetched.Count);
        onCompleted();
    }

    /// <summary>Inserts 1,000 jobs if fewer than 20,000 wait, or waits a little.</summary>
    private async Task InsertAsync(IKopiExecutor executor, Dictionary<string, ConcurrentBag<double>> times)
    {
        if (Volatile.Read(ref _waiting) >= Backlog)
        {
            await Task.Delay(10);
            return;
        }

        await Timed(times["insert"], () => executor.JobInsertFastAsync([.. Enumerable.Range(0, InsertBatch).Select(Job)], CancellationToken.None));
        Interlocked.Add(ref _waiting, InsertBatch);
    }

    private static async Task OtherAsync(IKopiExecutor executor, Dictionary<string, ConcurrentBag<double>> times)
    {
        await Timed(times["schedule"], () => executor.JobScheduleAsync(new JobScheduleParams { Max = 1_000 }, CancellationToken.None));
        await Timed(times["clean"], () => executor.JobDeleteFinalizedAsync(
            new JobDeleteFinalizedParams { CompletedRetention = TimeSpan.FromTicks(10), Max = 1_000 }, CancellationToken.None));
        await Timed(times["unique insert"], () => executor.JobInsertManyAsync([.. Enumerable.Range(0, UniqueBatch).Select(_ => Unique())], CancellationToken.None));
        await Timed(times["queue refresh"], () => executor.QueueCreateOrSetUpdatedAtManyAsync(["load", "unique"], CancellationToken.None));
    }

    private static async Task LoopAsync(Func<Task> action, CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            await action();
        }
    }

    private static async Task Timed<T>(ConcurrentBag<double> times, Func<Task<T>> action)
    {
        var start = Stopwatch.GetTimestamp();
        await action();
        times.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
    }

    private static Task Timed(ConcurrentBag<double> times, Func<Task> action) => Timed(times, async () =>
    {
        await action();
        return true;
    });

    /// <summary>Every 20 ms, the pages that sessions wait on a page latch for (database:file:page), counted per page.</summary>
    private async Task SampleAsync(ConcurrentDictionary<string, int> samples, CancellationToken stop)
    {
        await using var connection = await db.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT LEFT(resource_description, CHARINDEX(N' ', resource_description + N' ') - 1) -- 2025 adds the latch's details
            FROM sys.dm_os_waiting_tasks
            WHERE wait_type LIKE N'PAGELATCH%'
            """,
            connection);
        while (!stop.IsCancellationRequested)
        {
            await using (var reader = await command.ExecuteReaderAsync(CancellationToken.None))
            {
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    samples.AddOrUpdate(reader.GetString(0), 1, (_, n) => n + 1);
                }
            }

            try
            {
                await Task.Delay(20, stop);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    /// <summary>The server's count of temporary tables created and its page-latch waits so far.</summary>
    private async Task<(long TempTables, long LatchWaits, long LatchWaitMs)> ServerAsync()
    {
        await using var connection = await db.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT
                (SELECT cntr_value FROM sys.dm_os_performance_counters
                 WHERE counter_name = N'Temp Tables Creation Rate' AND object_name LIKE N'%General Statistics%'),
                (SELECT ISNULL(SUM(waiting_tasks_count), 0) FROM sys.dm_os_wait_stats WHERE wait_type LIKE N'PAGELATCH%'),
                (SELECT ISNULL(SUM(wait_time_ms), 0) FROM sys.dm_os_wait_stats WHERE wait_type LIKE N'PAGELATCH%')
            """,
            connection);
        await using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
    }

    /// <summary>A no-op job for the load queue: one in five is scheduled a second ago, for the scheduler to promote.</summary>
    private static JobInsertParams Job(int i) => new()
    {
        Kind = NoOpArgs.Kind,
        ArgsJson = SqlServerBenchmarks.Args(i),
        Queue = "load",
        State = i % 5 == 0 ? JobState.Scheduled : JobState.Available,
        ScheduledAt = i % 5 == 0 ? DateTimeOffset.UtcNow.AddSeconds(-1) : null,
        Priority = 1,
        MaxAttempts = 25,
    };

    private static JobInsertParams Unique() => new()
    {
        Kind = NoOpArgs.Kind,
        ArgsJson = "{}",
        Queue = "unique",
        State = JobState.Available,
        Priority = 1,
        MaxAttempts = 25,
        UniqueKey = [.. Guid.NewGuid().ToByteArray(), .. Guid.NewGuid().ToByteArray()],
        UniqueStates = 0b1111_0101,
    };
}

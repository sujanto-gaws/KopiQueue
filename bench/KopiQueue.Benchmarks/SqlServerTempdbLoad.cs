using System.Collections.Concurrent;
using System.Diagnostics;
using KopiQueue.Drivers;
using Microsoft.Data.SqlClient;

namespace KopiQueue.Benchmarks;

/// <summary>
/// Many sessions running the hot statements at once (#219, #223): what each call takes, how many temporary tables the
/// server creates, how long sessions wait on page latches, in tempdb and in the benchmark's database, and on which
/// index's pages, the server's longest waits, its CPU, and the statements that read the most. A table variable in a
/// parameterised batch is a tempdb object created and dropped on every run, and concurrent creations contend on tempdb's
/// system pages (#219). An index that every job adds to at one end contends on that end's pages (#223).
/// </summary>
/// <remarks>
/// Each producer loops: fetch 25 jobs, complete them, or wait 50 ms if the fetch found none. Each run starts with
/// 100,000 jobs waiting, so the producers find work however fast they go, and one loop inserts 1,000 jobs at a time
/// (200 of them scheduled in the past, for the scheduler) while fewer than 200,000 wait. Inserting from one session
/// keeps the job table's last-page latch, which every session inserting would contend on, out of the figures.
/// Beside them, one loop each runs the scheduler, the job cleaner (retention 1 µs, so it always has work) and unique
/// inserts of 10 jobs without pauses, and one refreshes the queues every 100 ms. The temporary-table count, the waits
/// and the CPU are the server's, so other work on the server counts too. Naming a sampled page's index makes the
/// sampler slower under load, so it samples less often than every 20 ms: compare samples between indexes, and totals
/// between runs by the server's wait times.
/// </remarks>
internal sealed class SqlServerTempdbLoad(BenchDatabase db, BenchSettings settings)
{
    private const int Batch = 25;
    private const int InsertBatch = 1_000;
    private const int Backlog = 100_000;
    private const int UniqueBatch = 10;

    private static readonly string[] Operations = ["fetch", "complete", "insert", "schedule", "clean", "unique insert", "queue refresh"];

    /// <summary>The jobs inserted and not yet fetched, roughly: a scheduled job counts from its insert.</summary>
    private long _waiting;

    private TimeSpan Duration => settings.Quick ? TimeSpan.FromSeconds(4) : TimeSpan.FromSeconds(15);

    public async Task RunAsync()
    {
        Report.Heading("Concurrent load: tempdb and page latches (#219, #223)");
        var memoryOptimized = await db.ScalarAsync<int>("SELECT CAST(ISNULL(SERVERPROPERTY('IsTempdbMetadataMemoryOptimized'), 0) AS int)");
        var files = await db.ScalarAsync<int>("SELECT COUNT(*) FROM sys.master_files WHERE database_id = 2 AND type = 0");
        Report.Line($"Memory-optimised tempdb metadata: {(memoryOptimized == 1 ? "on" : "off")}; tempdb data files: {files}. " +
                    $"Each run lasts {Report.N(Duration.TotalSeconds)} s.\n");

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
        var cleaned = 0L;

        // Start with the backlog waiting, whatever the run before left.
        var waiting = await db.ScalarAsync<int>(
            $"SELECT COUNT(*) FROM {BenchDatabase.Job} WHERE queue = N'load' AND state IN ('available', 'scheduled')");
        if (waiting < Backlog)
        {
            await db.SeedAsync(Backlog - waiting, "available", "load");
        }

        Interlocked.Exchange(ref _waiting, Math.Max(waiting, Backlog));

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
        var finishedBefore = await FinishedAsync();
        var waitsBefore = await WaitsAsync();
        var statementsBefore = await db.SnapshotAsync();
        var serverCpuBefore = await ServerCpuAsync();
        var clientCpuBefore = Process.GetCurrentProcess().TotalProcessorTime;
        var samples = new ConcurrentDictionary<Sample, int>();
        var watch = Stopwatch.StartNew();
        var sampler = SampleAsync(samples, stop.Token);
        var loops = Enumerable.Range(0, producers)
            .Select(_ => LoopAsync(() => CycleAsync(executor, times, () => Interlocked.Add(ref completed, Batch)), stop.Token))
            .Append(LoopAsync(() => InsertAsync(executor, times), stop.Token))
            .Append(LoopAsync(() => Timed(times["schedule"], () => executor.JobScheduleAsync(new JobScheduleParams { Max = 1_000 }, CancellationToken.None)), stop.Token))
            .Append(LoopAsync(() => Timed(times["clean"], async () => Interlocked.Add(ref cleaned, (await executor.JobDeleteFinalizedAsync(
                new JobDeleteFinalizedParams { CompletedRetention = TimeSpan.FromTicks(10), Max = 1_000 }, CancellationToken.None)).Count)), stop.Token))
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
        var finishedAfter = await FinishedAsync();
        var waitsAfter = await WaitsAsync();
        var statements = (await db.SnapshotAsync()).Since(statementsBefore);
        var serverCpu = await ServerCpuAsync() - serverCpuBefore;
        var clientCpu = Process.GetCurrentProcess().TotalProcessorTime - clientCpuBefore;
        var waits = waitsAfter
            .Select(w => (Type: w.Key, Count: w.Value.Count - waitsBefore.GetValueOrDefault(w.Key).Count, Ms: w.Value.Ms - waitsBefore.GetValueOrDefault(w.Key).Ms))
            .Where(w => w.Ms > 0)
            .OrderByDescending(w => w.Ms)
            .Take(8)
            .ToList();
        var pages = samples.GroupBy(s => s.Key.Page).Select(g => new KeyValuePair<string, int>(g.Key, g.Sum(s => s.Value))).ToList();
        var tempdb = pages.Where(s => s.Key.StartsWith("2:", StringComparison.Ordinal)).ToList();
        var other = pages.Where(s => !s.Key.StartsWith("2:", StringComparison.Ordinal)).ToList();
        var indexes = Indexes([.. samples.Where(s => !s.Key.Page.StartsWith("2:", StringComparison.Ordinal))]);

        Report.Line($"### {producers} producers\n");
        Report.Line($"{Report.N(completed / watch.Elapsed.TotalSeconds)} jobs/s fetched and completed. " +
                    $"The cleaner deleted {Report.N(cleaned / watch.Elapsed.TotalSeconds)} jobs/s; finished jobs in the table: " +
                    $"{Report.N(finishedBefore)} at the start, {Report.N(finishedAfter)} at the end. " +
                    $"Temporary tables created: {Report.N(after.TempTables - before.TempTables)}. " +
                    $"Page-latch waits (server-wide): {Report.N(after.LatchWaits - before.LatchWaits)}, {Report.N(after.LatchWaitMs - before.LatchWaitMs)} ms. " +
                    $"Sessions seen waiting on a page latch, sampled every 20 ms: {Report.N(tempdb.Sum(s => s.Value))} on tempdb{Most(tempdb)}, " +
                    $"{Report.N(other.Sum(s => s.Value))} on the benchmark's database{Most(other)}. " +
                    $"CPU, in logical processors busy on average: SQL Server {Report.N(serverCpu / watch.Elapsed, 1)}, " +
                    $"the benchmark {Report.N(clientCpu / watch.Elapsed, 1)}, of {Environment.ProcessorCount} on the client's machine.\n");
        Report.Table(
            ["Operation", "Calls", "Calls/s", "p50 ms", "p95 ms", "p99 ms", "max ms"],
            Operations.Select(o => (IReadOnlyList<string>)Row(o, [.. times[o]], watch.Elapsed)));
        Report.Line("\nThe server's waits over the run, the eight longest in total (server-wide, idle waits left out):\n");
        Report.Table(
            ["Wait type", "Waits", "Total ms", "ms per s of run"],
            waits.Select(w => (IReadOnlyList<string>)[w.Type, Report.N(w.Count), Report.N(w.Ms), Report.N(w.Ms / watch.Elapsed.TotalSeconds)]));
        Report.Line("\nThe statements that read the most, from the plan cache:\n");
        SqlServerBenchmarks.Statements(statements, top: 6);
        if (indexes.Count > 0)
        {
            Report.Line("\nSessions seen waiting on a page latch in the benchmark's database, by the page's index and level " +
                        "(0 is the leaf) when sampled. Exclusive and shared are the latch the session waited for:\n");
            Report.Table(
                ["Index", "Level", "Samples", "Exclusive", "Shared", "Pages", "Most on one page"],
                indexes.Select(i => (IReadOnlyList<string>)[
                    i.Index, i.Level, Report.N(i.Samples), Report.N(i.Exclusive), Report.N(i.Samples - i.Exclusive), Report.N(i.Pages), Report.N(i.Most)]));
        }
    }

    /// <summary>One session seen waiting: the latch's wait type, its page (database:file:page) and the page's index and level then.</summary>
    private readonly record struct Sample(string Type, string Page, string Index, string Level);

    private sealed record IndexLatches(string Index, string Level, int Samples, int Exclusive, int Pages, int Most);

    /// <summary>The sampled pages of the benchmark's database, grouped by the index and level each belonged to when sampled.</summary>
    private static List<IndexLatches> Indexes(List<KeyValuePair<Sample, int>> samples) =>
        [.. samples
            .GroupBy(s => (s.Key.Index, s.Key.Level))
            .Select(g => new IndexLatches(
                g.Key.Index,
                g.Key.Level,
                g.Sum(s => s.Value),
                g.Where(s => s.Key.Type == "PAGELATCH_EX").Sum(s => s.Value),
                g.Select(s => s.Key.Page).Distinct().Count(),
                g.GroupBy(s => s.Key.Page).Max(p => p.Sum(s => s.Value))))
            .OrderByDescending(i => i.Samples)];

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
            await Task.Delay(50); // as a client polls when its fetch comes back empty, if less often
            return;
        }

        await Timed(times["complete"], () => executor.JobSetStateIfRunningManyAsync(
            [.. fetched.Select(j => new JobSetStateParams { Id = j.Id, State = JobState.Completed, FinalizedAt = DateTimeOffset.UtcNow })],
            CancellationToken.None));
        Interlocked.Add(ref _waiting, -fetched.Count);
        onCompleted();
    }

    /// <summary>Inserts 1,000 jobs if fewer than twice the backlog wait, or waits a little.</summary>
    private async Task InsertAsync(IKopiExecutor executor, Dictionary<string, ConcurrentBag<double>> times)
    {
        if (Volatile.Read(ref _waiting) >= 2 * Backlog)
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

    /// <summary>
    /// Every 20 ms, the sessions waiting on a page latch: the wait type, the page (database:file:page), and for a page of
    /// the benchmark's database, the index and level it belongs to then (<c>sys.dm_db_page_info</c>, SQL Server 2019
    /// and later). Read in the same query, since a page can be freed and reused within the run.
    /// </summary>
    private async Task SampleAsync(ConcurrentDictionary<Sample, int> samples, CancellationToken stop)
    {
        await using var connection = await db.OpenAsync();
        await using var command = new SqlCommand(
            """
            WITH waiting AS (
                SELECT w.wait_type, LEFT(ISNULL(w.resource_description, N''), CHARINDEX(N' ', ISNULL(w.resource_description, N'') + N' ') - 1) AS page -- 2025 adds the latch's details
                FROM sys.dm_os_waiting_tasks AS w
                WHERE w.wait_type LIKE N'PAGELATCH%'
            )
            SELECT w.wait_type, w.page,
                   ISNULL(OBJECT_NAME(i.object_id) + N'.' + i.name, CASE WHEN p.d = DB_ID() THEN N'(free or other)' ELSE N'' END),
                   ISNULL(CAST(info.page_level AS nvarchar(10)), N'')
            FROM waiting AS w
            CROSS APPLY (
                SELECT TRY_CAST(PARSENAME(REPLACE(w.page, N':', N'.'), 3) AS int) AS d,
                       TRY_CAST(PARSENAME(REPLACE(w.page, N':', N'.'), 2) AS int) AS f,
                       TRY_CAST(PARSENAME(REPLACE(w.page, N':', N'.'), 1) AS int) AS p
            ) AS p
            OUTER APPLY (
                SELECT pi.object_id, pi.index_id, pi.page_level
                FROM sys.dm_db_page_info(p.d, p.f, p.p, 'LIMITED') AS pi
                WHERE p.d = DB_ID()
            ) AS info
            LEFT JOIN sys.indexes AS i ON i.object_id = info.object_id AND i.index_id = info.index_id
            """,
            connection);
        while (!stop.IsCancellationRequested)
        {
            await using (var reader = await command.ExecuteReaderAsync(CancellationToken.None))
            {
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    samples.AddOrUpdate(new Sample(reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3)), 1, (_, n) => n + 1);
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

    /// <summary>The server's waits so far, by type, without the waits of idle background tasks.</summary>
    private async Task<Dictionary<string, (long Count, long Ms)>> WaitsAsync()
    {
        await using var connection = await db.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT wait_type, waiting_tasks_count, wait_time_ms
            FROM sys.dm_os_wait_stats
            WHERE wait_time_ms > 0
              AND wait_type NOT LIKE N'SLEEP[_]%' AND wait_type NOT LIKE N'%[_]QUEUE' AND wait_type NOT LIKE N'XE[_]%'
              AND wait_type NOT LIKE N'BROKER[_]%' AND wait_type NOT LIKE N'HADR[_]%' AND wait_type NOT LIKE N'SQLTRACE[_]%'
              AND wait_type NOT LIKE N'FT[_]%' AND wait_type NOT LIKE N'QDS[_]%' AND wait_type NOT LIKE N'PWAIT[_]%'
              AND wait_type NOT IN (N'LAZYWRITER_SLEEP', N'DIRTY_PAGE_POLL', N'SP_SERVER_DIAGNOSTICS_SLEEP', N'WAITFOR',
                                    N'REQUEST_FOR_DEADLOCK_SEARCH', N'SOS_WORK_DISPATCHER', N'CHECKPOINT_QUEUE',
                                    N'DISPATCHER_QUEUE_SEMAPHORE', N'SERVER_IDLE_CHECK', N'PARALLEL_REDO_WORKER_WAIT_WORK',
                                    N'WAIT_XTP_OFFLINE_CKPT_NEW_LOG', N'MEMORY_ALLOCATION_EXT', N'PREEMPTIVE_XE_GETTARGETSTATE',
                                    N'CXCONSUMER', N'WAIT_ON_SYNC_STATISTICS_REFRESH')
            """,
            connection);
        var waits = new Dictionary<string, (long, long)>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            waits[reader.GetString(0)] = (reader.GetInt64(1), reader.GetInt64(2));
        }

        return waits;
    }

    /// <summary>The finished jobs in the table, which the cleaner deletes.</summary>
    private Task<int> FinishedAsync() => db.ScalarAsync<int>($"SELECT COUNT(*) FROM {BenchDatabase.Job} WHERE finalized_at IS NOT NULL");

    /// <summary>The CPU time SQL Server's schedulers have used so far.</summary>
    private async Task<TimeSpan> ServerCpuAsync() => TimeSpan.FromMilliseconds(await db.ScalarAsync<long>(
        "SELECT SUM(total_cpu_usage_ms) FROM sys.dm_os_schedulers WHERE status = N'VISIBLE ONLINE'"));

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

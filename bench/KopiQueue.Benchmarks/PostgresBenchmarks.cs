using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.RegularExpressions;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.Npgsql;
using Npgsql;

namespace KopiQueue.Benchmarks;

/// <summary>Args of about 60 bytes, as <see cref="SqlServerBenchmarks.Args"/>, for the insert steps.</summary>
[JobKind(Kind)]
internal sealed record WelcomeArgs(int N, string To, string Template) : IJobArgs
{
    public const string Kind = "bench_welcome";

    public static WelcomeArgs For(int i) => new(i, $"user{i}@example.com", "welcome");
}

/// <summary>
/// PostgreSQL measurements against NFR-PERF-01..04 and -06 (plan task 7.1), through <see cref="KopiClient"/> as an
/// application uses it. Everything happens in a throwaway schema of the given database, dropped at the end.
/// </summary>
internal sealed partial class PostgresBenchmarks : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly BenchSettings _settings;
    private readonly NpgsqlDataSource _dataSource;
    private readonly string _schema;
    private const string ClientWay = "`InsertAsync(args, transaction)`";
    private const string RawWay = "Hand-written `INSERT … RETURNING *`";
    private const string RawNotifyWay = "Hand-written `INSERT … RETURNING *` and `pg_notify`, one batch";

    private readonly CommandCounter _commands = new();

    private PostgresBenchmarks(string connectionString, BenchSettings settings, NpgsqlDataSource dataSource, string schema)
    {
        _connectionString = connectionString;
        _settings = settings;
        _dataSource = dataSource;
        _schema = schema;
        Driver = Create(dataSource);
    }

    private NpgsqlDriver Driver { get; }

    private string Job => $"{_schema}.river_job";

    public static async Task<PostgresBenchmarks> CreateAsync(string connectionString, BenchSettings settings)
    {
        var schema = $"kopi_bench_{DateTime.UtcNow:yyyyMMddHHmmss}";
        var dataSource = NpgsqlDataSource.Create(connectionString);
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var cmd = dataSource.CreateCommand($"CREATE SCHEMA {schema}");
                await cmd.ExecuteNonQueryAsync();
                break;
            }
            catch (NpgsqlException) when (attempt < 30)
            {
                await Task.Delay(TimeSpan.FromSeconds(2)); // a server that is still starting, as in CI
            }
        }

        var bench = new PostgresBenchmarks(connectionString, settings, dataSource, schema);
        await bench.Driver.CreateMigrator().MigrateAsync(MigrationDirection.Up);
        return bench;
    }

    public async ValueTask DisposeAsync()
    {
        _commands.Dispose();
        if (_settings.Keep)
        {
            Report.Line($"\nKept schema {_schema}.");
        }
        else
        {
            await using var cmd = _dataSource.CreateCommand($"DROP SCHEMA {_schema} CASCADE");
            await cmd.ExecuteNonQueryAsync();
        }

        await _dataSource.DisposeAsync();
    }

    public async Task RunAsync()
    {
        Report.Line("# KopiQueue PostgreSQL benchmarks");
        Report.Line("");
        Report.Line($"- Server: {await ScalarAsync<string>("SELECT version()")}");
        Report.Line($"- synchronous_commit: {await ScalarAsync<string>("SHOW synchronous_commit")}; max_connections: {await ScalarAsync<string>("SHOW max_connections")}; shared_buffers: {await ScalarAsync<string>("SHOW shared_buffers")}");
        Report.Line($"- {Report.Machine()}; {(_settings.Quick ? "quick run (a tenth of the rows)" : "full run")}");

        var history = _settings.Scale(200_000);
        await ExecuteAsync($"""
            INSERT INTO {Job} (state, max_attempts, kind, queue, args, attempt, attempted_at, finalized_at)
            SELECT 'completed', 25, '{NoOpArgs.Kind}', 'history', jsonb_build_object('n', i), 1, now() - interval '2 hours', now() - interval '1 hour'
            FROM generate_series(1, {history}) AS i;
            ANALYZE {Job};
            """);
        Report.Line($"- Table: {Report.N(history)} completed jobs (history) before the steps");

        if (_settings.Runs("insert"))
        {
            await InsertInTransactionAsync();
            await CopyAsync(1_000);
            await CopyAsync(10_000);
            await CopyByLayerAsync();
        }

        if (_settings.Runs("e2e"))
        {
            // With the defaults, one queue fetches at most FetchBatchMax (1,000) jobs per FetchCooldown (100 ms): 10,000 a
            // second. The other runs lift that limit, through the two settings.
            await EndToEndAsync(clients: 1, maxWorkers: 1_000);
            await EndToEndAsync(clients: 1, maxWorkers: 2_000, fetchBatchMax: 2_000);
            await EndToEndAsync(clients: 1, maxWorkers: 2_000, fetchCooldown: TimeSpan.FromMilliseconds(50));
            await EndToEndAsync(clients: 3, maxWorkers: 1_000);
        }

        if (_settings.Runs("latency"))
        {
            await PickupLatencyAsync(NotificationMode.ListenNotify, TimeSpan.FromSeconds(1), _settings.Quick ? 20 : 200);
            await PickupLatencyAsync(NotificationMode.PollOnly, TimeSpan.FromMilliseconds(100), _settings.Quick ? 10 : 100);
            await PickupLatencyAsync(NotificationMode.PollOnly, TimeSpan.FromSeconds(1), _settings.Quick ? 5 : 60);
        }

        if (_settings.Runs("idle"))
        {
            await IdleAsync(1);
            await IdleAsync(5);
        }
    }

    /// <summary>NFR-PERF-02: <c>InsertManyFastAsync</c> (binary <c>COPY</c>), args of about 60 bytes.</summary>
    private async Task CopyAsync(int perCall)
    {
        Report.Heading($"Bulk insert: InsertManyFastAsync, {Report.N(perCall)} jobs a call");
        var client = new KopiClient(Driver);
        var requests = Enumerable.Range(0, perCall).Select(i => new InsertRequest(WelcomeArgs.For(i), new InsertOptions { Queue = "bulk" })).ToArray();
        await client.InsertManyFastAsync(requests); // warm up
        var calls = Math.Max(5, _settings.Scale(500_000 / perCall));
        var times = new List<double>(calls);
        var watch = Stopwatch.StartNew();
        for (var i = 0; i < calls; i++)
        {
            var start = Stopwatch.GetTimestamp();
            await client.InsertManyFastAsync(requests);
            times.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
        }

        watch.Stop();
        Report.Line($"{Report.N(calls * perCall / watch.Elapsed.TotalSeconds)} jobs/s ({Report.N(calls * perCall)} jobs); target ≥ 50,000 jobs/s (NFR-PERF-02); call: {Report.Distribution(times)}");
        await ExecuteAsync($"DELETE FROM {Job} WHERE queue = 'bulk'");
        await ExecuteAsync($"VACUUM ANALYZE {Job}");
    }

    /// <summary>
    /// NFR-PERF-03: clients, each with its own connection pool as a process would have, work pre-inserted no-op jobs:
    /// jobs per second until the last is finished in the table.
    /// </summary>
    private async Task EndToEndAsync(int clients, int maxWorkers, int fetchBatchMax = 1_000, TimeSpan? fetchCooldown = null)
    {
        var cooldown = fetchCooldown ?? TimeSpan.FromMilliseconds(100);
        var queue = $"e2e_{clients}_{maxWorkers}_{fetchBatchMax}_{(int)cooldown.TotalMilliseconds}";
        var count = _settings.Scale(100_000 * clients);
        var settings = fetchBatchMax == 1_000 && fetchCooldown is null
            ? "default fetch settings"
            : $"FetchBatchMax {Report.N(fetchBatchMax)}, FetchCooldown {Report.N(cooldown.TotalMilliseconds)} ms";
        Report.Heading($"End to end: {clients} client{(clients == 1 ? "" : "s")}, {Report.N(maxWorkers)} workers each, {settings}, {Report.N(count)} no-op jobs");
        var inserter = new KopiClient(Driver);
        foreach (var chunk in Enumerable.Range(0, count).Chunk(10_000))
        {
            await inserter.InsertManyFastAsync([.. chunk.Select(i => new InsertRequest(new NoOpArgs(i), new InsertOptions { Queue = queue }))]);
        }

        await ExecuteAsync($"VACUUM ANALYZE {Job}");
        var workers = new List<NoOpWorker>();
        var dataSources = new List<NpgsqlDataSource>();
        var running = new List<KopiClient>();
        var allocated = GC.GetTotalAllocatedBytes(precise: true);
        var watch = Stopwatch.StartNew();
        try
        {
            for (var c = 0; c < clients; c++)
            {
                var dataSource = NpgsqlDataSource.Create(_connectionString);
                dataSources.Add(dataSource);
                var worker = new NoOpWorker();
                workers.Add(worker);
                var client = new KopiClient(Create(dataSource), new KopiClientOptions
                {
                    Queues = new Dictionary<string, QueueOptions> { [queue] = new() { MaxWorkers = maxWorkers } },
                    Workers = new WorkerRegistry().Add(worker),
                    ClientId = $"bench_{c}",
                    FetchBatchMax = fetchBatchMax,
                    FetchCooldown = cooldown,
                });
                running.Add(client);
                await client.StartAsync();
            }

            while (await ScalarAsync<long>($"SELECT count(*) FROM {Job} WHERE queue = '{queue}' AND state IN ('available', 'running')") > 0)
            {
                await Task.Delay(50);
            }

            watch.Stop();
            allocated = GC.GetTotalAllocatedBytes(precise: true) - allocated;
        }
        finally
        {
            foreach (var client in running)
            {
                await client.StopAsync();
            }

            foreach (var dataSource in dataSources)
            {
                await dataSource.DisposeAsync();
            }
        }

        var ceiling = maxWorkers == 0 ? 0 : Math.Min(maxWorkers, fetchBatchMax) * clients / cooldown.TotalSeconds;
        var target = (clients == 1 ? "target ≥ 10,000 jobs/s (NFR-PERF-03)" : $"roughly {clients} times one client's (NFR-PERF-03)") +
                     $"; these settings' ceiling {Report.N(ceiling)} jobs/s";
        Report.Line($"{Report.N(count / watch.Elapsed.TotalSeconds)} jobs/s ({Report.N(count)} in {Report.N(watch.Elapsed.TotalSeconds, 2)} s); {target}; " +
                    $"worked per client: {string.Join(", ", workers.Select(w => Report.N(w.Worked)))}");
        Report.Line($"\nAllocated in the process: {Report.N((double)allocated / count)} bytes a job. That includes Npgsql's share, starting the clients and their pools, and this step's own count query (NFR-PERF-05)");
        await ExecuteAsync($"DELETE FROM {Job} WHERE queue = '{queue}'");
        await ExecuteAsync($"VACUUM ANALYZE {Job}");
    }

    /// <summary>
    /// NFR-PERF-04: an idle queue; jobs inserted one at a time by another client, which commits each. Insert committed →
    /// work started. Arrivals are spaced past the fetch cooldown (100 ms), so each finds the producer waiting.
    /// </summary>
    private async Task PickupLatencyAsync(NotificationMode mode, TimeSpan pollInterval, int samples)
    {
        var queue = $"lat_{mode}_{(int)pollInterval.TotalMilliseconds}".ToLowerInvariant();
        var how = mode == NotificationMode.ListenNotify ? $"LISTEN/NOTIFY (polling every {Report.N(pollInterval.TotalMilliseconds)} ms as a fallback)" : $"poll only, every {Report.N(pollInterval.TotalMilliseconds)} ms";
        Report.Heading($"Pickup latency: {how}");

        var worker = new NoOpWorker { RecordStarts = true };
        var committed = new ConcurrentDictionary<long, long>();
        var inserter = new KopiClient(Driver);
        await using var dataSource = NpgsqlDataSource.Create(_connectionString);
        var client = new KopiClient(Create(dataSource), new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [queue] = new() { MaxWorkers = 10 } },
            Workers = new WorkerRegistry().Add(worker),
            ClientId = "bench_latency",
            FetchPollInterval = pollInterval,
            NotificationMode = mode,
        });
        await client.StartAsync();
        try
        {
            await Task.Delay(pollInterval * 2 + TimeSpan.FromSeconds(1));
            var (low, high) = mode == NotificationMode.ListenNotify
                ? (150, 400)
                : ((int)(pollInterval.TotalMilliseconds / 2), (int)(pollInterval.TotalMilliseconds * 2));
            for (var i = 0; i < samples; i++)
            {
                await Task.Delay(Random.Shared.Next(low, high));
                var row = (await inserter.InsertAsync(new NoOpArgs(i), new InsertOptions { Queue = queue })).Job;
                committed[row.Id] = Stopwatch.GetTimestamp(); // autocommit: committed when the call returns
            }

            await Task.Delay(pollInterval * 3);
        }
        finally
        {
            await client.StopAsync();
        }

        var latencies = committed
            .Where(c => worker.Started.ContainsKey(c.Key))
            .Select(c => Math.Max(0, Stopwatch.GetElapsedTime(c.Value, worker.Started[c.Key]).TotalMilliseconds))
            .ToArray();
        var target = mode == NotificationMode.ListenNotify
            ? "target p50 < 20 ms, p99 < 100 ms (NFR-PERF-04)"
            : $"bounded by the poll interval (NFR-PERF-04); SQL Server's target, p50 ≤ {Report.N(pollInterval.TotalMilliseconds / 2 + 30)} ms (NFR-PERF-07), for comparison";
        Report.Line($"{Report.Distribution(latencies)}; mean {Report.N(latencies.DefaultIfEmpty().Average(), 1)} ms; {target}");
        if (latencies.Length < samples)
        {
            Report.Line($"\n{samples - latencies.Length} of {samples} jobs weren't started before the client stopped.");
        }
    }

    /// <summary>
    /// NFR-PERF-06: the statements a started client sends with nothing to do. The client is the only one, so it is the
    /// leader and runs maintenance too. Counted from Npgsql's command activities, after a warm-up.
    /// </summary>
    private async Task IdleAsync(int queues)
    {
        var seconds = _settings.Quick ? 10 : 60;
        Report.Heading($"Idle client: {queues} queue{(queues == 1 ? "" : "s")}, {seconds} s");
        await using var dataSource = NpgsqlDataSource.Create(_connectionString);
        var client = new KopiClient(Create(dataSource), new KopiClientOptions
        {
            Queues = Enumerable.Range(0, queues).ToDictionary(q => $"idle_{q}", _ => new QueueOptions { MaxWorkers = 10 }),
            Workers = new WorkerRegistry().Add(new NoOpWorker()),
            ClientId = "bench_idle",
        });
        await client.StartAsync();
        IReadOnlyList<(string Statement, int Count)> counted;
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(10)); // election, first maintenance passes, queue refresh
            _commands.Start();
            await Task.Delay(TimeSpan.FromSeconds(seconds));
            counted = _commands.Stop();
        }
        finally
        {
            await client.StopAsync();
        }

        var total = counted.Sum(c => c.Count);
        Report.Line($"{Report.N(total)} statements, {Report.N((double)total / seconds, 2)} a second; target about 1 a second per queue, plus maintenance (NFR-PERF-06)\n");
        Report.Table(
            ["Statement", "Count", "A second"],
            counted.OrderByDescending(c => c.Count).Select(c => (IReadOnlyList<string>)[$"`{c.Statement.Replace("|", "\\|", StringComparison.Ordinal)}`", Report.N(c.Count), Report.N((double)c.Count / seconds, 2)]));
    }

    /// <summary>
    /// NFR-PERF-01: <c>InsertAsync</c> in an open transaction, against hand-written inserts of the same row, so the
    /// difference is what KopiQueue adds; and the layers between: the driver's statement without the client, and the
    /// client on a pool that prepares statements. The ways alternate, each on its own connection, and each
    /// transaction rolls back.
    /// </summary>
    private async Task InsertInTransactionAsync()
    {
        Report.Heading("Single insert in an open transaction");
        var client = new KopiClient(Driver);
        await using var prepared = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(_connectionString) { MaxAutoPrepare = 20, AutoPrepareMinUsages = 2 }.ConnectionString);
        var preparedClient = new KopiClient(Create(prepared));
        await using var preparedConnection = await prepared.OpenConnectionAsync();
        NpgsqlTransaction? preparedTx = null;
        await using var connection = await _dataSource.OpenConnectionAsync();
        const string Raw = "INSERT INTO {0} (args, kind, max_attempts, priority, queue, state, scheduled_at, tags, metadata) VALUES ($1, $2, 25, 1, 'default', 'available', now(), '{{}}', '{{}}') RETURNING *";
        var ways = new (string Name, Func<NpgsqlTransaction, int, Task> Insert)[]
        {
            (ClientWay, (tx, i) => client.InsertAsync(WelcomeArgs.For(i), tx)),
            ("`InsertAsync`, on a pool with `Max Auto Prepare=20`", (_, i) => preparedClient.InsertAsync(WelcomeArgs.For(i), preparedTx!)),
            ("The driver's `JobInsertManyAsync` alone, one job", (tx, i) => ((IKopiDriver)Driver).GetExecutor(tx).JobInsertManyAsync(
                [new JobInsertParams { Kind = WelcomeArgs.Kind, ArgsJson = $$"""{"n":{{i}},"to":"user{{i}}@example.com","template":"welcome"}""", Queue = "default", State = JobState.Available, Priority = 1, MaxAttempts = 25 }],
                CancellationToken.None)),
            (RawWay, async (tx, i) =>
            {
                await using var cmd = new NpgsqlCommand(string.Format(System.Globalization.CultureInfo.InvariantCulture, Raw, Job), connection, tx);
                cmd.Parameters.Add(new NpgsqlParameter { Value = $$"""{"n":{{i}},"to":"user{{i}}@example.com","template":"welcome"}""", NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Jsonb });
                cmd.Parameters.Add(new NpgsqlParameter { Value = WelcomeArgs.Kind });
                await using var reader = await cmd.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                }
            }),
            (RawNotifyWay, async (tx, i) =>
            {
                await using var batch = new NpgsqlBatch(connection, tx);
                var insert = new NpgsqlBatchCommand(string.Format(System.Globalization.CultureInfo.InvariantCulture, Raw, Job));
                insert.Parameters.Add(new NpgsqlParameter { Value = $$"""{"n":{{i}},"to":"user{{i}}@example.com","template":"welcome"}""", NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Jsonb });
                insert.Parameters.Add(new NpgsqlParameter { Value = WelcomeArgs.Kind });
                batch.BatchCommands.Add(insert);
                batch.BatchCommands.Add(new NpgsqlBatchCommand($"SELECT pg_notify('{_schema}.river_insert', '{{\"queue\":\"default\"}}')"));
                await using var reader = await batch.ExecuteReaderAsync();
                do
                {
                    while (await reader.ReadAsync())
                    {
                    }
                }
                while (await reader.NextResultAsync());
            }),
        };
        var times = ways.ToDictionary(w => w.Name, _ => new List<double>());
        var roundTrips = new List<int>();
        for (var i = -50; i < _settings.Scale(2_000); i++) // the first 50 warm up
        {
            await using var tx = await connection.BeginTransactionAsync();
            preparedTx = await preparedConnection.BeginTransactionAsync();
            foreach (var (name, insert) in i % 2 == 0 ? ways : ways.Reverse())
            {
                var commands = _commands.Count;
                var start = Stopwatch.GetTimestamp();
                await insert(tx, i);
                if (i >= 0)
                {
                    times[name].Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                    if (name == ClientWay)
                    {
                        roundTrips.Add(_commands.Count - commands);
                    }
                }
            }

            await tx.RollbackAsync();
            await preparedTx.RollbackAsync();
            await preparedTx.DisposeAsync();
        }

        foreach (var (name, _) in ways)
        {
            Report.Line($"- {name}: {Report.Distribution(times[name])}");
        }

        Report.Line("");
        Report.Line($"Added by KopiQueue at the median, over the hand-written insert: {Report.N(Median(times[ClientWay]) - Median(times[RawWay]), 2)} ms; " +
                    $"over the hand-written insert that also notifies: {Report.N(Median(times[ClientWay]) - Median(times[RawNotifyWay]), 2)} ms; target < 1 ms (NFR-PERF-01)");
        Report.Line("");
        Report.Line($"Round trips per `InsertAsync`: {string.Join(", ", roundTrips.GroupBy(r => r).OrderBy(g => g.Key).Select(g => $"{g.Key} ({Report.N(g.Count())} calls)"))}; target 1 (NFR-PERF-01)");
    }

    /// <summary>
    /// Where a 1,000-job <c>COPY</c>'s time goes: the client, the driver alone, a hand-written <c>COPY</c> of the same
    /// rows, and that <c>COPY</c> into copies of the job table without its GIN indexes and without any index. The ways
    /// alternate.
    /// </summary>
    private async Task CopyByLayerAsync()
    {
        Report.Heading("Bulk insert by layer, 1,000 jobs a call");
        await ExecuteAsync($"CREATE TABLE {_schema}.nogin (LIKE {Job} INCLUDING ALL)");
        foreach (var index in await StringsAsync($"SELECT indexname FROM pg_indexes WHERE schemaname = '{_schema}' AND tablename = 'nogin' AND indexdef LIKE '%USING gin%'"))
        {
            await ExecuteAsync($"DROP INDEX {_schema}.\"{index}\"");
        }

        await ExecuteAsync($"CREATE TABLE {_schema}.noindex (LIKE {Job} INCLUDING DEFAULTS)");
        Report.Line("The job table's indexes: " + string.Join("; ", await StringsAsync($"SELECT indexdef FROM pg_indexes WHERE schemaname = '{_schema}' AND tablename = 'river_job'")));
        Report.Line("");
        var client = new KopiClient(Driver);
        var requests = Enumerable.Range(0, 1_000).Select(i => new InsertRequest(WelcomeArgs.For(i), new InsertOptions { Queue = "bulk" })).ToArray();
        var parameters = Enumerable.Range(0, 1_000).Select(i => new JobInsertParams
        {
            Kind = WelcomeArgs.Kind,
            ArgsJson = $$"""{"n":{{i}},"to":"user{{i}}@example.com","template":"welcome"}""",
            Queue = "bulk",
            State = JobState.Available,
            Priority = 1,
            MaxAttempts = 25,
        }).ToArray();
        var executor = ((IKopiDriver)Driver).GetExecutor();

        async Task RawCopyAsync(string table)
        {
            await using var connection = await _dataSource.OpenConnectionAsync();
            await using var tx = await connection.BeginTransactionAsync();
            await using (var importer = await connection.BeginBinaryImportAsync($"COPY {table} (args, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags) FROM STDIN BINARY"))
            {
                var now = DateTime.UtcNow;
                foreach (var job in parameters)
                {
                    await importer.StartRowAsync();
                    await importer.WriteAsync(job.ArgsJson, NpgsqlTypes.NpgsqlDbType.Jsonb);
                    await importer.WriteAsync(job.Kind, NpgsqlTypes.NpgsqlDbType.Text);
                    await importer.WriteAsync((short)25, NpgsqlTypes.NpgsqlDbType.Smallint);
                    await importer.WriteAsync("{}", NpgsqlTypes.NpgsqlDbType.Jsonb);
                    await importer.WriteAsync((short)1, NpgsqlTypes.NpgsqlDbType.Smallint);
                    await importer.WriteAsync("bulk", NpgsqlTypes.NpgsqlDbType.Text);
                    await importer.WriteAsync(now, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                    await importer.WriteAsync("available", NpgsqlTypes.NpgsqlDbType.Text);
                    await importer.WriteAsync(Array.Empty<string>(), NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Varchar);
                }

                await importer.CompleteAsync();
            }

            await tx.CommitAsync();
        }

        var ways = new (string Name, Func<Task> Insert)[]
        {
            ("`InsertManyFastAsync`", () => client.InsertManyFastAsync(requests)),
            ("The driver's `JobInsertFastAsync` alone", () => executor.JobInsertFastAsync(parameters, CancellationToken.None)),
            ("Hand-written `COPY` into the job table", () => RawCopyAsync(Job)),
            ("Hand-written `COPY` into a copy of it without its two GIN indexes", () => RawCopyAsync($"{_schema}.nogin")),
            ("Hand-written `COPY` into a copy of it without any index", () => RawCopyAsync($"{_schema}.noindex")),
        };
        var times = ways.ToDictionary(w => w.Name, _ => new List<double>());
        for (var round = -3; round < 60; round++)
        {
            foreach (var (name, insert) in round % 2 == 0 ? ways : ways.Reverse())
            {
                var start = Stopwatch.GetTimestamp();
                await insert();
                if (round >= 0)
                {
                    times[name].Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                }
            }
        }

        foreach (var (name, _) in ways)
        {
            Report.Line($"- {name}: {Report.N(1_000 / (Median(times[name]) / 1_000))} jobs/s at the median; {Report.Distribution(times[name])}");
        }

        await ExecuteAsync($"DROP TABLE {_schema}.nogin, {_schema}.noindex");
        await ExecuteAsync($"DELETE FROM {Job} WHERE queue = 'bulk'");
        await ExecuteAsync($"VACUUM ANALYZE {Job}");
    }

    private async Task<List<string>> StringsAsync(string sql)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        await using var reader = await cmd.ExecuteReaderAsync();
        var values = new List<string>();
        while (await reader.ReadAsync())
        {
            values.Add(reader.GetString(0));
        }

        return values;
    }

    private NpgsqlDriver Create(NpgsqlDataSource dataSource) => new(dataSource, new NpgsqlDriverOptions { Schema = _schema });

    private async Task ExecuteAsync(string sql)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.CommandTimeout = 600;
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<T> ScalarAsync<T>(string sql)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static double Median(List<double> values) => values.Order().ElementAt(values.Count / 2);

    /// <summary>
    /// Counts Npgsql's command activities: every command a client sends, from any pool in the process. While
    /// <see cref="Start"/>ed, it also records each statement's text, cut to its first line.
    /// </summary>
    private sealed partial class CommandCounter : IDisposable
    {
        private readonly ActivityListener _listener;
        private ConcurrentDictionary<string, int>? _statements;
        private int _count;

        public CommandCounter()
        {
            _listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "Npgsql",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = Stopped,
            };
            ActivitySource.AddActivityListener(_listener);
        }

        public int Count => Volatile.Read(ref _count);

        public void Start() => Volatile.Write(ref _statements, new ConcurrentDictionary<string, int>());

        public IReadOnlyList<(string Statement, int Count)> Stop()
        {
            var statements = Interlocked.Exchange(ref _statements, null)!;
            return [.. statements.Select(s => (s.Key, s.Value))];
        }

        public void Dispose() => _listener.Dispose();

        private void Stopped(Activity activity)
        {
            var text = activity.GetTagItem("db.query.text") as string ?? activity.GetTagItem("db.statement") as string;
            if (text is null)
            {
                return; // not a command, such as opening a physical connection
            }

            Interlocked.Increment(ref _count);
            if (Volatile.Read(ref _statements) is { } statements)
            {
                statements.AddOrUpdate(Shorten(text), 1, (_, n) => n + 1);
            }
        }

        private static string Shorten(string text)
        {
            var lines = text.Split('\n').Select(l => l.Trim()).Where(l => l.Length > 0 && !l.StartsWith("--", StringComparison.Ordinal));
            var flat = Spaces().Replace(string.Join(' ', lines), " ");
            flat = SchemaName().Replace(flat, "<schema>.");
            return flat.Length <= 90 ? flat : flat[..90] + "…";
        }

        [GeneratedRegex(@"\s+")]
        private static partial Regex Spaces();

        [GeneratedRegex(@"""?kopi_bench_\d+""?\.")]
        private static partial Regex SchemaName();
    }
}

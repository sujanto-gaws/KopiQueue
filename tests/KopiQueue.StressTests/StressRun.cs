using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;

namespace KopiQueue.StressTests;

/// <summary>
/// One run: nodes working the queues, inserters adding jobs, faults injected at random, then a drain and the checks
/// (<see cref="Invariants"/>). Returns 0 if every invariant held, 1 otherwise.
/// </summary>
internal sealed class StressRun(StressSettings settings)
{
    private const int Inserters = 3;

    /// <summary>Above this many unfinished jobs, the inserters wait, so a slow server isn't buried.</summary>
    private const long MaxBacklog = 5_000;

    private readonly Random _faults = new(settings.Seed);
    private readonly List<NodeProcess> _everyNode = [];
    private readonly ConcurrentBag<Task> _restarts = [];
    private readonly Lock _slotsLock = new();
    private NodeProcess?[] _slots = [];
    private int[] _incarnations = [];
    private StressDatabase _db = null!;
    private long _backlog;
    private long _sequence;

    /// <summary>Completed while the server is up; a restart replaces it with one completed when the server answers again.</summary>
    private TaskCompletionSource _serverUp = Up();

    /// <summary>Until when, in Unix milliseconds, the other faults wait after a restart, while the nodes recover.</summary>
    private long _quietUntil;

    /// <summary>What the inserters did and the faults injected; the checks read it too.</summary>
    public Tracking Tracking { get; } = new();

    public async Task<int> RunAsync()
    {
        var report = new StringBuilder();
        await using (_db = await StressDatabase.CreateAsync(settings))
        {
            var version = await _db.ServerVersionAsync();
            _slots = new NodeProcess?[settings.Nodes];
            _incarnations = new int[settings.Nodes];
            try
            {
                await Task.WhenAll(Enumerable.Range(0, settings.Nodes).Select(StartSlotAsync));
                var watch = Stopwatch.StartNew();
                using (var stop = new CancellationTokenSource(settings.Duration))
                {
                    await Task.WhenAll([
                        .. Enumerable.Range(0, Inserters).Select(i => InsertLoopAsync(i, stop.Token)),
                        FaultLoopAsync(stop.Token),
                        MonitorLoopAsync(stop.Token),
                        RestartLoopAsync(stop.Token),
                    ]);
                }

                var drained = await DrainAsync();
                var stopped = await StopNodesAsync();
                var checks = await new Invariants(_db.Admin, Tracking, _everyNode).CheckAsync();
                Report.Write(report, settings, version, _db, Tracking, _everyNode, checks, watch.Elapsed, drained, stopped);
                Emit(report);
                return checks.All(c => c.Passed) && drained is not null && stopped ? 0 : 1;
            }
            finally
            {
                foreach (var node in _everyNode)
                {
                    node.Dispose();
                }
            }
        }
    }

    private void Emit(StringBuilder report)
    {
        Console.Write(report);
        if (settings.ReportPath is { } path)
        {
            File.WriteAllText(path, report.ToString());
        }
    }

    // ---- Nodes ----

    private async Task StartSlotAsync(int slot)
    {
        for (var attempt = 1; ; attempt++)
        {
            await ServerUpAsync();
            string clientId;
            lock (_slotsLock)
            {
                clientId = FormattableString.Invariant($"node{slot}-{++_incarnations[slot]}");
            }

            var node = NodeProcess.Start(settings.Driver, _db.KillableConnectionString(clientId), _db.Schema, clientId, settings.CheckTheChecks);
            lock (_slotsLock)
            {
                _everyNode.Add(node);
            }

            try
            {
                await node.WaitReadyAsync(TimeSpan.FromSeconds(60));
                lock (_slotsLock)
                {
                    _slots[slot] = node;
                }

                return;
            }
            catch (Exception e) when (attempt < 10 && e is InvalidOperationException or TimeoutException)
            {
                // A fault can hit a node while it starts; that is not a crash of a working client.
                Tracking.Increment(ref Tracking.StartFailures);
                node.Kill();
                await Task.Delay(TimeSpan.FromSeconds(2));
            }
        }
    }

    private void RestartLater(int slot, TimeSpan after) => _restarts.Add(Task.Run(async () =>
    {
        await Task.Delay(after);
        await StartSlotAsync(slot);
    }));

    private async Task MonitorLoopAsync(CancellationToken stop)
    {
        var ticks = 0;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(1), stop);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            RestartCrashed();
            if (++ticks % 2 == 0 && ServerUpAsync().IsCompleted)
            {
                await SampleAsync(stop);
            }
        }
    }

    /// <summary>A node that exits by itself crashed (NFR-REL-04); the checks report it, and its slot gets a new node.</summary>
    private void RestartCrashed()
    {
        for (var slot = 0; slot < _slots.Length; slot++)
        {
            NodeProcess? node;
            lock (_slotsLock)
            {
                node = _slots[slot];
                if (node is not { Crashed: true })
                {
                    continue;
                }

                _slots[slot] = null;
            }

            RestartLater(slot, TimeSpan.Zero);
        }
    }

    /// <summary>The backlog, for the inserters, and unique keys held twice (invariant 5), while jobs hold them.</summary>
    private async Task SampleAsync(CancellationToken stop)
    {
        try
        {
            Volatile.Write(ref _backlog, await Sql.CountAsync(_db.Admin, _db.Admin.UnfinishedSql, stop));
            var duplicates = await Sql.CountAsync(_db.Admin, _db.Admin.DuplicateHoldersSql, stop);
            Tracking.Increment(ref Tracking.UniqueSamples);
            if (duplicates > 0)
            {
                Tracking.UniqueViolations.Add($"{duplicates} unique keys held by more than one job at {DateTimeOffset.UtcNow:O}");
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
#pragma warning disable CA1031 // A sample that fails is counted, and the next one comes 2 s later.
        catch (Exception e)
#pragma warning restore CA1031
        {
            Tracking.SampleErrors.Add($"{e.GetType().Name}: {e.Message}");
        }
    }

    // ---- Faults ----

    private async Task FaultLoopAsync(CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(settings.FaultEvery * (0.5 + _faults.NextDouble()), stop);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            if (Quiet)
            {
                continue;
            }

            var choice = _faults.NextDouble();
            try
            {
                if (choice < 0.35)
                {
                    await KillNodeAsync(preferLeader: _faults.NextDouble() < 0.5);
                }
                else if (choice < 0.75)
                {
                    await KillSessionsAsync(_db.SessionPrefix + "%", one: true, onKilled: () => Tracking.Increment(ref Tracking.SessionsKilled));
                }
                else if (LiveNode() is { } node)
                {
                    // Every session of one client at once: as a network failure between it and the server would.
                    await KillSessionsAsync(_db.SessionPrefix + node.ClientId, one: false, onKilled: () => Tracking.Increment(ref Tracking.SessionsKilled));
                    Tracking.Increment(ref Tracking.NodeSessionKills);
                }
            }
#pragma warning disable CA1031 // A fault that fails is counted; the run goes on.
            catch (Exception e)
#pragma warning restore CA1031
            {
                Tracking.FaultErrors.Add($"{e.GetType().Name}: {e.Message}");
            }
        }
    }

    private NodeProcess? LiveNode()
    {
        lock (_slotsLock)
        {
            var live = _slots.Where(n => n is { HasExited: false }).ToList();
            return live.Count == 0 ? null : live[_faults.Next(live.Count)];
        }
    }

    private async Task KillNodeAsync(bool preferLeader)
    {
        var leader = preferLeader ? (await Sql.RowsAsync(_db.Admin, _db.Admin.LeaderSql, r => r.GetString(0))).FirstOrDefault() : null;
        int slot;
        NodeProcess node;
        lock (_slotsLock)
        {
            var live = Enumerable.Range(0, _slots.Length).Where(s => _slots[s] is { HasExited: false }).ToList();
            if (live.Count < 2)
            {
                return; // keep a survivor
            }

            slot = live.FirstOrDefault(s => _slots[s]!.ClientId == leader, live[_faults.Next(live.Count)]);
            node = _slots[slot]!;
            _slots[slot] = null;
        }

        node.Kill();
        Tracking.Increment(ref Tracking.NodesKilled);
        if (node.ClientId == leader)
        {
            Tracking.Increment(ref Tracking.LeadersKilled);
        }

        RestartLater(slot, TimeSpan.FromMilliseconds(1_000 + _faults.Next(2_000)));
    }

    private async Task KillSessionsAsync(string pattern, bool one, Action onKilled)
    {
        var sessions = await Sql.RowsAsync(_db.Admin, _db.Admin.SessionsSql, r => r.GetInt64(0), default, ("@prefix", pattern));
        if (sessions.Count == 0)
        {
            return;
        }

        foreach (var session in one ? [sessions[_faults.Next(sessions.Count)]] : sessions)
        {
            try
            {
                await Sql.ExecAsync(_db.Admin, _db.Admin.KillSql(session));
                onKilled();
            }
#pragma warning disable CA1031 // The session ended meanwhile.
            catch (Exception)
#pragma warning restore CA1031
            {
            }
        }
    }

    // ---- Server restarts ----

    private static TaskCompletionSource Up()
    {
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        up.SetResult();
        return up;
    }

    private Task ServerUpAsync() => Volatile.Read(ref _serverUp).Task;

    /// <summary>The server is down, or came back less than 15 s ago: the other faults wait, so the outage is seen alone.</summary>
    private bool Quiet => !ServerUpAsync().IsCompleted || RunLog.Now() < Interlocked.Read(ref _quietUntil);

    private async Task RestartLoopAsync(CancellationToken stop)
    {
        if (settings.Restarts.Count == 0)
        {
            return;
        }

        var random = new Random(unchecked((settings.Seed * 31) + 99));
        for (var i = 0; ; i++)
        {
            if (!await DelayAsync(settings.RestartEvery * (0.75 + (0.5 * random.NextDouble())), stop))
            {
                return;
            }

            // Not cancelled by the end of the run: a restart begun is seen through.
            await RestartServerAsync(i + 1, settings.Restarts[i % settings.Restarts.Count]);
        }
    }

    /// <summary>Runs a restart command, then waits until the run's database answers again: an outage, as the runner sees it.</summary>
    private async Task RestartServerAsync(int number, string command)
    {
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _serverUp, up);
        var outage = new Outage(number, command, RunLog.Now());
        Tracking.Outages.Enqueue(outage);
        try
        {
            var (code, output) = await RunCommandAsync(command, TimeSpan.FromMinutes(3));
            if (code != 0)
            {
                outage.Error = $"the command exited with code {code}: {output}";
                return;
            }

            var waiting = Stopwatch.StartNew();
            while (true)
            {
                try
                {
                    await Sql.CountAsync(_db.Admin, _db.Admin.UnfinishedSql);
                    outage.UpAt = RunLog.Now();
                    return;
                }
                catch (DbException) when (waiting.Elapsed < TimeSpan.FromMinutes(5))
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(250));
                }
            }
        }
#pragma warning disable CA1031 // A restart that fails is reported, and fails the run.
        catch (Exception e)
#pragma warning restore CA1031
        {
            outage.Error ??= $"{e.GetType().Name}: {e.Message}";
        }
        finally
        {
            Interlocked.Exchange(ref _quietUntil, RunLog.Now() + 15_000);
            up.TrySetResult();
        }
    }

    private static async Task<(int Code, string Output)> RunCommandAsync(string command, TimeSpan timeout)
    {
        var info = OperatingSystem.IsWindows()
            ? new ProcessStartInfo("cmd.exe") { ArgumentList = { "/c", command } }
            : new ProcessStartInfo("/bin/sh") { ArgumentList = { "-c", command } };
        info.RedirectStandardOutput = true;
        info.RedirectStandardError = true;
        info.UseShellExecute = false;
        using var process = Process.Start(info)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        try
        {
            await process.WaitForExitAsync().WaitAsync(timeout);
        }
        catch (TimeoutException)
        {
            process.Kill(entireProcessTree: true);
            throw;
        }

        return (process.ExitCode, $"{await output}{await error}".Trim());
    }

    // ---- Inserts ----

    private async Task InsertLoopAsync(int loop, CancellationToken stop)
    {
        var random = new Random(unchecked((settings.Seed * 31) + loop));
        await using var dialect = _db.Dialect(_db.KillableConnectionString($"inserter{loop}"));
        var client = new KopiClient(dialect.CreateDriver());
        var perLoop = settings.Rate / Inserters;
        while (!stop.IsCancellationRequested)
        {
            if (Volatile.Read(ref _backlog) > MaxBacklog)
            {
                Tracking.Increment(ref Tracking.BacklogWaits);
                if (!await DelayAsync(TimeSpan.FromMilliseconds(500), stop))
                {
                    break;
                }

                continue;
            }

            var started = Stopwatch.GetTimestamp();
            var jobs = new StrongBox<int>(1);
            try
            {
                await InsertOnceAsync(client, dialect, random, jobs, stop);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                break;
            }
#pragma warning disable CA1031 // A killed session: counted, and the loop goes on.
            catch (Exception e)
#pragma warning restore CA1031
            {
                Tracking.InsertErrors.Add($"{e.GetType().Name}: {e.Message}");
            }

            // Paced by the jobs tried, so failures during an outage don't speed the loop up.
            var left = TimeSpan.FromSeconds(Math.Max(1, jobs.Value) / perLoop) - Stopwatch.GetElapsedTime(started);
            if (left > TimeSpan.Zero && !await DelayAsync(left, stop))
            {
                break;
            }
        }
    }

    private static async Task<bool> DelayAsync(TimeSpan delay, CancellationToken stop)
    {
        try
        {
            await Task.Delay(delay, stop);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>One insert of a randomly chosen kind; sets <paramref name="jobs"/> to how many jobs it tries to insert, before it tries.</summary>
    private async Task InsertOnceAsync(KopiClient client, Dialect dialect, Random random, StrongBox<int> jobs, CancellationToken stop)
    {
        var choice = random.NextDouble();
        if (choice < 0.35)
        {
            var (args, options) = NewJob(random);
            Tracking.Attempted(args.N);
            var result = await Ambiguous([args.N], () => client.InsertAsync(args, options, stop));
            Tracking.Committed([args.N], Tracking.Single);
            Tracking.Remember(result.Job.Id, args.N);
            return;
        }

        if (choice < 0.55)
        {
            var fast = choice >= 0.47;
            var batch = Enumerable.Range(0, fast ? random.Next(20, 200) : random.Next(5, 50)).Select(_ => NewJob(random)).ToList();
            var numbers = batch.Select(j => j.Args.N).ToList();
            jobs.Value = batch.Count;
            numbers.ForEach(Tracking.Attempted);
            var requests = batch.Select(j => new InsertRequest(j.Args, j.Options)).ToList();
            if (fast)
            {
                await Ambiguous(numbers, () => client.InsertManyFastAsync(requests, stop));
            }
            else
            {
                await Ambiguous(numbers, () => client.InsertManyAsync(requests, stop));
            }

            Tracking.Committed(numbers, fast ? Tracking.Fast : Tracking.Many);
            return;
        }

        if (choice < 0.75)
        {
            // In the caller's transaction, then committed, or rolled back: those jobs must never run.
            var commit = choice < 0.69;
            var batch = Enumerable.Range(0, random.Next(1, 20)).Select(_ => NewJob(random)).ToList();
            var numbers = batch.Select(j => j.Args.N).ToList();
            jobs.Value = batch.Count;
            numbers.ForEach(Tracking.Attempted);
            try
            {
                await using var connection = await dialect.OpenAsync(stop);
                await using var transaction = await connection.BeginTransactionAsync(stop);
                await client.InsertManyAsync(batch.Select(j => new InsertRequest(j.Args, j.Options)), transaction, stop);
                if (!commit)
                {
                    await transaction.RollbackAsync(stop);
                    Tracking.RolledBack(numbers);
                    return;
                }

                await Ambiguous(numbers, async () =>
                {
                    await transaction.CommitAsync(stop);
                    return 0;
                });
            }
            catch when (!commit || !Tracking.IsAmbiguous(numbers[0]))
            {
                Tracking.RolledBack(numbers); // never committed
                throw;
            }

            Tracking.Committed(numbers, Tracking.InTransaction);
            return;
        }

        if (choice < 0.93)
        {
            var result = await client.InsertAsync(new UniqueArgs(random.Next(20)), new InsertOptions { Queue = "stress_b", Unique = Workload.Unique }, stop);
            Tracking.Increment(ref Tracking.UniqueInserts);
            if (result.UniqueSkippedAsDuplicate)
            {
                Tracking.Increment(ref Tracking.UniqueSkipped);
            }

            return;
        }

        if (Tracking.RandomRemembered(random) is { } job)
        {
            Tracking.CancelRequested(job.N);
            await client.JobCancelAsync(job.Id, stop);
            Tracking.Increment(ref Tracking.Cancels);
        }
    }

    /// <summary>Runs an insert or commit; if it fails, its jobs may or may not have been committed.</summary>
    private async Task<T> Ambiguous<T>(IReadOnlyList<long> numbers, Func<Task<T>> write)
    {
        try
        {
            return await write();
        }
        catch
        {
            Tracking.MarkAmbiguous(numbers);
            throw;
        }
    }

    private (WorkArgs Args, InsertOptions Options) NewJob(Random random)
    {
        var n = Interlocked.Increment(ref _sequence);
        var sleep = random.NextDouble() < 0.05 ? random.Next(500, 1_500) : random.Next(0, 100);
        var kind = random.NextDouble();
        var args = new WorkArgs(n, sleep, FailUntil: 0, Snooze: false, Hang: false, SelfCancel: false);
        args = kind switch
        {
            < 0.03 => args with { FailUntil = Workload.Poison },
            < 0.06 => args with { SelfCancel = true },
            < 0.11 => args with { Snooze = true },
            < 0.13 => args with { Hang = true },
            < 0.23 => args with { FailUntil = random.Next(1, 3) },
            _ => args,
        };
        var queue = random.NextDouble() switch
        {
            < 0.6 => "stress_a",
            < 0.9 => "stress_b",
            _ => "stress_c",
        };
        return (args, new InsertOptions
        {
            Queue = queue,
            Priority = random.Next(1, 5),
            MaxAttempts = args.FailUntil == Workload.Poison ? Workload.PoisonAttempts : null,
            ScheduledAt = random.NextDouble() < 0.1 ? DateTimeOffset.UtcNow.AddMilliseconds(random.Next(5_000)) : null,
        });
    }

    // ---- The end ----

    /// <summary>Restores every node, then waits until no job is unfinished. Returns how long that took, or null if it timed out.</summary>
    private async Task<TimeSpan?> DrainAsync()
    {
        await ServerUpAsync();
        var watch = Stopwatch.StartNew();
        while (_restarts.TryTake(out var restart))
        {
            await restart;
        }

        RestartCrashed();
        while (_restarts.TryTake(out var restart))
        {
            await restart;
        }

        var deadline = Node.RescueAfter * 2 + TimeSpan.FromMinutes(3);
        while (watch.Elapsed < deadline)
        {
            RestartCrashed();
            while (_restarts.TryTake(out var restart))
            {
                await restart;
            }

            if (await Sql.CountAsync(_db.Admin, _db.Admin.UnfinishedSql) == 0)
            {
                return watch.Elapsed;
            }

            await Task.Delay(TimeSpan.FromSeconds(2));
        }

        return null;
    }

    /// <summary>Stops every node; true if each stopped by itself within a minute.</summary>
    private async Task<bool> StopNodesAsync()
    {
        NodeProcess[] live;
        lock (_slotsLock)
        {
            live = [.. _slots.OfType<NodeProcess>()];
        }

        var stopped = await Task.WhenAll(live.Select(n => n.StopAsync(TimeSpan.FromMinutes(1))));
        return stopped.All(s => s);
    }
}

/// <summary>What the run did, for the checks and the report. Counters are fields, for <see cref="Increment"/>.</summary>
internal sealed class Tracking
{
    public const string Single = "single";
    public const string Many = "many";
    public const string Fast = "fast";
    public const string InTransaction = "transaction";

    private readonly ConcurrentDictionary<long, byte> _attempted = new();
    private readonly ConcurrentDictionary<long, byte> _committed = new();
    private readonly ConcurrentDictionary<long, byte> _rolledBack = new();
    private readonly ConcurrentDictionary<long, byte> _ambiguous = new();
    private readonly ConcurrentDictionary<long, byte> _cancelRequested = new();
    private readonly ConcurrentDictionary<string, long> _insertedByPath = new(StringComparer.Ordinal);
    private readonly (long Id, long N)[] _remembered = new (long, long)[1_000];
    private long _rememberedCount;

    public long StartFailures;
    public long NodesKilled;
    public long LeadersKilled;
    public long SessionsKilled;
    public long NodeSessionKills;
    public long UniqueInserts;
    public long UniqueSkipped;
    public long UniqueSamples;
    public long Cancels;
    public long BacklogWaits;

    public NoteList InsertErrors { get; } = new();

    public NoteList FaultErrors { get; } = new();

    public NoteList SampleErrors { get; } = new();

    public NoteList UniqueViolations { get; } = new();

    public ConcurrentQueue<Outage> Outages { get; } = new();

    public IReadOnlyDictionary<string, long> InsertedByPath => _insertedByPath;

    public static void Increment(ref long counter) => Interlocked.Increment(ref counter);

    public void Attempted(long n) => _attempted.TryAdd(n, 0);

    public void Committed(IReadOnlyList<long> numbers, string path)
    {
        foreach (var n in numbers)
        {
            _committed.TryAdd(n, 0);
        }

        _insertedByPath.AddOrUpdate(path, numbers.Count, (_, c) => c + numbers.Count);
    }

    public void RolledBack(IReadOnlyList<long> numbers)
    {
        foreach (var n in numbers)
        {
            _rolledBack.TryAdd(n, 0);
        }
    }

    public void MarkAmbiguous(IReadOnlyList<long> numbers)
    {
        foreach (var n in numbers)
        {
            _ambiguous.TryAdd(n, 0);
        }
    }

    public bool IsAmbiguous(long n) => _ambiguous.ContainsKey(n);

    public void CancelRequested(long n) => _cancelRequested.TryAdd(n, 0);

    public bool WasCancelRequested(long n) => _cancelRequested.ContainsKey(n);

    public ICollection<long> CommittedNumbers => _committed.Keys;

    public bool WasCommitted(long n) => _committed.ContainsKey(n);

    public bool WasRolledBack(long n) => _rolledBack.ContainsKey(n);

    public bool WasAttempted(long n) => _attempted.ContainsKey(n);

    public long AttemptedCount => _attempted.Count;

    public long AmbiguousCount => _ambiguous.Count;

    public long RolledBackCount => _rolledBack.Count;

    public void Remember(long id, long n)
    {
        var index = Interlocked.Increment(ref _rememberedCount) - 1;
        _remembered[index % _remembered.Length] = (id, n);
    }

    public (long Id, long N)? RandomRemembered(Random random)
    {
        var count = Math.Min(Volatile.Read(ref _rememberedCount), _remembered.Length);
        return count == 0 ? null : _remembered[random.Next((int)count)];
    }
}

/// <summary>A server restart: when the command began, and when the run's database answered again.</summary>
internal sealed class Outage(int number, string command, long downAt)
{
    public int Number { get; } = number;

    public string Command { get; } = command;

    public long DownAt { get; } = downAt;

    public long? UpAt { get; set; }

    public string? Error { get; set; }
}

/// <summary>A count, and the first few notes, of something that happened.</summary>
internal sealed class NoteList
{
    private readonly List<string> _first = [];
    private long _count;

    public long Count => Interlocked.Read(ref _count);

    public IReadOnlyList<string> First
    {
        get
        {
            lock (_first)
            {
                return [.. _first];
            }
        }
    }

    public void Add(string note)
    {
        Interlocked.Increment(ref _count);
        lock (_first)
        {
            if (_first.Count < 10)
            {
                _first.Add(note.Length > 300 ? note[..300] : note);
            }
        }
    }
}

using System.Globalization;
using System.Text.Json;

namespace KopiQueue.StressTests;

/// <summary>One invariant's result: whether it held, a line on what was checked, and the first violations.</summary>
internal sealed record Check(int Number, string Name, string Requirements, bool Passed, string Summary, IReadOnlyList<string> Violations);

/// <summary>
/// The invariants of plan §7, plus NFR-REL-04's "no crash" and a soak's "no leak":
/// <list type="number">
/// <item>No job runs twice at once: no attempt is fetched twice, and no run starts while another run of the job is going.</item>
/// <item>No job is lost: every job seen committed exists and is finalised, with the state its args call for; no
/// rolled-back job exists or ran.</item>
/// <item><c>finalized_at</c> agrees with the state.</item>
/// <item>At most one client believes it leads at any time.</item>
/// <item>No unique key is held by two jobs (sampled during the run, and at the end).</item>
/// <item>No client process crashed.</item>
/// <item>Through each server restart, each client reported itself unhealthy and then healthy again; and each was healthy
/// when it was stopped (NFR-REL-04).</item>
/// <item>A client that runs for hours doesn't keep growing its managed heap.</item>
/// </list>
/// Invariants 1 to 3 are checked as the run goes, every <see cref="StressSettings.CheckEvery"/> (<see cref="CheckpointAsync"/>):
/// each job once it has finished, with all its runs, which the check then forgets. So a run of any length holds only the
/// jobs of the last few minutes, in memory and in <c>stress_run</c>, and the nodes' job cleaner can delete checked jobs.
/// The rest are checked at the end, from what the runner saw.
/// </summary>
internal sealed class Invariants(Dialect db, Tracking tracking, Func<IReadOnlyList<NodeProcess>> everyNode)
{
    /// <summary>
    /// How long after a job finished the checks wait for it. A run's end is written after the job's outcome, and a node
    /// whose write failed retries it in the background; this covers that, and a server restart.
    /// </summary>
    public static readonly TimeSpan Settle = TimeSpan.FromMinutes(1);

    /// <summary>How long a job may wait for a run that a live node hasn't recorded the end of, before it is checked anyway.</summary>
    private static readonly TimeSpan MaxDefer = TimeSpan.FromMinutes(10);

    private const int Batch = 2_000;

    /// <summary>
    /// How far apart two clients' leadership may seem to overlap before it counts. Each node prints the time just after
    /// the change, on the same machine's clock, so their order can be off by a few milliseconds. A leader steps down a
    /// third of the lease before it runs out (design §5.5), so a real overlap would be far larger.
    /// </summary>
    private const long LeaderTolerance = 250;

    /// <summary>How soon after the server answers again a client must report itself healthy.</summary>
    private const long RecoverWithin = 60_000;

    /// <summary>
    /// How long after the runner sees the server back a client's "unhealthy" still counts: the runner notices first, and a
    /// client's check, every 500 ms with a 2 s timeout, reports a little later.
    /// </summary>
    private const long ReportLag = 5_000;

    /// <summary>
    /// The shortest outage a client must notice. Its checks run every 500 ms and take a moment, so a shorter one can fall
    /// between two of them; it is counted, not checked.
    /// </summary>
    private const long MinOutageSeen = 1_500;

    /// <summary>How long a node must run before its memory is checked (invariant 8).</summary>
    private static readonly TimeSpan MemoryCheckedAfter = TimeSpan.FromHours(4);

    /// <summary>Invariant 8 fails if a node's heap in its last hour is more than this times its heap in its second hour…</summary>
    private const double MaxHeapGrowth = 1.5;

    /// <summary>… and more than this many bytes larger: a small heap can double without a leak.</summary>
    private const long MinHeapLeak = 64L << 20;

    private static readonly string[] FinalStates = ["completed", "cancelled", "discarded"];

    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    private readonly IdSet _checked = new();
    private readonly Dictionary<long, long> _deferred = [];
    private readonly List<long> _toForget = [];
    private readonly NoteList _twice = new();
    private readonly NoteList _lost = new();
    private readonly NoteList _inconsistent = new();
    private long _runs;
    private long _jobsRun;
    private long _unresolved;
    private long _lateRuns;
    private long _unknownNumbers;
    private long _tableChecks;
    private long _tableSize;
    private long _duplicatesAtEnd;

    /// <summary>Jobs checked so far, of every kind.</summary>
    public long JobsChecked => _checked.Count;

    /// <summary>Violations of invariants 1 to 3 found so far.</summary>
    public long ViolationsSoFar => _twice.Count + _lost.Count + _inconsistent.Count + (_unknownNumbers > 0 ? 1 : 0);

    /// <summary>
    /// Checks the jobs that finished at least <see cref="Settle"/> ago and haven't been checked, then forgets their runs.
    /// The last one, after the drain and with every node stopped, checks every finished job, and that none is lost.
    /// </summary>
    public async Task CheckpointAsync(bool final, CancellationToken cancellationToken = default)
    {
        var now = DateTimeOffset.UtcNow;
        var to = final ? now.AddDays(1) : now - Settle;
        await ForgetAsync(cancellationToken);

        var finished = await Sql.RowsAsync(db, db.FinishedIdsSql, r => r.GetInt64(0), cancellationToken, ("@to", db.Time(to)));
        var nodes = everyNode().ToDictionary(n => n.ClientId, StringComparer.Ordinal);
        foreach (var batch in finished.Where(id => !_checked.Contains(id)).Chunk(Batch))
        {
            var jobs = await Sql.RowsAsync(db, db.JobsByIdSql, ReadJob, cancellationToken, ("@ids", db.Ids(batch)));
            var runs = (await Sql.RowsAsync(db, db.RunsOfSql, ReadRun, cancellationToken, ("@ids", db.Ids(batch)))).ToLookup(r => r.Job);
            foreach (var job in jobs)
            {
                var its = runs[job.Id].ToList();
                if (!final && its.Any(r => r.Finished is null && nodes.TryGetValue(r.Client, out var node) && node is { HasExited: false, KilledAt: null }))
                {
                    // A live node hasn't recorded this run's end yet.
                    if (!_deferred.TryGetValue(job.Id, out var since))
                    {
                        _deferred[job.Id] = since = now.ToUnixTimeMilliseconds();
                    }

                    if (now.ToUnixTimeMilliseconds() - since < MaxDefer.TotalMilliseconds)
                    {
                        continue;
                    }
                }

                _deferred.Remove(job.Id);
                CheckJob(job, its, nodes);
                _checked.Add(job.Id);
                _toForget.Add(job.Id);
            }
        }

        await ForgetAsync(cancellationToken);
        await CheckRunsLeftAsync(final ? long.MaxValue : (now - Settle).ToUnixTimeMilliseconds(), cancellationToken);

        var inconsistent = await Sql.CountAsync(db, db.InconsistentFinalizedSql, cancellationToken);
        _tableSize = await Sql.CountAsync(db, db.JobCountSql, cancellationToken);
        _tableChecks++;
        if (inconsistent > 0)
        {
            _inconsistent.Add($"{inconsistent:N0} jobs at {Time(now.ToUnixTimeMilliseconds())}");
        }

        if (final)
        {
            await CheckNoneLostAsync(cancellationToken);
            _duplicatesAtEnd = await Sql.CountAsync(db, db.DuplicateHoldersSql, cancellationToken);
        }
    }

    /// <summary>Every invariant's result, from what the checks found so far and what the runner saw.</summary>
    public List<Check> Results()
    {
        var nodes = everyNode();
        var lost = _lost.First.ToList();
        if (_unknownNumbers > 0)
        {
            lost.Insert(0, $"{_unknownNumbers:N0} jobs have numbers the inserters never used");
        }

        return
        [
            new Check(1, "No job runs on two clients at once", "NFR-REL-01, NFR-REL-05", _twice.Count == 0,
                $"{_runs:N0} runs of {_jobsRun:N0} jobs; {_unresolved:N0} left out, their end not recorded"
                + (_lateRuns > 0 ? $"; {_lateRuns:N0} recorded after their job was checked, so not checked" : ""),
                Take(_twice)),
            new Check(2, "No job is lost, and each ends as it should", "NFR-REL-01, NFR-REL-02, NFR-REL-03", _lost.Count == 0 && _unknownNumbers == 0,
                $"{tracking.CommittedCount:N0} jobs seen committed, {tracking.AmbiguousCount:N0} whose insert failed and may or may not have been, {tracking.RolledBackCount:N0} rolled back; {JobsChecked:N0} jobs checked as they finished",
                Take(lost, _lost.Count + (_unknownNumbers > 0 ? 1 : 0))),
            new Check(3, "`finalized_at` agrees with the state", "NFR-REL-03", _inconsistent.Count == 0,
                $"The whole table checked {_tableChecks:N0} times, the last time {_tableSize:N0} jobs", Take(_inconsistent)),
            OneLeader(nodes),
            Unique(),
            NoCrash(nodes),
            Outages(nodes),
            NoLeak(nodes),
        ];
    }

    private void CheckJob(JobRecord job, List<RunRecord> runs, Dictionary<string, NodeProcess> nodes)
    {
        // 1: no attempt fetched twice, and no run started while another went on.
        foreach (var twice in runs.GroupBy(r => (r.Attempt, r.Snoozes)).Where(g => g.Count() > 1))
        {
            _twice.Add($"Job {job.Id}, attempt {twice.Key.Attempt} (snoozed {twice.Key.Snoozes} times), ran {twice.Count()} times: by {string.Join(", ", twice.Select(r => r.Client))}");
        }

        (long End, string Client)? latest = null;
        foreach (var run in runs.OrderBy(r => r.Started))
        {
            if (latest is { } before && run.Started < before.End)
            {
                _twice.Add($"Job {job.Id}: {run.Client} started attempt {run.Attempt} at {Time(run.Started)}, while {before.Client}'s run went on until {Time(before.End)}"
                    + Explain(runs, job));
            }

            // A run left open ended when its node was killed or crashed. Otherwise its end couldn't be recorded, and it is left out.
            var end = run.Finished ?? (nodes.TryGetValue(run.Client, out var node) ? node.KilledAt ?? (node.Crashed ? node.ExitedAt : null) : null);
            if (end is null)
            {
                _unresolved++;
                continue;
            }

            if (latest is not { } current || end > current.End)
            {
                latest = (end.Value, run.Client);
            }
        }

        _runs += runs.Count;
        _jobsRun += runs.Count > 0 ? 1 : 0;

        // 2: completed only after a run that succeeded, or one whose end wasn't recorded (NFR-REL-03).
        if (job.State == "completed" && !runs.Any(r => r.Outcome is "ok" or null))
        {
            _lost.Add($"Job {job.Id} ({job.Kind}) is completed, but no run of it succeeded");
        }

        if (job.Kind != WorkArgs.Kind)
        {
            return;
        }

        var args = JsonSerializer.Deserialize<WorkArgs>(job.Args, Web)!;
        var flags = tracking.Numbers.Get(args.N);
        if (!tracking.Numbers.Set(args.N, NumberFlag.Checked))
        {
            _lost.Add($"Job number {args.N} was stored twice: job {job.Id}, and another checked before it");
        }

        if ((flags & NumberFlag.Attempted) == 0)
        {
            _unknownNumbers++;
        }

        if ((flags & NumberFlag.RolledBack) != 0)
        {
            _lost.Add($"Job number {args.N} was rolled back, but is in the table as job {job.Id}, {job.State}");
        }

        var expected = (flags & NumberFlag.CancelRequested) != 0 ? null
            : args.FailUntil >= Workload.Poison ? "discarded"
            : args.SelfCancel ? "cancelled"
            : "completed";
        if (expected is not null && job.State != expected)
        {
            _lost.Add($"Job {job.Id} ended {job.State}, not {expected}, after attempt {job.Attempt} of {job.MaxAttempts}: {job.Args}");
        }
    }

    /// <summary>Deletes the runs of the jobs checked, which no check needs again.</summary>
    private async Task ForgetAsync(CancellationToken cancellationToken)
    {
        while (_toForget.Count > 0)
        {
            var batch = _toForget.TakeLast(Batch).ToList();
            await Sql.ReadAsync(async () =>
            {
                await Sql.ExecAsync(db, db.DeleteRunsOfSql, cancellationToken, ("@ids", db.Ids(batch)));
                return 0;
            }, cancellationToken);
            _toForget.RemoveRange(_toForget.Count - batch.Count, batch.Count);
        }
    }

    /// <summary>
    /// The runs left after the checked jobs' were forgotten belong to jobs not finished yet, unless a run was recorded
    /// after its job was checked (counted), or its job isn't in the table: a run of a rolled-back insert, or of a job the
    /// cleaner deleted before it was checked.
    /// </summary>
    private async Task CheckRunsLeftAsync(long before, CancellationToken cancellationToken)
    {
        var left = await Sql.RowsAsync(db, db.RunsLeftSql, r => (Job: r.GetInt64(0), Runs: Convert.ToInt64(r.GetValue(1), CultureInfo.InvariantCulture), Exists: Convert.ToInt32(r.GetValue(2), CultureInfo.InvariantCulture) == 1),
            cancellationToken, ("@before", before));
        foreach (var (job, runs, exists) in left)
        {
            if (_checked.Contains(job))
            {
                _lateRuns += runs;
                _toForget.Add(job);
            }
            else if (!exists)
            {
                _lost.Add($"Job {job} ran, but isn't in the table: a rolled-back insert, or deleted before it was checked");
                _toForget.Add(job);
            }
        }

        await ForgetAsync(cancellationToken);
    }

    /// <summary>After the drain: no job is left unfinished, and every job seen committed was checked.</summary>
    private async Task CheckNoneLostAsync(CancellationToken cancellationToken)
    {
        var unfinished = await Sql.RowsAsync(db, db.UnfinishedJobsSql, ReadJob, cancellationToken);
        var present = new HashSet<long>();
        foreach (var job in unfinished)
        {
            _lost.Add($"Job {job.Id} ({job.Kind}) is still {job.State} after the drain, attempt {job.Attempt} of {job.MaxAttempts}");
            if (job.Kind == WorkArgs.Kind)
            {
                var n = JsonSerializer.Deserialize<WorkArgs>(job.Args, Web)!.N;
                present.Add(n);
                if (tracking.Numbers.Has(n, NumberFlag.RolledBack))
                {
                    _lost.Add($"Job number {n} was rolled back, but is in the table as job {job.Id}");
                }
            }
        }

        foreach (var n in tracking.Numbers.Where(tracking.LastNumber, f => (f & (NumberFlag.Committed | NumberFlag.Checked)) == NumberFlag.Committed))
        {
            if (!present.Contains(n))
            {
                _lost.Add($"Job number {n} was committed, but never finished: it isn't in the table");
            }
        }
    }

    private static JobRecord ReadJob(System.Data.Common.DbDataReader r) => new(
        r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3),
        Convert.ToInt32(r.GetValue(4), CultureInfo.InvariantCulture), Convert.ToInt32(r.GetValue(5), CultureInfo.InvariantCulture),
        r.IsDBNull(6) ? null : r.GetString(6), r.IsDBNull(7) ? null : r.GetString(7));

    private static RunRecord ReadRun(System.Data.Common.DbDataReader r) => new(
        r.GetInt64(0), Convert.ToInt32(r.GetValue(1), CultureInfo.InvariantCulture), Convert.ToInt32(r.GetValue(2), CultureInfo.InvariantCulture),
        r.GetString(3), r.GetInt64(4), r.IsDBNull(5) ? null : r.GetInt64(5), r.IsDBNull(6) ? null : r.GetString(6));

    private Check OneLeader(IReadOnlyList<NodeProcess> nodes)
    {
        var terms = new List<(string Client, long From, long To)>();
        foreach (var node in nodes)
        {
            long? from = null;
            foreach (var (at, leader) in node.Leadership)
            {
                if (leader)
                {
                    from ??= at;
                }
                else if (from is { } start)
                {
                    terms.Add((node.ClientId, start, at));
                    from = null;
                }
            }

            if (from is { } open)
            {
                terms.Add((node.ClientId, open, node.KilledAt ?? node.ExitedAt ?? RunLog.Now()));
            }
        }

        var violations = new List<string>();
        var ordered = terms.OrderBy(t => t.From).ToList();
        for (var i = 0; i < ordered.Count; i++)
        {
            for (var j = i + 1; j < ordered.Count && ordered[j].From < ordered[i].To; j++)
            {
                var overlap = Math.Min(ordered[i].To, ordered[j].To) - ordered[j].From;
                if (ordered[i].Client != ordered[j].Client && overlap > LeaderTolerance)
                {
                    violations.Add($"{ordered[i].Client} led {Time(ordered[i].From)}–{Time(ordered[i].To)}, and {ordered[j].Client} from {Time(ordered[j].From)}: {overlap} ms together"
                        + ElectorEvents(nodes, ordered[i].Client, ordered[j].From - 8_000, ordered[i].To));
                }
            }
        }

        return new Check(4, "At most one leader at a time", "NFR-REL-05, FR-MNT-01", violations.Count == 0,
            $"{terms.Count:N0} terms of leadership", Take(violations));
    }

    private Check Unique()
    {
        var violations = tracking.UniqueViolations.First.ToList();
        if (_duplicatesAtEnd > 0)
        {
            violations.Add($"{_duplicatesAtEnd} unique keys held by more than one job at the end");
        }

        return new Check(5, "No unique key is held by two jobs", "FR-UNQ-02, NFR-REL-05", tracking.UniqueViolations.Count == 0 && _duplicatesAtEnd == 0,
            $"Sampled {tracking.UniqueSamples:N0} times during the run, and at the end; {tracking.UniqueInserts:N0} unique inserts, {tracking.UniqueSkipped:N0} of them skipped as duplicates",
            Take(violations));
    }

    private static Check NoCrash(IReadOnlyList<NodeProcess> nodes)
    {
        var crashed = nodes.Where(n => n.Crashed).ToList();
        return new Check(6, "No client process crashed", "NFR-REL-04", crashed.Count == 0,
            $"{nodes.Count:N0} node processes",
            Take([.. crashed.Select(n => $"{n.ClientId} exited with code {n.ExitCode}: {string.Join(" | ", n.LastErrors.TakeLast(3))}")]));
    }

    private Check Outages(IReadOnlyList<NodeProcess> nodes)
    {
        var violations = new List<string>();
        var outages = tracking.Outages.ToList();
        var checkedNodes = 0;
        var tooShort = 0;
        long slowest = 0;
        foreach (var outage in outages)
        {
            if (outage.Error is not null || outage.UpAt is not { } upAt)
            {
                violations.Add($"Restart {outage.Number} (`{outage.Command}`) failed: {outage.Error ?? "the server didn't answer again"}");
                continue;
            }

            if (upAt - outage.DownAt < MinOutageSeen)
            {
                tooShort++;
                continue;
            }

            foreach (var node in nodes.Where(n => n.ReadyAt < outage.DownAt))
            {
                var end = node.KilledAt ?? node.ExitedAt ?? long.MaxValue;
                if (end <= upAt)
                {
                    continue; // gone before the server came back
                }

                var health = node.Health;
                var before = health.LastOrDefault(h => h.At <= outage.DownAt).Status;
                var unhealthy = health.Where(h => h.Status == "Unhealthy" && h.At > outage.DownAt && h.At <= upAt + ReportLag).Select(h => (long?)h.At).LastOrDefault()
                    ?? (before == "Unhealthy" ? outage.DownAt : null);
                if (unhealthy is null)
                {
                    violations.Add($"{node.ClientId} never reported itself unhealthy through restart {outage.Number}, down {Time(outage.DownAt)}–{Time(upAt)}");
                    continue;
                }

                var deadline = Math.Min(upAt + RecoverWithin, end);
                var healthy = health.FirstOrDefault(h => h.Status == "Healthy" && h.At > unhealthy && h.At <= deadline);
                if (healthy.Status is null)
                {
                    if (deadline == upAt + RecoverWithin)
                    {
                        violations.Add($"{node.ClientId} wasn't healthy again within {RecoverWithin / 1000} s of restart {outage.Number}'s end at {Time(upAt)}: {string.Join(", ", health.Where(h => h.At > outage.DownAt).Take(5).Select(h => $"{h.Status} {Time(h.At)}"))}");
                    }

                    continue;
                }

                checkedNodes++;
                slowest = Math.Max(slowest, healthy.At - upAt);
            }
        }

        var stopped = nodes.Where(n => n.Stopping && n.KilledAt is null).ToList();
        foreach (var node in stopped.Where(n => LastStatus(n) is not "Healthy"))
        {
            violations.Add($"{node.ClientId} was {LastStatus(node) ?? "never checked"} when it was stopped");
        }

        var summary = outages.Count == 0
            ? $"No restarts in this run; {stopped.Count:N0} nodes checked when stopped"
            : $"{outages.Count:N0} restarts, the server down {Seconds(outages.Where(o => o.UpAt is not null).Select(o => o.UpAt!.Value - o.DownAt))}; "
              + $"{checkedNodes:N0} times a node went unhealthy and recovered, at most {Math.Max(0, slowest) / 1000.0:N1} s after the server"
              + (tooShort > 0 ? $"; {tooShort:N0} restarts under {MinOutageSeen / 1000.0:N1} s not checked" : "")
              + $"; {stopped.Count:N0} nodes checked when stopped";
        return new Check(7, "Clients report an outage, and recover from it", "NFR-REL-04", violations.Count == 0, summary, Take(violations));
    }

    /// <summary>A client's elector failures in a window, and the restarts in it, to explain a leadership violation.</summary>
    private string ElectorEvents(IReadOnlyList<NodeProcess> nodes, string client, long from, long to)
    {
        var events = nodes.Where(n => n.ClientId == client).SelectMany(n => n.ElectorEvents).Where(e => e.At >= from && e.At <= to)
            .Select(e => $"{Time(e.At)} {e.Text}")
            .Concat(tracking.Outages.Where(o => o.DownAt <= to && (o.UpAt ?? to) >= from).Select(o => $"{Time(o.DownAt)}–{(o.UpAt is { } up ? Time(up) : "?")} restart {o.Number}"))
            .ToList();
        return events.Count == 0 ? "" : $"; {client}'s elector failures and the restarts before: {string.Join("; ", events)}";
    }

    private static string? LastStatus(NodeProcess node) => node.Health is { Count: > 0 } health ? health[^1].Status : null;

    private static string Seconds(IEnumerable<long> durations)
    {
        var list = durations.ToList();
        return list.Count == 0 ? "—" : $"{list.Min() / 1000.0:N1}–{list.Max() / 1000.0:N1} s";
    }

    private static List<string> Take(List<string> violations) =>
        violations.Count <= 10 ? violations : [.. violations.Take(10), $"… and {violations.Count - 10} more"];

    private static List<string> Take(NoteList notes) => Take([.. notes.First], notes.Count);

    /// <summary>The first violations, of <paramref name="count"/> in all.</summary>
    private static List<string> Take(List<string> first, long count) =>
        count <= first.Count ? first : [.. first, $"… and {count - first.Count:N0} more"];

    /// <summary>
    /// Invariant 8: a node's managed heap, as of its last garbage collection, in its last hour against its second hour
    /// (the first is warm-up). The median of each hour's samples, so one collection's timing doesn't count. Only nodes
    /// that ran for <see cref="MemoryCheckedAfter"/> are checked: <c>--steady</c> nodes, on a long run.
    /// </summary>
    private static Check NoLeak(IReadOnlyList<NodeProcess> nodes)
    {
        var violations = new List<string>();
        var lines = new List<string>();
        foreach (var node in nodes)
        {
            var samples = node.Memory;
            if (samples.Count == 0 || samples[^1].At - samples[0].At < MemoryCheckedAfter.TotalMilliseconds)
            {
                continue;
            }

            var first = samples[0].At;
            var hour = (long)TimeSpan.FromHours(1).TotalMilliseconds;
            var second = samples.Where(m => m.At >= first + hour && m.At < first + (2 * hour)).ToList();
            var last = samples.Where(m => m.At > samples[^1].At - hour).ToList();
            var (before, after) = (Median(second, m => m.Heap), Median(last, m => m.Heap));
            var line = $"{node.ClientId}, {(samples[^1].At - first) / (double)hour:N1} h: heap {Mb(before)} in its second hour, {Mb(after)} in its last; working set {Mb(Median(second, m => m.WorkingSet))}, then {Mb(Median(last, m => m.WorkingSet))}";
            lines.Add(line);
            if (after > before * MaxHeapGrowth && after - before > MinHeapLeak)
            {
                violations.Add(line);
            }
        }

        var summary = lines.Count == 0
            ? $"Not checked: no node ran for {MemoryCheckedAfter.TotalHours:N0} hours (a long run with --steady)"
            : string.Join("; ", lines.Take(3)) + (lines.Count > 3 ? $"; and {lines.Count - 3} more nodes" : "");
        return new Check(8, "A long-running client doesn't leak memory", "NFR-REL-04", violations.Count == 0, summary, Take(violations));
    }

    private static long Median(List<MemorySample> samples, Func<MemorySample, long> value) =>
        samples.Count == 0 ? 0 : samples.Select(value).Order().ElementAt(samples.Count / 2);

    private static string Mb(long bytes) => $"{bytes / (1024.0 * 1024):N0} MB";

    private static string Time(long ms) => DateTimeOffset.FromUnixTimeMilliseconds(ms).ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture);

    /// <summary>Every run of a job, and its row at the end, to explain a violation of invariant 1.</summary>
    private string Explain(IEnumerable<RunRecord> runs, JobRecord? job)
    {
        var lines = runs.OrderBy(r => r.Started).Select(r =>
            $"attempt {r.Attempt}, snoozed {r.Snoozes}, {r.Client} {Time(r.Started)}–{(r.Finished is { } f ? Time(f) : "open")} {r.Outcome ?? "?"}");
        var row = job is null ? "not in the table" : $"{job.State}, attempt {job.Attempt}, args {job.Args}, metadata {job.Metadata}, errors {job.Errors}";
        var (from, to) = (runs.Min(r => r.Started) - 60_000, runs.Max(r => r.Finished ?? r.Started) + 60_000);
        var restarts = tracking.Outages.Where(o => o.DownAt <= to && (o.UpAt ?? o.DownAt) >= from).Select(o => $"{Time(o.DownAt)}–{(o.UpAt is { } up ? Time(up) : "?")}").ToList();
        return $". Runs: {string.Join("; ", lines)}. When checked: {row}. Restarts within a minute: {(restarts.Count == 0 ? "none" : string.Join(", ", restarts))}";
    }

    private sealed record JobRecord(long Id, string State, string Kind, string Args, int Attempt, int MaxAttempts, string? Metadata, string? Errors);

    private sealed record RunRecord(long Job, int Attempt, int Snoozes, string Client, long Started, long? Finished, string? Outcome);
}

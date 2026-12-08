using System.Globalization;
using System.Text.Json;

namespace KopiQueue.StressTests;

/// <summary>One invariant's result: whether it held, a line on what was checked, and the first violations.</summary>
internal sealed record Check(int Number, string Name, string Requirements, bool Passed, string Summary, IReadOnlyList<string> Violations);

/// <summary>
/// The invariants of plan §7, checked after the drain, plus NFR-REL-04's "no crash":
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
/// </list>
/// </summary>
internal sealed class Invariants(Dialect db, Tracking tracking, IReadOnlyList<NodeProcess> nodes)
{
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

    private static readonly string[] FinalStates = ["completed", "cancelled", "discarded"];

    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    public async Task<List<Check>> CheckAsync()
    {
        var jobs = await Sql.RowsAsync(db, db.JobsSql, r => new JobRecord(
            r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3),
            Convert.ToInt32(r.GetValue(4), CultureInfo.InvariantCulture), Convert.ToInt32(r.GetValue(5), CultureInfo.InvariantCulture),
            r.IsDBNull(6) ? null : r.GetString(6), r.IsDBNull(7) ? null : r.GetString(7)));
        var runs = await Sql.RowsAsync(db, db.RunsSql, r => new RunRecord(
            r.GetInt64(0), Convert.ToInt32(r.GetValue(1), CultureInfo.InvariantCulture), Convert.ToInt32(r.GetValue(2), CultureInfo.InvariantCulture),
            r.GetString(3), r.GetInt64(4), r.IsDBNull(5) ? null : r.GetInt64(5), r.IsDBNull(6) ? null : r.GetString(6)));

        return
        [
            NoRunTwiceAtOnce(runs, jobs),
            NoneLost(jobs, runs),
            new Check(3, "`finalized_at` agrees with the state", "NFR-REL-03", await Sql.CountAsync(db, db.InconsistentFinalizedSql) == 0,
                $"{jobs.Count:N0} jobs checked", []),
            OneLeader(),
            await UniqueAsync(),
            NoCrash(),
            Outages(),
        ];
    }

    private Check NoRunTwiceAtOnce(List<RunRecord> runs, List<JobRecord> jobs)
    {
        var jobById = jobs.ToDictionary(j => j.Id);
        var violations = new List<string>();
        foreach (var twice in runs.GroupBy(r => (r.Job, r.Attempt, r.Snoozes)).Where(g => g.Count() > 1))
        {
            violations.Add($"Job {twice.Key.Job}, attempt {twice.Key.Attempt} (snoozed {twice.Key.Snoozes} times), ran {twice.Count()} times: by {string.Join(", ", twice.Select(r => r.Client))}");
        }

        // A run left open ended when its node was killed or crashed. Otherwise its end couldn't be recorded, and it is left out.
        var endOf = nodes.ToDictionary(n => n.ClientId, n => n.KilledAt ?? (n.Crashed ? n.ExitedAt : null), StringComparer.Ordinal);
        var unresolved = 0;
        foreach (var job in runs.GroupBy(r => r.Job))
        {
            (long End, string Client)? latest = null;
            foreach (var run in job.OrderBy(r => r.Started))
            {
                if (latest is { } before && run.Started < before.End)
                {
                    violations.Add($"Job {job.Key}: {run.Client} started attempt {run.Attempt} at {Time(run.Started)}, while {before.Client}'s run went on until {Time(before.End)}"
                        + Explain(job, jobById.GetValueOrDefault(job.Key)));
                }

                var end = run.Finished ?? endOf.GetValueOrDefault(run.Client);
                if (end is null)
                {
                    unresolved++;
                    continue;
                }

                if (latest is not { } current || end > current.End)
                {
                    latest = (end.Value, run.Client);
                }
            }
        }

        return new Check(1, "No job runs on two clients at once", "NFR-REL-01, NFR-REL-05", violations.Count == 0,
            $"{runs.Count:N0} runs of {runs.Select(r => r.Job).Distinct().Count():N0} jobs; {unresolved:N0} left out, their end not recorded", Take(violations));
    }

    private Check NoneLost(List<JobRecord> jobs, List<RunRecord> runs)
    {
        var violations = new List<string>();
        var byNumber = new Dictionary<long, (JobRecord Job, WorkArgs Args)>();
        foreach (var job in jobs.Where(j => j.Kind == WorkArgs.Kind))
        {
            var args = JsonSerializer.Deserialize<WorkArgs>(job.Args, Web)!;
            if (!byNumber.TryAdd(args.N, (job, args)))
            {
                violations.Add($"Job number {args.N} was stored twice: ids {byNumber[args.N].Job.Id} and {job.Id}");
            }
        }

        foreach (var n in tracking.CommittedNumbers.Where(n => !byNumber.ContainsKey(n)).Order().Take(10))
        {
            violations.Add($"Job number {n} was committed, but isn't in the table");
        }

        foreach (var (job, args) in byNumber.Values.Where(j => tracking.WasRolledBack(j.Args.N)))
        {
            violations.Add($"Job number {args.N} was rolled back, but is in the table as job {job.Id}");
        }

        var ids = jobs.Select(j => j.Id).ToHashSet();
        foreach (var orphan in runs.Where(r => !ids.Contains(r.Job)).Select(r => r.Job).Distinct().Take(10))
        {
            violations.Add($"Job {orphan} ran, but isn't in the table: a rolled-back insert");
        }

        foreach (var job in jobs.Where(j => !FinalStates.Contains(j.State)).Take(10))
        {
            violations.Add($"Job {job.Id} ({job.Kind}) is still {job.State} after the drain, attempt {job.Attempt} of {job.MaxAttempts}");
        }

        var ran = runs.GroupBy(r => r.Job).ToDictionary(g => g.Key, g => g.ToList());
        foreach (var (job, args) in byNumber.Values)
        {
            var expected = tracking.WasCancelRequested(args.N) ? null
                : args.FailUntil >= Workload.Poison ? "discarded"
                : args.SelfCancel ? "cancelled"
                : "completed";
            if (expected is not null && FinalStates.Contains(job.State) && job.State != expected)
            {
                violations.Add($"Job {job.Id} ended {job.State}, not {expected}, after attempt {job.Attempt} of {job.MaxAttempts}: {job.Args}");
            }
        }

        foreach (var job in jobs.Where(j => j.State == "completed"))
        {
            // Completed only after a run that succeeded, or one whose end wasn't recorded (NFR-REL-03).
            if (!ran.TryGetValue(job.Id, out var its) || !its.Any(r => r.Outcome is "ok" or null))
            {
                violations.Add($"Job {job.Id} ({job.Kind}) is completed, but no run of it succeeded");
            }
        }

        var unknown = byNumber.Keys.Count(n => !tracking.WasAttempted(n));
        if (unknown > 0)
        {
            violations.Add($"{unknown} jobs have numbers the inserters never used");
        }

        return new Check(2, "No job is lost, and each ends as it should", "NFR-REL-01, NFR-REL-02, NFR-REL-03", violations.Count == 0,
            $"{tracking.CommittedNumbers.Count:N0} jobs seen committed, {tracking.AmbiguousCount:N0} whose insert failed and may or may not have been, {tracking.RolledBackCount:N0} rolled back; {jobs.Count:N0} in the table",
            Take(violations));
    }

    private Check OneLeader()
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
                        + ElectorEvents(ordered[i].Client, ordered[j].From - 8_000, ordered[i].To));
                }
            }
        }

        return new Check(4, "At most one leader at a time", "NFR-REL-05, FR-MNT-01", violations.Count == 0,
            $"{terms.Count:N0} terms of leadership", Take(violations));
    }

    private async Task<Check> UniqueAsync()
    {
        var atEnd = await Sql.CountAsync(db, db.DuplicateHoldersSql);
        var violations = tracking.UniqueViolations.First.ToList();
        if (atEnd > 0)
        {
            violations.Add($"{atEnd} unique keys held by more than one job at the end");
        }

        return new Check(5, "No unique key is held by two jobs", "FR-UNQ-02, NFR-REL-05", violations.Count == 0,
            $"Sampled {tracking.UniqueSamples:N0} times during the run, and at the end; {tracking.UniqueInserts:N0} unique inserts, {tracking.UniqueSkipped:N0} of them skipped as duplicates",
            Take(violations));
    }

    private Check NoCrash()
    {
        var crashed = nodes.Where(n => n.Crashed).ToList();
        return new Check(6, "No client process crashed", "NFR-REL-04", crashed.Count == 0,
            $"{nodes.Count:N0} node processes",
            Take([.. crashed.Select(n => $"{n.ClientId} exited with code {n.ExitCode}: {string.Join(" | ", n.LastErrors.TakeLast(3))}")]));
    }

    private Check Outages()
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
    private string ElectorEvents(string client, long from, long to)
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

    private static string Time(long ms) => DateTimeOffset.FromUnixTimeMilliseconds(ms).ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture);

    /// <summary>Every run of a job, and its row at the end, to explain a violation of invariant 1.</summary>
    private string Explain(IEnumerable<RunRecord> runs, JobRecord? job)
    {
        var lines = runs.OrderBy(r => r.Started).Select(r =>
            $"attempt {r.Attempt}, snoozed {r.Snoozes}, {r.Client} {Time(r.Started)}–{(r.Finished is { } f ? Time(f) : "open")} {r.Outcome ?? "?"}");
        var row = job is null ? "not in the table" : $"{job.State}, attempt {job.Attempt}, args {job.Args}, metadata {job.Metadata}, errors {job.Errors}";
        var restarts = tracking.Outages.Select(o => $"{Time(o.DownAt)}–{(o.UpAt is { } up ? Time(up) : "?")}");
        return $". Runs: {string.Join("; ", lines)}. At the end: {row}. Restarts: {string.Join(", ", restarts)}";
    }

    private sealed record JobRecord(long Id, string State, string Kind, string Args, int Attempt, int MaxAttempts, string? Metadata, string? Errors);

    private sealed record RunRecord(long Job, int Attempt, int Snoozes, string Client, long Started, long? Finished, string? Outcome);
}

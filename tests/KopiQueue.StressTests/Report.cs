using System.Globalization;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;

namespace KopiQueue.StressTests;

/// <summary>What a report shows.</summary>
/// <param name="Final">The run has ended; otherwise this is the report so far, which a long run rewrites at each check.</param>
/// <param name="Aborted">Why the run stopped early, without a drain or a last check.</param>
internal sealed record ReportInput(
    StressSettings Settings, string Version, StressDatabase Db, Tracking Tracking, IReadOnlyList<NodeProcess> Nodes, IReadOnlyList<Check> Checks,
    IReadOnlyList<Progress> Progress, TimeSpan Elapsed, bool Final, TimeSpan? Drained, bool Stopped, string? Aborted = null);

/// <summary>The run's Markdown report.</summary>
internal static class Report
{
    /// <summary>Above this many restarts, the report sums them up by command, and lists only those that failed.</summary>
    private const int ListedRestarts = 30;

    public static void Write(StringBuilder report, ReportInput input)
    {
        var (settings, version, db, tracking, nodes, checks) = (input.Settings, input.Version, input.Db, input.Tracking, input.Nodes, input.Checks);
        var (elapsed, drained, stopped) = (input.Elapsed, input.Drained, input.Stopped);
        var passed = checks.All(c => c.Passed) && drained is not null && stopped;
        var result = !input.Final ? $"in progress, {(int)elapsed.TotalHours}:{elapsed:mm\\:ss} in{(checks.All(c => c.Passed) ? "" : ", **violations found**")}"
            : passed ? "passed" : input.Aborted is null ? "**FAILED**" : "**FAILED**, stopped early";
        Line(report, $"# KopiQueue stress run: {(settings.Driver == StressDriver.Postgres ? "PostgreSQL" : "SQL Server")} — {result}");
        Line(report, "");
        Line(report, $"- **Commit:** {Commit()}");
        Line(report, $"- **Server:** {version}{(settings.Driver == StressDriver.SqlServer ? $"; READ_COMMITTED_SNAPSHOT {(settings.ReadCommittedSnapshot ? "on" : "off")}" : "")}");
        Line(report, $"- **Run:** {Hours(settings.Duration)} of load and faults, {settings.Nodes} nodes{(settings.Steady > 0 ? $" ({settings.Steady} never killed)" : "")}, about {settings.Rate:N0} jobs/s, a fault every {settings.FaultEvery.TotalSeconds:N1} s on average, seed {settings.Seed}, run {db.RunId}");
        Line(report, $"- **Checks:** every {Hours(settings.CheckEvery)}; finished jobs kept {Hours(settings.Retention)}, then deleted by the job cleaner");
        Line(report, $"- **Machine:** {Environment.ProcessorCount} logical processors, {RuntimeInformation.OSDescription}, .NET {Environment.Version}");
        if (input.Aborted is { } reason)
        {
            Line(report, $"- **Stopped early,** after {Hours(elapsed)}, with no drain and no last check: {reason.ReplaceLineEndings(" ")}");
        }
        else if (input.Final)
        {
            Line(report, $"- **Took:** {Hours(elapsed)} in all; the drain {(drained is { } d ? $"{d.TotalSeconds:N0} s" : "**timed out**")}; every node stopped by itself at the end: {(stopped ? "yes" : "**no**")}");
        }

        Line(report, "");

        Line(report, "## Invariants");
        Line(report, "");
        Line(report, "| # | Invariant | Requirements | Result | Checked |");
        Line(report, "|---|---|---|---|---|");
        foreach (var check in checks)
        {
            Line(report, $"| {check.Number} | {check.Name} | {check.Requirements} | {(check.Passed ? "Held" : "**Violated**")} | {check.Summary} |");
        }

        foreach (var check in checks.Where(c => !c.Passed))
        {
            Line(report, "");
            Line(report, $"**{check.Number}. {check.Name}:**");
            foreach (var violation in check.Violations)
            {
                Line(report, $"- {violation}");
            }
        }

        WriteProgress(report, input.Progress, settings.Steady > 0);
        Line(report, "");
        Line(report, "## Workload");
        Line(report, "");
        Line(report, "| Inserts | Jobs |");
        Line(report, "|---|---|");
        foreach (var (path, count) in tracking.InsertedByPath.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            Line(report, $"| {path} | {count:N0} |");
        }

        Line(report, $"| unique (`stress_unique`) | {tracking.UniqueInserts:N0}, {tracking.UniqueSkipped:N0} skipped as duplicates |");
        Line(report, $"| rolled back on purpose, or failed before commit | {tracking.RolledBackCount:N0} |");
        Line(report, $"| failed, committed or not | {tracking.AmbiguousCount:N0} |");
        Line(report, "");
        Line(report, $"- **Cancels requested:** {tracking.Cancels:N0}. **Insert errors:** {tracking.InsertErrors.Count:N0}. **Waits for the backlog:** {tracking.BacklogWaits:N0}.");
        Notes(report, "First insert errors", tracking.InsertErrors);
        Line(report, "");

        Line(report, "## Faults");
        Line(report, "");
        Line(report, "| Fault | Count |");
        Line(report, "|---|---|");
        Line(report, $"| Node processes killed (`kill -9`) | {tracking.NodesKilled:N0}, {tracking.LeadersKilled:N0} of them the leader |");
        Line(report, $"| Database sessions killed | {tracking.SessionsKilled:N0} |");
        Line(report, $"| … of them, every session of one node at once | {tracking.NodeSessionKills:N0} times |");
        Line(report, $"| Server restarts | {tracking.Outages.Count:N0} |");
        Line(report, $"| Node starts that failed, and were retried | {tracking.StartFailures:N0} |");
        Line(report, $"| Faults that failed to run | {tracking.FaultErrors.Count:N0} |");
        Line(report, $"| The runner's samples that failed, after retries | {tracking.SampleErrors.Count:N0} |");
        Line(report, $"| The runner's checks that failed, and were tried again | {tracking.CheckErrors.Count:N0} |");
        Notes(report, "Faults that failed", tracking.FaultErrors);
        Notes(report, "Samples that failed", tracking.SampleErrors);
        Notes(report, "Checks that failed", tracking.CheckErrors);
        WriteRestarts(report, [.. tracking.Outages]);

        Line(report, "");
        Line(report, $"- **Errors the nodes logged:** {nodes.Sum(n => n.ErrorCount):N0}, across {nodes.Count:N0} node processes. Runs whose end couldn't be recorded: {nodes.Sum(n => n.LostRunEnds):N0}.");
        var errors = nodes.SelectMany(n => n.LastErrors.Select(e => $"{n.ClientId}: {e}")).Take(10).ToList();
        if (errors.Count > 0)
        {
            Line(report, "");
            Line(report, "<details><summary>Some of the nodes' errors</summary>");
            Line(report, "");
            foreach (var error in errors)
            {
                Line(report, $"- `{error.Replace('`', '\'')}`");
            }

            Line(report, "");
            Line(report, "</details>");
        }
    }

    /// <summary>
    /// The commit this suite, and KopiQueue with it, was built from: the SDK puts it in the assembly's version, and the
    /// project file adds <c>-dirty</c> if tracked files had changes that weren't committed.
    /// </summary>
    private static string Commit() =>
        typeof(Report).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+', 2) is [_, var commit]
            ? $"`{commit}`"
            : "unknown";

    /// <summary>
    /// The run's progress at each check, or for a long run at the first check of each hour, and the last: the jobs
    /// checked since the row before, and the rest as totals.
    /// </summary>
    private static void WriteProgress(StringBuilder report, IReadOnlyList<Progress> progress, bool steady)
    {
        if (progress.Count < 2)
        {
            return;
        }

        var rows = progress.Count <= 24
            ? progress
            : [.. progress.GroupBy(p => (int)p.Elapsed.TotalHours).Select(g => g.First()).Append(progress[^1]).Distinct()];
        Line(report, "");
        Line(report, "## Progress");
        Line(report, "");
        Line(report, $"| At | Jobs checked | Invariants violated | Nodes killed | Sessions killed | Restarts | Unfinished jobs |{(steady ? " A steady node's heap, working set |" : "")}");
        Line(report, $"|---|---|---|---|---|---|---|{(steady ? "---|" : "")}");
        var before = 0L;
        foreach (var row in rows)
        {
            var memory = row.Steady is { } m ? $" {m.Heap / (1024.0 * 1024):N0} MB, {m.WorkingSet / (1024.0 * 1024):N0} MB |" : " — |";
            Line(report, $"| {Hours(row.Elapsed)} | {row.JobsChecked - before:N0} | {row.Violated} | {row.NodesKilled:N0} | {row.SessionsKilled:N0} | {row.Restarts:N0} | {row.Backlog:N0} |{(steady ? memory : "")}");
            before = row.JobsChecked;
        }
    }

    /// <summary>Each restart, or for many, a summary by command and the ones that failed.</summary>
    private static void WriteRestarts(StringBuilder report, IReadOnlyList<Outage> outages)
    {
        if (outages.Count == 0)
        {
            return;
        }

        Line(report, "");
        if (outages.Count > ListedRestarts)
        {
            Line(report, "| Restarts | How many | Down for (least, median, most) | Failed |");
            Line(report, "|---|---|---|---|");
            foreach (var group in outages.GroupBy(o => o.Command))
            {
                var down = group.Where(o => o.UpAt is not null).Select(o => (o.UpAt!.Value - o.DownAt) / 1000.0).Order().ToList();
                var range = down.Count == 0 ? "—" : $"{down[0]:N1} s, {down[down.Count / 2]:N1} s, {down[^1]:N1} s";
                Line(report, $"| `{group.Key}` | {group.Count():N0} | {range} | {group.Count(o => o.UpAt is null):N0} |");
            }

            outages = [.. outages.Where(o => o.UpAt is null)];
            if (outages.Count == 0)
            {
                return;
            }

            Line(report, "");
        }

        Line(report, "| Restart | Command | Down at | Back after |");
        Line(report, "|---|---|---|---|");
        foreach (var outage in outages)
        {
            var back = outage.UpAt is { } up ? $"{(up - outage.DownAt) / 1000.0:N1} s" : $"**failed:** {outage.Error}";
            Line(report, $"| {outage.Number} | `{outage.Command}` | {DateTimeOffset.FromUnixTimeMilliseconds(outage.DownAt):HH:mm:ss} | {back} |");
        }
    }

    /// <summary>A time such as <c>72:00:00</c>: hours, minutes and seconds.</summary>
    private static string Hours(TimeSpan time) => FormattableString.Invariant($"{(int)time.TotalHours}:{time:mm\\:ss}");

    private static void Notes(StringBuilder report, string title, NoteList notes)
    {
        if (notes.Count == 0)
        {
            return;
        }

        Line(report, "");
        Line(report, $"<details><summary>{title}</summary>");
        Line(report, "");
        foreach (var note in notes.First)
        {
            Line(report, $"- `{note.Replace('`', '\'')}`");
        }

        Line(report, "");
        Line(report, "</details>");
    }

    private static void Line(StringBuilder report, string line) => report.Append(line).Append('\n');
}

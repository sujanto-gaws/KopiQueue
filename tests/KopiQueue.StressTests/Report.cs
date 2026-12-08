using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;

namespace KopiQueue.StressTests;

/// <summary>The run's Markdown report.</summary>
internal static class Report
{
    public static void Write(
        StringBuilder report, StressSettings settings, string version, StressDatabase db, Tracking tracking, IReadOnlyList<NodeProcess> nodes,
        IReadOnlyList<Check> checks, TimeSpan elapsed, TimeSpan? drained, bool stopped)
    {
        var passed = checks.All(c => c.Passed) && drained is not null && stopped;
        Line(report, $"# KopiQueue stress run: {(settings.Driver == StressDriver.Postgres ? "PostgreSQL" : "SQL Server")} — {(passed ? "passed" : "**FAILED**")}");
        Line(report, "");
        Line(report, $"- **Server:** {version}{(settings.Driver == StressDriver.SqlServer ? $"; READ_COMMITTED_SNAPSHOT {(settings.ReadCommittedSnapshot ? "on" : "off")}" : "")}");
        Line(report, $"- **Run:** {settings.Duration} of load and faults, {settings.Nodes} nodes, about {settings.Rate:N0} jobs/s, a fault every {settings.FaultEvery.TotalSeconds:N1} s on average, seed {settings.Seed}, run {db.RunId}");
        Line(report, $"- **Machine:** {Environment.ProcessorCount} logical processors, {RuntimeInformation.OSDescription}, .NET {Environment.Version}");
        Line(report, $"- **Took:** {elapsed:hh\\:mm\\:ss} in all; the drain {(drained is { } d ? $"{d.TotalSeconds:N0} s" : "**timed out**")}; every node stopped by itself at the end: {(stopped ? "yes" : "**no**")}");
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
        Notes(report, "Faults that failed", tracking.FaultErrors);
        Notes(report, "Samples that failed", tracking.SampleErrors);
        if (!tracking.Outages.IsEmpty)
        {
            Line(report, "");
            Line(report, "| Restart | Command | Down at | Back after |");
            Line(report, "|---|---|---|---|");
            foreach (var outage in tracking.Outages)
            {
                var back = outage.UpAt is { } up ? $"{(up - outage.DownAt) / 1000.0:N1} s" : $"**failed:** {outage.Error}";
                Line(report, $"| {outage.Number} | `{outage.Command}` | {DateTimeOffset.FromUnixTimeMilliseconds(outage.DownAt):HH:mm:ss} | {back} |");
            }
        }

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

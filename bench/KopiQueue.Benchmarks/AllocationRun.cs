using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Loggers;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.InProcess.Emit;

namespace KopiQueue.Benchmarks;

/// <summary>
/// The <c>alloc</c> command (NFR-PERF-05): <see cref="JobAllocationBenchmarks"/> under BenchmarkDotNet, in process,
/// after the same count taken directly. Needs no database.
/// </summary>
internal static class AllocationRun
{
    public static int Run(BenchSettings settings)
    {
        Report.Line("# KopiQueue allocation per job");
        Report.Line("");
        Report.Line($"- {Report.Machine()}; .NET {Environment.Version}; {(settings.Quick ? "quick run" : "full run")}");
        Report.Line("- A client works no-op jobs from a fake driver that hands out the same rows again and again, so no database client is counted. Target < 2 KB a job, excluding user args (NFR-PERF-05)");

        Report.Heading("Counted directly");
        Report.Line("Bytes allocated in the whole process (`GC.GetTotalAllocatedBytes`), per job, after a warm-up.\n");
        var jobs = settings.Quick ? 10_000 : 50_000;
        var rows = new List<IReadOnlyList<string>>();
        foreach (var maxWorkers in new[] { 100, 1_000 })
        {
            foreach (var welcome in new[] { false, true })
            {
                var bytes = AllocationHarness.MeasureAsync(maxWorkers, welcome, jobs).GetAwaiter().GetResult();
                rows.Add([Report.N(maxWorkers), welcome ? "60 bytes" : "small", Report.N(jobs), Report.N(bytes)]);
            }
        }

        Report.Table(["Workers", "Args", "Jobs", "Bytes a job"], rows);

        Report.Heading("What it allocates, sampled");
        Report.Line("The runtime reports the type of the allocation that crosses each 100 KB or so (`GCAllocationTick`), so each type's share of the samples estimates its share of the bytes. 100 workers, small args, over the same jobs as the count above.\n");
        using (var sampler = new AllocationSampler())
        {
            var perJob = AllocationHarness.MeasureAsync(100, welcomeArgs: false, jobs, sampler).GetAwaiter().GetResult();
            var samples = sampler.Samples;
            var total = samples.Sum(s => s.Count);
            Report.Table(
                ["Type", "Samples", "Share", "About, bytes a job"],
                samples.OrderByDescending(s => s.Count).Take(25).Select(s => (IReadOnlyList<string>)
                [
                    $"`{s.Type}`", Report.N(s.Count), $"{Report.N(100.0 * s.Count / total, 1)}%", Report.N(perJob * s.Count / total),
                ]));
        }

        Report.Heading("BenchmarkDotNet");
        var job = Job.Default.WithToolchain(InProcessEmitToolchain.Instance);
        if (settings.Quick)
        {
            job = job.WithWarmupCount(1).WithIterationCount(3);
        }

        var config = ManualConfig.CreateEmpty()
            .AddJob(job)
            .AddDiagnoser(MemoryDiagnoser.Default)
            .AddColumnProvider(DefaultColumnProviders.Instance)
            .AddLogger(new TextLogger(Console.Error))
            .WithOptions(ConfigOptions.DisableLogFile);
        var summary = BenchmarkRunner.Run<JobAllocationBenchmarks>(config);
        Report.Line($"BenchmarkDotNet {summary.HostEnvironmentInfo.BenchmarkDotNetVersion}, in process, `[MemoryDiagnoser]`. One operation is one job ({Report.N(JobAllocationBenchmarks.JobsPerOperation)} a call). The time is the client's pace with its fetch settings, not a cost.\n");
        Report.Table(
            ["Workers", "Args", "Bytes a job", "Time a job"],
            summary.Reports.Select(r => (IReadOnlyList<string>)
            [
                $"{r.BenchmarkCase.Parameters[nameof(JobAllocationBenchmarks.MaxWorkers)]}",
                $"{r.BenchmarkCase.Parameters[nameof(JobAllocationBenchmarks.Args)]}",
                r.GcStats.GetBytesAllocatedPerOperation(r.BenchmarkCase) is { } bytes ? Report.N(bytes) : "not measured",
                r.ResultStatistics is { } time ? $"{Report.N(time.Mean / 1_000, 1)} µs" : "not measured",
            ]));
        return summary.HasCriticalValidationErrors || summary.Reports.Any(r => !r.Success) ? 1 : 0;
    }

    /// <summary>BenchmarkDotNet's log, to a writer: its progress to standard error, so standard output stays the report.</summary>
    private sealed class TextLogger(TextWriter writer) : ILogger
    {
        public string Id => nameof(TextLogger);

        public int Priority => 0;

        public void Write(LogKind logKind, string text) => writer.Write(text);

        public void WriteLine() => writer.WriteLine();

        public void WriteLine(LogKind logKind, string text) => writer.WriteLine(text);

        public void Flush() => writer.Flush();
    }
}

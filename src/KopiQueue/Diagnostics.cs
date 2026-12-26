using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using KopiQueue.Drivers;
using KopiQueue.Execution;

namespace KopiQueue;

/// <summary>The names to collect KopiQueue's telemetry by.</summary>
public static class KopiQueueDiagnostics
{
    /// <summary>
    /// The name of the meter with KopiQueue's metrics, for example for OpenTelemetry's <c>AddMeter</c> or
    /// <c>dotnet-counters monitor --counters KopiQueue</c>.
    /// </summary>
    public const string MeterName = "KopiQueue";

    /// <summary>
    /// The name of the activity source with KopiQueue's spans, for example for OpenTelemetry's
    /// <c>AddSource</c>.
    /// </summary>
    public const string ActivitySourceName = "KopiQueue";

    /// <summary>The package version, without the commit that the build appends.</summary>
    internal static string? Version { get; } =
        typeof(KopiQueueDiagnostics).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+')[0];
}

/// <summary>One client's metrics (FR-OBS-03, design §10). Recording costs next to nothing while nobody collects them.</summary>
internal sealed class KopiMetrics
{
    private readonly KopiInstruments _instruments;
    private readonly string? _system;

    /// <param name="factory">Creates the meter, or <c>null</c> for the one the process shares.</param>
    /// <param name="databaseSystem">The <c>db.system.name</c> tag (<see cref="DriverCapabilities.DatabaseSystem"/>), or <c>null</c> for none.</param>
    public KopiMetrics(IMeterFactory? factory, string? databaseSystem)
    {
        _instruments = KopiInstruments.For(factory);
        _system = databaseSystem;
    }

    /// <summary>Counts the inserted jobs among <paramref name="results"/>; duplicates were not inserted.</summary>
    public void Inserted(IReadOnlyList<JobInsertResult> results)
    {
        if (_instruments.Inserted.Enabled)
        {
            Inserted(results.Where(r => !r.UniqueSkippedAsDuplicate).Select(r => (r.Job.Queue, r.Job.Kind)));
        }
    }

    /// <summary>Counts the jobs of a fast insert, which are all inserted.</summary>
    public void Inserted(IReadOnlyList<JobInsertParams> jobs)
    {
        if (_instruments.Inserted.Enabled)
        {
            Inserted(jobs.Select(j => (j.Queue, j.Kind)));
        }
    }

    /// <summary>Counts an attempt that is about to run, and how long its job waited.</summary>
    public void Started(JobRow job)
    {
        var tags = Tags(job.Queue, job.Kind);
        _instruments.Started.Add(1, tags);
        _instruments.QueueLatency.Record(JobStatistics.QueueWait(job).TotalSeconds, tags);
    }

    /// <summary>Counts a stored batch and its outcomes, by the rules of the events (<see cref="EventHub.EventKindFor"/>).</summary>
    public void Completed(IReadOnlyList<CompletedJob> completed)
    {
        var batch = default(TagList);
        AddSystem(ref batch);
        _instruments.BatchSize.Record(completed.Count, batch);

        foreach (var (completion, row) in completed)
        {
            if (row is null || EventHub.EventKindFor(completion, row) is not { } kind)
            {
                continue;
            }

            var (counter, outcome) = kind switch
            {
                KopiEventKind.JobCompleted => (_instruments.Completed, "completed"),
                KopiEventKind.JobFailed => (_instruments.Failed, "failed"),
                KopiEventKind.JobCancelled => (_instruments.Cancelled, "cancelled"),
                KopiEventKind.JobSnoozed => (_instruments.Snoozed, "snoozed"),
                _ => throw new UnreachableException($"{kind} is not a job's outcome."),
            };
            var tags = Tags(row.Queue, row.Kind);
            counter.Add(1, tags);
            if (row.State == JobState.Discarded)
            {
                _instruments.Discarded.Add(1, tags);
            }

            tags.Add("outcome", outcome);
            _instruments.Duration.Record(completion.Duration.TotalSeconds, tags);
        }
    }

    /// <summary>Counts one try to write outcomes that failed. The completer tries again, so this is not an outcome lost.</summary>
    /// <param name="error">Why it failed.</param>
    /// <param name="kind">What the driver made of <paramref name="error"/>.</param>
    public void CompletionWriteFailed(Exception error, DriverErrorKind kind)
    {
        if (_instruments.CompletionWriteFailures.Enabled)
        {
            var tags = new TagList
            {
                { "error.type", error.GetType().FullName },
                { "error.class", kind switch { DriverErrorKind.Transient => "transient", DriverErrorKind.Data => "data", _ => "unknown" } },
            };
            AddSystem(ref tags);
            _instruments.CompletionWriteFailures.Add(1, tags);
        }
    }

    /// <summary>Counts outcomes that will not be stored, so that their jobs stay running until they are rescued.</summary>
    /// <param name="count">How many.</param>
    /// <param name="reason"><see cref="AbandonedRefused"/> or <see cref="AbandonedStopped"/>.</param>
    public void CompletionsAbandoned(int count, string reason)
    {
        var tags = new TagList { { "reason", reason } };
        AddSystem(ref tags);
        _instruments.CompletionsAbandoned.Add(count, tags);
    }

    /// <summary>Counts a batch of outcomes written in two halves, to find the one the database refuses.</summary>
    public void CompletionBatchSplit()
    {
        var tags = default(TagList);
        AddSystem(ref tags);
        _instruments.CompletionBatchSplits.Add(1, tags);
    }

    /// <summary>Records how long one batch of a leader's maintenance service took, failed batches included.</summary>
    public void MaintenanceRan(string service, TimeSpan duration)
    {
        var tags = new TagList { { "service", service } };
        AddSystem(ref tags);
        _instruments.MaintenanceDuration.Record(duration.TotalSeconds, tags);
    }

    /// <summary>The <c>reason</c> of an outcome the database refused while it took others.</summary>
    public const string AbandonedRefused = "refused";

    /// <summary>The <c>reason</c> of an outcome that a hard stop left unwritten.</summary>
    public const string AbandonedStopped = "stopped";

    /// <summary>Reports a working client's active workers, leadership and unstored outcomes until the result is disposed.</summary>
    public IDisposable Observe(
        Func<bool> isLeader,
        Func<IEnumerable<(string Queue, int Active)>> workers,
        Func<(int Pending, TimeSpan OldestAge)>? completions = null) =>
        _instruments.Observe(new ObservedClient(_system, isLeader, workers, completions ?? (static () => (0, TimeSpan.Zero))));

    private void Inserted(IEnumerable<(string Queue, string Kind)> jobs)
    {
        foreach (var group in jobs.GroupBy(j => j))
        {
            _instruments.Inserted.Add(group.Count(), Tags(group.Key.Queue, group.Key.Kind));
        }
    }

    private TagList Tags(string queue, string kind)
    {
        var tags = new TagList { { "queue", queue }, { "kind", kind } };
        AddSystem(ref tags);
        return tags;
    }

    private void AddSystem(ref TagList tags)
    {
        if (_system is not null)
        {
            tags.Add("db.system.name", _system);
        }
    }
}

/// <summary>A working client, as the observable instruments read it.</summary>
/// <param name="System">The client's <c>db.system.name</c>, if its driver names one.</param>
/// <param name="IsLeader">Whether it leads now.</param>
/// <param name="Workers">Each of its queues, with the jobs running now.</param>
/// <param name="Completions">The outcomes it has not stored yet, and how long the oldest has waited.</param>
internal sealed record ObservedClient(
    string? System,
    Func<bool> IsLeader,
    Func<IEnumerable<(string Queue, int Active)>> Workers,
    Func<(int Pending, TimeSpan OldestAge)> Completions);

/// <summary>
/// The instruments of one meter, shared by every client that uses it: a meter returns an existing counter or histogram
/// again, but would report a second observable instrument beside the first.
/// </summary>
internal sealed class KopiInstruments
{
    private static readonly Lock PerMeterLock = new();
    private static readonly ConditionalWeakTable<Meter, KopiInstruments> PerMeter = [];
    private static readonly Lazy<Meter> SharedMeter = new(() => new Meter(KopiQueueDiagnostics.MeterName, KopiQueueDiagnostics.Version));

    private readonly Lock _lock = new();
    private ObservedClient[] _clients = [];

    private KopiInstruments(Meter meter)
    {
        // Seconds: the default buckets of OpenTelemetry suit milliseconds.
        var seconds = new InstrumentAdvice<double>
        {
            HistogramBucketBoundaries = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600],
        };
        Inserted = meter.CreateCounter<long>("kopi.jobs.inserted", "{job}", "Jobs inserted; in a caller's transaction, whether or not it commits later.");
        Started = meter.CreateCounter<long>("kopi.jobs.started", "{attempt}", "Attempts started.");
        Completed = meter.CreateCounter<long>("kopi.jobs.completed", "{job}", "Jobs completed.");
        Failed = meter.CreateCounter<long>("kopi.jobs.failed", "{attempt}", "Attempts that failed, the last one included.");
        Cancelled = meter.CreateCounter<long>("kopi.jobs.cancelled", "{job}", "Jobs cancelled during an attempt.");
        Snoozed = meter.CreateCounter<long>("kopi.jobs.snoozed", "{attempt}", "Attempts that snoozed their job.");
        Discarded = meter.CreateCounter<long>("kopi.jobs.discarded", "{job}", "Jobs whose last attempt failed; each also counts as failed.");
        Duration = meter.CreateHistogram("kopi.job.duration", "s", "How long an attempt ran.", tags: null, seconds);
        QueueLatency = meter.CreateHistogram("kopi.job.queue_latency", "s", "How long a job was due before an attempt started.", tags: null, seconds);
        BatchSize = meter.CreateHistogram(
            "kopi.completer.batch_size",
            "{job}",
            "Outcomes stored by one write.",
            tags: null,
            new InstrumentAdvice<int> { HistogramBucketBoundaries = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2000] });
        CompletionWriteFailures = meter.CreateCounter<long>(
            "kopi.completions.write_failures", "{write}", "Tries to write outcomes that failed. Each is tried again.");
        CompletionsAbandoned = meter.CreateCounter<long>(
            "kopi.completions.abandoned", "{job}", "Outcomes that will not be stored; their jobs stay running until they are rescued.");
        CompletionBatchSplits = meter.CreateCounter<long>(
            "kopi.completions.batch_splits", "{batch}", "Batches of outcomes written in two halves to find the one the database refuses.");
        MaintenanceDuration = meter.CreateHistogram(
            "kopi.maintenance.duration", "s", "How long one batch of a leader's maintenance service took.", tags: null, seconds);
        meter.CreateObservableUpDownCounter("kopi.completions.pending", ObservePending, "{job}", "Outcomes not stored yet.");
        meter.CreateObservableGauge("kopi.completions.oldest_age", ObserveOldestAge, "s", "How long the oldest outcome not stored yet has waited.");
        meter.CreateObservableUpDownCounter("kopi.workers.active", ObserveWorkers, "{job}", "Jobs running now.");
        meter.CreateObservableGauge("kopi.leader.is_leader", ObserveLeader, unit: null, "1 while a client in this process leads, otherwise 0.");
    }

    public Counter<long> Inserted { get; }

    public Counter<long> Started { get; }

    public Counter<long> Completed { get; }

    public Counter<long> Failed { get; }

    public Counter<long> Cancelled { get; }

    public Counter<long> Snoozed { get; }

    public Counter<long> Discarded { get; }

    public Histogram<double> Duration { get; }

    public Histogram<double> QueueLatency { get; }

    public Histogram<int> BatchSize { get; }

    public Counter<long> CompletionWriteFailures { get; }

    public Counter<long> CompletionsAbandoned { get; }

    public Counter<long> CompletionBatchSplits { get; }

    public Histogram<double> MaintenanceDuration { get; }

    /// <summary>The instruments of the meter <paramref name="factory"/> creates, or of the meter the process shares.</summary>
    public static KopiInstruments For(IMeterFactory? factory)
    {
        var meter = factory?.Create(new MeterOptions(KopiQueueDiagnostics.MeterName) { Version = KopiQueueDiagnostics.Version }) ?? SharedMeter.Value;
        lock (PerMeterLock) // not GetValue, which may create the observable instruments twice
        {
            if (!PerMeter.TryGetValue(meter, out var instruments))
            {
                instruments = new KopiInstruments(meter);
                PerMeter.Add(meter, instruments);
            }

            return instruments;
        }
    }

    public IDisposable Observe(ObservedClient client)
    {
        lock (_lock)
        {
            _clients = [.. _clients, client];
        }

        return new Observation(this, client);
    }

    private static KeyValuePair<string, object?>[] SystemTag(string? system) =>
        system is null ? [] : [new("db.system.name", system)];

    private void Remove(ObservedClient client)
    {
        lock (_lock)
        {
            _clients = [.. _clients.Where(c => !ReferenceEquals(c, client))];
        }
    }

    private IEnumerable<Measurement<long>> ObserveWorkers() =>
        from client in Volatile.Read(ref _clients)
        from worker in client.Workers()
        group worker.Active by (worker.Queue, client.System) into g
        select new Measurement<long>(g.Sum(), [new("queue", g.Key.Queue), .. SystemTag(g.Key.System)]);

    private IEnumerable<Measurement<long>> ObservePending() =>
        from client in Volatile.Read(ref _clients)
        group client.Completions().Pending by client.System into g
        select new Measurement<long>(g.Sum(), SystemTag(g.Key));

    private IEnumerable<Measurement<double>> ObserveOldestAge() =>
        from client in Volatile.Read(ref _clients)
        group client.Completions().OldestAge.TotalSeconds by client.System into g
        select new Measurement<double>(g.Max(), SystemTag(g.Key));

    private IEnumerable<Measurement<int>> ObserveLeader() =>
        from client in Volatile.Read(ref _clients)
        group client by client.System into g
        select new Measurement<int>(g.Any(c => c.IsLeader()) ? 1 : 0, SystemTag(g.Key));

    private sealed class Observation(KopiInstruments instruments, ObservedClient client) : IDisposable
    {
        public void Dispose() => instruments.Remove(client);
    }
}

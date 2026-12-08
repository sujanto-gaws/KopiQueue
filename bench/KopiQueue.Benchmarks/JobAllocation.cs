using System.Collections.Concurrent;
using System.Data.Common;
using BenchmarkDotNet.Attributes;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using Microsoft.Extensions.Logging;

namespace KopiQueue.Benchmarks;

/// <summary>
/// NFR-PERF-05: what KopiQueue allocates for each job it executes, at steady state. A client works no-op jobs from a
/// <see cref="RecyclingDriver"/>, which hands out the same rows again and again, so no database client and almost no
/// row building is counted.
/// </summary>
[MemoryDiagnoser]
#pragma warning disable CA1515 // BenchmarkDotNet needs the class public.
public class JobAllocationBenchmarks
#pragma warning restore CA1515
{
    public const int JobsPerOperation = 1_000;

    private AllocationHarness? _harness;

    /// <summary>The queue's workers: they set how many jobs each fetch takes, and so how far its cost is shared.</summary>
    [Params(100, 1_000)]
    public int MaxWorkers { get; set; }

    /// <summary>The args: a one-field record, or one of about 60 bytes with two strings, to show what args add.</summary>
    [Params("small", "60 bytes")]
    public string Args { get; set; } = "small";

    [GlobalSetup]
    public void Setup() => _harness = AllocationHarness.StartAsync(MaxWorkers, Args == "60 bytes").GetAwaiter().GetResult();

    [GlobalCleanup]
    public void Cleanup() => _harness!.DisposeAsync().AsTask().GetAwaiter().GetResult();

    /// <summary>One operation is one job: BenchmarkDotNet divides by <see cref="JobsPerOperation"/>.</summary>
    [Benchmark(OperationsPerInvoke = JobsPerOperation)]
    public Task WorkJobs() => _harness!.WorkAsync(JobsPerOperation);
}

/// <summary>A started client on a <see cref="RecyclingDriver"/>, with no-op workers that count what they work.</summary>
internal sealed class AllocationHarness : IAsyncDisposable
{
    private readonly WorkCounter _counter;
    private readonly KopiClient _client;

    private AllocationHarness(int maxWorkers, bool welcomeArgs)
    {
        _counter = new WorkCounter();
        var driver = new RecyclingDriver(
            welcomeArgs ? WelcomeArgs.Kind : NoOpArgs.Kind,
            welcomeArgs ? SqlServerBenchmarks.Args(1) : """{"n":1}""");
        _client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [RecyclingDriver.Queue] = new() { MaxWorkers = maxWorkers } },
            Workers = new WorkerRegistry().Add(new CountingNoOpWorker(_counter)).Add(new CountingWelcomeWorker(_counter)),
            ClientId = "bench_alloc",
        });
    }

    public static async Task<AllocationHarness> StartAsync(int maxWorkers, bool welcomeArgs)
    {
        var harness = new AllocationHarness(maxWorkers, welcomeArgs);
        await harness._client.StartAsync();
        return harness;
    }

    /// <summary>Returns when the workers have worked <paramref name="jobs"/> more jobs.</summary>
    public Task WorkAsync(int jobs) => _counter.WaitAsync(jobs);

    /// <summary>
    /// Bytes allocated in the whole process per job, over <paramref name="jobs"/> jobs after a warm-up: the same count
    /// as BenchmarkDotNet's, without it, to check that its count includes the client's threads.
    /// </summary>
    /// <param name="sampler">Sampled over the same jobs, if given.</param>
    public static async Task<double> MeasureAsync(int maxWorkers, bool welcomeArgs, int jobs, AllocationSampler? sampler = null)
    {
        await using var harness = await StartAsync(maxWorkers, welcomeArgs);
        await harness.WorkAsync(jobs / 2);
        sampler?.Start();
        var before = GC.GetTotalAllocatedBytes(precise: true);
        await harness.WorkAsync(jobs);
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - before;
        sampler?.Pause();
        return allocated / (double)jobs;
    }

    public async ValueTask DisposeAsync() => await _client.StopAsync();
}

/// <summary>Counts worked jobs, and completes a wait when a target is reached.</summary>
internal sealed class WorkCounter
{
    private long _worked;
    private long _target = long.MaxValue;
    private TaskCompletionSource? _reached;

    public void Add()
    {
        if (Interlocked.Increment(ref _worked) >= Volatile.Read(ref _target))
        {
            Volatile.Read(ref _reached)?.TrySetResult();
        }
    }

    public Task WaitAsync(int jobs)
    {
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _reached, reached);
        Volatile.Write(ref _target, Interlocked.Read(ref _worked) + jobs);
        if (Interlocked.Read(ref _worked) >= Volatile.Read(ref _target))
        {
            reached.TrySetResult();
        }

        return reached.Task;
    }
}

internal sealed class CountingNoOpWorker(WorkCounter counter) : Worker<NoOpArgs>
{
    public override Task WorkAsync(Job<NoOpArgs> job, CancellationToken cancellationToken)
    {
        counter.Add();
        return Task.CompletedTask;
    }
}

internal sealed class CountingWelcomeWorker(WorkCounter counter) : Worker<WelcomeArgs>
{
    public override Task WorkAsync(Job<WelcomeArgs> job, CancellationToken cancellationToken)
    {
        counter.Add();
        return Task.CompletedTask;
    }
}

/// <summary>
/// A database of <see cref="PoolSize"/> running jobs that never run out: a fetch takes rows from the front of a queue,
/// and a completion puts them at the back, as rows built once. A row comes round again only after the other
/// 19,000 or more, long after the client has finished with it. Its own allocations are the arrays it returns: about
/// 16 bytes a job. The client never wins the leader lease, so no maintenance runs.
/// </summary>
internal sealed class RecyclingDriver : IKopiDriver, IKopiExecutor
{
    public const string Queue = "alloc";
    private const int PoolSize = 20_000;

    private readonly JobRow[] _running = new JobRow[PoolSize];
    private readonly JobRow[] _completed = new JobRow[PoolSize];
    private readonly ConcurrentQueue<int> _available = new();

    public RecyclingDriver(string kind, string argsJson)
    {
        var now = DateTimeOffset.UtcNow;
        for (var i = 0; i < PoolSize; i++)
        {
            _running[i] = Row(i + 1, JobState.Running, null);
            _completed[i] = Row(i + 1, JobState.Completed, now);
            _available.Enqueue(i);
        }

        JobRow Row(long id, JobState state, DateTimeOffset? finalizedAt) => new()
        {
            Id = id,
            Kind = kind,
            Queue = Queue,
            State = state,
            Priority = 1,
            ArgsJson = argsJson,
            MetadataJson = "{}",
            Tags = [],
            Attempt = 1,
            MaxAttempts = 25,
            AttemptedAt = now,
            AttemptedBy = ["bench_alloc"],
            CreatedAt = now,
            ScheduledAt = now,
            FinalizedAt = finalizedAt,
        };
    }

    public DriverCapabilities Capabilities { get; } = new() { ListenNotify = false, BulkCopy = false };

    public IKopiExecutor GetExecutor() => this;

    public IKopiExecutor GetExecutor(DbTransaction transaction) => throw new NotSupportedException();

    public KopiMigrator CreateMigrator(ILoggerFactory? loggerFactory = null) => throw new NotSupportedException();

    public IKopiListener? CreateListener() => null;

    public Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken)
    {
        var rows = new JobRow[Math.Min(parameters.Max, _available.Count)];
        var taken = 0;
        while (taken < rows.Length && _available.TryDequeue(out var index))
        {
            rows[taken++] = _running[index];
        }

        if (taken < rows.Length)
        {
            Array.Resize(ref rows, taken);
        }

        return Task.FromResult<IReadOnlyList<JobRow>>(rows);
    }

    public Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken)
    {
        var rows = new JobRow[jobs.Count];
        for (var i = 0; i < rows.Length; i++)
        {
            var index = (int)jobs[i].Id - 1;
            rows[i] = _completed[index];
            _available.Enqueue(index);
        }

        Array.Sort(rows, static (a, b) => a.Id.CompareTo(b.Id));
        return Task.FromResult<IReadOnlyList<JobRow>>(rows);
    }

    public Task<bool> LeaderAttemptElectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => Task.FromResult(false);

    public Task<bool> LeaderAttemptReelectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => Task.FromResult(false);

    public Task<bool> LeaderResignAsync(string leaderId, CancellationToken cancellationToken) => Task.FromResult(false);

    public Task<IReadOnlyList<QueueRow>> QueueCreateOrSetUpdatedAtManyAsync(IReadOnlyList<string> names, CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyList<QueueRow>>([]);

    public Task<IReadOnlyList<QueueRow>> QueueListAsync(QueueListQuery query, CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyList<QueueRow>>([]);

    public Task<IReadOnlyList<long>> JobListCancelAttemptedAsync(IReadOnlyList<long> ids, CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyList<long>>([]);

    public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) => throw Unused();

    public Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) => throw Unused();

    public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken) => throw Unused();

    public Task<JobRow?> JobStartAsync(JobStartParams parameters, CancellationToken cancellationToken) => throw Unused();

    public Task<IReadOnlyList<JobScheduleResult>> JobScheduleAsync(JobScheduleParams parameters, CancellationToken cancellationToken) => throw Unused();

    public Task<JobListStuckResult> JobListStuckAsync(JobListStuckParams parameters, CancellationToken cancellationToken) => throw Unused();

    public Task<IReadOnlyList<JobRow>> JobRescueManyAsync(IReadOnlyList<JobRescueParams> jobs, CancellationToken cancellationToken) => throw Unused();

    public Task<IReadOnlyList<long>> JobDeleteFinalizedAsync(JobDeleteFinalizedParams parameters, CancellationToken cancellationToken) => throw Unused();

    public Task<JobRow?> JobCancelAsync(long id, CancellationToken cancellationToken) => throw Unused();

    public Task<IReadOnlyList<JobRow>> JobListAsync(JobListQuery query, CancellationToken cancellationToken) => throw Unused();

    public Task<JobDeleteResult?> JobDeleteAsync(long id, CancellationToken cancellationToken) => throw Unused();

    public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyQuery query, CancellationToken cancellationToken) => throw Unused();

    public Task<JobRow?> JobRetryAsync(long id, CancellationToken cancellationToken) => throw Unused();

    public Task<IReadOnlyList<string>> QueueDeleteExpiredAsync(QueueDeleteExpiredParams parameters, CancellationToken cancellationToken) => throw Unused();

    public Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken) => throw Unused();

    public Task<bool> QueuePauseAsync(string name, CancellationToken cancellationToken) => throw Unused();

    public Task<bool> QueueResumeAsync(string name, CancellationToken cancellationToken) => throw Unused();

    public Task<QueueRow?> QueueUpdateAsync(QueueUpdateParams parameters, CancellationToken cancellationToken) => throw Unused();

    private static NotSupportedException Unused() => new("Not used by a client that works jobs and isn't the leader.");
}

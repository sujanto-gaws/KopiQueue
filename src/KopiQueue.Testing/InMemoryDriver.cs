using System.Data.Common;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using Microsoft.Extensions.Logging;

namespace KopiQueue.Testing;

/// <summary>
/// Jobs in memory, with the operations that <see cref="TestWorker{TArgs}"/> needs and the real drivers' rules (FR-TST-02).
/// Unique keys are ignored, and everything else throws <see cref="NotSupportedException"/>.
/// </summary>
internal sealed class InMemoryDriver(TimeProvider time) : IKopiDriver, IKopiExecutor
{
    private static long _lastId;

    private readonly Lock _lock = new();
    private readonly Dictionary<long, JobRow> _jobs = [];

    public DriverCapabilities Capabilities { get; } = new() { ListenNotify = false, BulkCopy = false };

    public IKopiExecutor GetExecutor() => this;

    public IKopiExecutor GetExecutor(DbTransaction transaction) => throw Unsupported();

    public KopiMigrator CreateMigrator(ILoggerFactory? loggerFactory = null) => throw Unsupported();

    public IKopiListener? CreateListener() => null;

    /// <summary>Adds a job as it is, such as one from an earlier attempt.</summary>
    public void Add(JobRow job)
    {
        lock (_lock)
        {
            _jobs[job.Id] = job;
        }
    }

    public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var now = time.GetUtcNow();
        var results = new JobInsertResult[jobs.Count];
        for (var i = 0; i < results.Length; i++)
        {
            var job = jobs[i];
            var row = new JobRow
            {
                Id = Interlocked.Increment(ref _lastId), // different in every store, so that workers can tell jobs apart
                Kind = job.Kind,
                Queue = job.Queue,
                State = job.State,
                Priority = job.Priority,
                ArgsJson = job.ArgsJson,
                MetadataJson = job.MetadataJson,
                Tags = [.. job.Tags],
                Attempt = 0,
                MaxAttempts = job.MaxAttempts,
                CreatedAt = now,
                ScheduledAt = job.ScheduledAt ?? now,
            };
            Add(row);
            results[i] = new JobInsertResult(row, UniqueSkippedAsDuplicate: false);
        }

        return Task.FromResult<IReadOnlyList<JobInsertResult>>(results);
    }

    public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            return Task.FromResult(_jobs.GetValueOrDefault(id));
        }
    }

    public Task<JobRow?> JobStartAsync(JobStartParams parameters, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (!_jobs.TryGetValue(parameters.Id, out var job) || job.State is not (JobState.Available or JobState.Scheduled))
            {
                return Task.FromResult<JobRow?>(null);
            }

            return Task.FromResult<JobRow?>(_jobs[job.Id] = Change(
                job,
                JobState.Running,
                attempt: job.Attempt + 1,
                attemptedAt: time.GetUtcNow(),
                attemptedBy: [.. job.AttemptedBy.Append(parameters.ClientId).TakeLast(parameters.MaxAttemptedBy)]));
        }
    }

    public Task<JobRow?> JobRetryAsync(long id, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (!_jobs.TryGetValue(id, out var job)
                || job.State is not (JobState.Scheduled or JobState.Retryable or JobState.Completed or JobState.Cancelled or JobState.Discarded))
            {
                return Task.FromResult(job);
            }

            var metadata = Metadata(job.MetadataJson);
            metadata.Remove("cancel_attempted_at");
            return Task.FromResult<JobRow?>(
                _jobs[id] = Change(job, JobState.Available, metadataJson: metadata.ToJsonString(), scheduledAt: time.GetUtcNow(), finalizedAt: null));
        }
    }

    public Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            var rows = new List<JobRow>(jobs.Count);
            foreach (var change in jobs.OrderBy(j => j.Id))
            {
                if (_jobs.TryGetValue(change.Id, out var job))
                {
                    rows.Add(_jobs[job.Id] = SetState(job, change));
                }
            }

            return Task.FromResult<IReadOnlyList<JobRow>>(rows);
        }
    }

    public Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobScheduleResult>> JobScheduleAsync(JobScheduleParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<JobListStuckResult> JobListStuckAsync(JobListStuckParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobRow>> JobRescueManyAsync(IReadOnlyList<JobRescueParams> jobs, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<long>> JobDeleteFinalizedAsync(JobDeleteFinalizedParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<JobRow?> JobCancelAsync(long id, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<long>> JobListCancelAttemptedAsync(IReadOnlyList<long> ids, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobRow>> JobListAsync(JobListQuery query, CancellationToken cancellationToken) => throw Unsupported();

    public Task<JobDeleteResult?> JobDeleteAsync(long id, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyQuery query, CancellationToken cancellationToken) => throw Unsupported();

    public Task<bool> LeaderAttemptElectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<bool> LeaderAttemptReelectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<bool> LeaderResignAsync(string leaderId, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<string>> QueueDeleteExpiredAsync(QueueDeleteExpiredParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<QueueRow>> QueueCreateOrSetUpdatedAtManyAsync(IReadOnlyList<string> names, CancellationToken cancellationToken) => throw Unsupported();

    public Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<QueueRow>> QueueListAsync(QueueListQuery query, CancellationToken cancellationToken) => throw Unsupported();

    public Task<bool> QueuePauseAsync(string name, CancellationToken cancellationToken) => throw Unsupported();

    public Task<bool> QueueResumeAsync(string name, CancellationToken cancellationToken) => throw Unsupported();

    public Task<QueueRow?> QueueUpdateAsync(QueueUpdateParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    private static NotSupportedException Unsupported() => new("The in-memory driver of KopiQueue.Testing does not support this operation.");

    private static JsonObject Metadata(string json) => JsonNode.Parse(json) as JsonObject ?? [];

    /// <summary>The rules of <see cref="IKopiExecutor.JobSetStateIfRunningManyAsync"/> for one job.</summary>
    private JobRow SetState(JobRow job, JobSetStateParams change)
    {
        var metadata = Metadata(job.MetadataJson);
        var cancelAttempted = metadata.ContainsKey("cancel_attempted_at");
        if (change.MetadataUpdates is { } updates)
        {
            foreach (var (key, value) in Metadata(updates))
            {
                metadata[key] = value?.DeepClone();
            }
        }

        var metadataJson = change.MetadataUpdates is null ? job.MetadataJson : metadata.ToJsonString();
        if (job.State != JobState.Running)
        {
            return Change(job, job.State, metadataJson: metadataJson, finalizedAt: job.FinalizedAt);
        }

        AttemptError[] errors = change.Error is null ? [.. job.Errors] : [.. job.Errors, change.Error];
        return cancelAttempted && change.State is JobState.Available or JobState.Retryable or JobState.Scheduled
            ? Change(job, JobState.Cancelled, metadataJson: metadataJson, errors: errors, finalizedAt: time.GetUtcNow())
            : Change(
                job,
                change.State,
                attempt: change.Attempt,
                metadataJson: metadataJson,
                errors: errors,
                scheduledAt: change.ScheduledAt,
                finalizedAt: change.FinalizedAt ?? job.FinalizedAt);
    }

    /// <summary>A copy of <paramref name="job"/> with a new state and finalisation time. <c>null</c> keeps any other value.</summary>
    private static JobRow Change(
        JobRow job,
        JobState state,
        int? attempt = null,
        DateTimeOffset? attemptedAt = null,
        IReadOnlyList<string>? attemptedBy = null,
        string? metadataJson = null,
        IReadOnlyList<AttemptError>? errors = null,
        DateTimeOffset? scheduledAt = null,
        DateTimeOffset? finalizedAt = null) => new()
        {
            Id = job.Id,
            Kind = job.Kind,
            Queue = job.Queue,
            State = state,
            Priority = job.Priority,
            ArgsJson = job.ArgsJson,
            MetadataJson = metadataJson ?? job.MetadataJson,
            Tags = job.Tags,
            Attempt = attempt ?? job.Attempt,
            MaxAttempts = job.MaxAttempts,
            AttemptedAt = attemptedAt ?? job.AttemptedAt,
            AttemptedBy = attemptedBy ?? job.AttemptedBy,
            Errors = errors ?? job.Errors,
            CreatedAt = job.CreatedAt,
            ScheduledAt = scheduledAt ?? job.ScheduledAt,
            FinalizedAt = finalizedAt,
        };
}

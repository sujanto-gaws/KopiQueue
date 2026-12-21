using System.Data.Common;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using Microsoft.Extensions.Logging;

namespace KopiQueue.Testing;

/// <summary>
/// Jobs in memory, with the operations that <see cref="TestWorker{TArgs}"/> (FR-TST-02) and <see cref="FakeKopiClient"/>
/// (FR-TST-03) need and the real drivers' rules. Everything else throws <see cref="NotSupportedException"/>.
/// </summary>
/// <remarks>
/// Transactions only label the jobs inserted in them. A commit or a rollback can't be seen here, so every job is visible at
/// once and stays.
/// </remarks>
internal sealed class InMemoryDriver : IKopiDriver, IKopiExecutor
{
    private static long _lastId;

    private readonly TimeProvider _time;
    private readonly DbTransaction? _transaction;
    private readonly Lock _lock;
    private readonly Dictionary<long, Entry> _jobs;

    public InMemoryDriver(TimeProvider time)
    {
        _time = time;
        _lock = new Lock();
        _jobs = [];
    }

    /// <summary>An executor on the jobs of <paramref name="driver"/> that inserts in <paramref name="transaction"/>.</summary>
    private InMemoryDriver(InMemoryDriver driver, DbTransaction transaction)
    {
        _time = driver._time;
        _transaction = transaction;
        _lock = driver._lock;
        _jobs = driver._jobs;
    }

    public DriverCapabilities Capabilities { get; } = new() { ListenNotify = false, BulkCopy = false };

    /// <summary>Every job as it is now, with the transaction it was inserted in, in the order they were inserted.</summary>
    public IReadOnlyList<FakeInsertedJob> Inserted
    {
        get
        {
            lock (_lock)
            {
                return [.. _jobs.Values.OrderBy(e => e.Job.Id).Select(e => new FakeInsertedJob(e.Job, e.Transaction))];
            }
        }
    }

    public IKopiExecutor GetExecutor() => this;

    public IKopiExecutor GetExecutor(DbTransaction transaction) => new InMemoryDriver(this, transaction);

    public KopiMigrator CreateMigrator(ILoggerFactory? loggerFactory = null) => throw Unsupported();

    public IKopiListener? CreateListener() => null;

    /// <summary>Adds a job as it is, such as one from an earlier attempt.</summary>
    public void Add(JobRow job)
    {
        lock (_lock)
        {
            _jobs[job.Id] = new Entry(job, Transaction: null, UniqueKey: null, UniqueStates: 0);
        }
    }

    public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var now = _time.GetUtcNow();
        var results = new JobInsertResult[jobs.Count];
        lock (_lock)
        {
            for (var i = 0; i < results.Length; i++)
            {
                results[i] = HolderOf(jobs[i].UniqueKey) is { } holder
                    ? new JobInsertResult(holder, UniqueSkippedAsDuplicate: true)
                    : new JobInsertResult(Insert(jobs[i], now), UniqueSkippedAsDuplicate: false);
            }
        }

        return Task.FromResult<IReadOnlyList<JobInsertResult>>(results);
    }

    /// <summary>As <see cref="JobInsertManyAsync"/>: the client has already refused unique jobs.</summary>
    public async Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
        (await JobInsertManyAsync(jobs, cancellationToken).ConfigureAwait(false)).Count;

    public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            return Task.FromResult(_jobs.GetValueOrDefault(id)?.Job);
        }
    }

    /// <summary>Only what the assertions read: the jobs of some kinds, by ascending ID.</summary>
    public Task<IReadOnlyList<JobRow>> JobListAsync(JobListQuery query, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (query is not
            {
                OrderBy: JobListOrderBy.Id,
                Descending: false,
                Filter: { Kinds: { } kinds, Ids: null, Queues: null, States: null, Priorities: null, MetadataContains: null },
            })
        {
            throw Unsupported();
        }

        lock (_lock)
        {
            return Task.FromResult<IReadOnlyList<JobRow>>(
                [.. _jobs.Values
                    .Select(e => e.Job)
                    .Where(j => kinds.Contains(j.Kind, StringComparer.Ordinal) && (query.After is null || j.Id > query.After.Id))
                    .OrderBy(j => j.Id)
                    .Take(query.Max)]);
        }
    }

    public Task<JobRow?> JobStartAsync(JobStartParams parameters, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (!_jobs.TryGetValue(parameters.Id, out var entry) || entry.Job is not { State: JobState.Available or JobState.Scheduled } job)
            {
                return Task.FromResult<JobRow?>(null);
            }

            return Task.FromResult<JobRow?>(Update(entry, Change(
                job,
                JobState.Running,
                attempt: job.Attempt + 1,
                attemptedAt: _time.GetUtcNow(),
                attemptedBy: [.. job.AttemptedBy.Append(parameters.ClientId).TakeLast(parameters.MaxAttemptedBy)])));
        }
    }

    public Task<JobRow?> JobRetryAsync(long id, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (!_jobs.TryGetValue(id, out var entry))
            {
                return Task.FromResult<JobRow?>(null);
            }

            var job = entry.Job;
            if (job.State is not (JobState.Scheduled or JobState.Retryable or JobState.Completed or JobState.Cancelled or JobState.Discarded))
            {
                return Task.FromResult<JobRow?>(job);
            }

            var metadata = Metadata(job.MetadataJson);
            metadata.Remove("cancel_attempted_at");
            return Task.FromResult<JobRow?>(
                Update(entry, Change(job, JobState.Available, metadataJson: metadata.ToJsonString(), scheduledAt: _time.GetUtcNow(), finalizedAt: null)));
        }
    }

    public Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            var rows = new List<JobRow>(jobs.Count);
            foreach (var change in jobs.OrderBy(j => j.Id))
            {
                if (_jobs.TryGetValue(change.Id, out var entry))
                {
                    rows.Add(Update(entry, SetState(entry.Job, change)));
                }
            }

            return Task.FromResult<IReadOnlyList<JobRow>>(rows);
        }
    }

    public Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobScheduleResult>> JobScheduleAsync(JobScheduleParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<JobListStuckResult> JobListStuckAsync(JobListStuckParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<JobRow>> JobRescueManyAsync(IReadOnlyList<JobRescueParams> jobs, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<long>> JobDeleteFinalizedAsync(JobDeleteFinalizedParams parameters, CancellationToken cancellationToken) => throw Unsupported();

    public Task<JobRow?> JobCancelAsync(long id, CancellationToken cancellationToken) => throw Unsupported();

    public Task<IReadOnlyList<long>> JobListCancelAttemptedAsync(IReadOnlyList<long> ids, CancellationToken cancellationToken) => throw Unsupported();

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

    /// <summary>The job that holds <paramref name="uniqueKey"/>: one with that key, in one of its own unique states (design §5.6).</summary>
    private JobRow? HolderOf(byte[]? uniqueKey) => uniqueKey is null
        ? null
        : _jobs.Values
            .FirstOrDefault(e => UniqueKeyComparer.Instance.Equals(e.UniqueKey, uniqueKey) && (e.UniqueStates & UniqueStates.Bit(e.Job.State)) != 0)
            ?.Job;

    private JobRow Insert(JobInsertParams job, DateTimeOffset now)
    {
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
        _jobs[row.Id] = new Entry(row, _transaction, job.UniqueKey, job.UniqueStates ?? 0);
        return row;
    }

    private JobRow Update(Entry entry, JobRow job)
    {
        _jobs[job.Id] = entry with { Job = job };
        return job;
    }

    /// <summary>The rules of <see cref="IKopiExecutor.JobSetStateIfRunningManyAsync"/> for one job.</summary>
    private JobRow SetState(JobRow job, JobSetStateParams change)
    {
        if (change.RanAttempt is { } ran && job.Attempt != ran)
        {
            return job; // a later attempt has started
        }

        if (change.RanAttemptedAt is { } ranAttemptedAt && job.AttemptedAt != ranAttemptedAt)
        {
            return job; // another run of the attempt has started: it snoozed or was interrupted, and was fetched again
        }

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
            ? Change(job, JobState.Cancelled, metadataJson: metadataJson, errors: errors, finalizedAt: _time.GetUtcNow())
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

    /// <summary>A job, the transaction it was inserted in, and its unique key and states, if it has them.</summary>
    private sealed record Entry(JobRow Job, DbTransaction? Transaction, byte[]? UniqueKey, byte UniqueStates);
}

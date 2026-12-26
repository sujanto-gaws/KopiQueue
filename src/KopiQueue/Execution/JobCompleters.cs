using System.Collections.Concurrent;
using System.Threading.Channels;
using KopiQueue.Drivers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KopiQueue.Execution;

/// <summary>How completions are written (design §5.3).</summary>
internal enum CompleterKind
{
    /// <summary>Collected and written in batches: the fewest writes. The default.</summary>
    Batch,

    /// <summary>Each written on its own, many at once.</summary>
    Async,

    /// <summary>Each written before <see cref="IJobCompleter.CompleteAsync"/> returns; mainly for tests.</summary>
    Inline,
}

/// <summary>A completion after it was written: the row as stored, or <c>null</c> if the job no longer exists.</summary>
/// <param name="Completion">What the executor reported.</param>
/// <param name="Row">
/// The row after the write. Its state differs from the completion's when the job was no longer running (rescued,
/// cancelled or deleted meanwhile) or was cancelled while it ran.
/// </param>
internal sealed record CompletedJob(JobCompletion Completion, JobRow? Row);

/// <summary>Settings shared by the completers.</summary>
internal sealed class JobCompleterOptions
{
    /// <summary>The most completions one batch writes. Default: 2,000, and never more than the driver's row limit.</summary>
    public int MaxBatchSize { get; init; } = 2_000;

    /// <summary>How long a batch waits for more completions after its first. Default: 50 ms.</summary>
    public TimeSpan FlushInterval { get; init; } = TimeSpan.FromMilliseconds(50);

    /// <summary>How many completions the batch completer holds before callers wait. Default: twice the batch size.</summary>
    public int? Capacity { get; init; }

    /// <summary>How many writes the async completer runs at once. Default: 100.</summary>
    public int MaxConcurrentWrites { get; init; } = 100;

    /// <summary>The first wait before a failed write is tried again; it doubles per failure. Default: 100 ms.</summary>
    public TimeSpan RetryMinDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>The longest wait between tries of a failed write. Default: 5 s.</summary>
    public TimeSpan RetryMaxDelay { get; init; } = TimeSpan.FromSeconds(5);
}

/// <summary>
/// Writes completions with <see cref="IKopiExecutor.JobSetStateIfRunningManyAsync"/> and reports them once written
/// (FR-EXE-06, NFR-REL-03): <c>onCompleted</c> sees a completion only after the database has committed it.
/// </summary>
/// <remarks>
/// <para>
/// A failed write is retried with backoff until it succeeds or the completer is stopped hard, so a database outage
/// holds completions back without losing them or crashing the host (NFR-REL-04). Jobs whose completions are abandoned
/// at a hard stop stay <c>running</c> and are rescued later (at-least-once). An outcome that the database refuses while
/// it takes others is found and given up, so that it holds no other outcome back; an error that the driver says will pass never gives one up (see <see cref="WriteAsync(IReadOnlyList{JobCompletion})"/>). An unexpected error does not end the batch
/// completer's loop: it is logged, and what was collected is kept and written after <see cref="JobCompleterOptions.RetryMinDelay"/> (#202).
/// </para>
/// <para>
/// Stop order (design §5.9 step 4): stop the producers first, so nothing new arrives; then <see cref="StopAsync"/>
/// writes what is pending, and abandons it if its token fires first.
/// </para>
/// </remarks>
internal abstract partial class JobCompleter : IJobCompleter, IStartStopService, IAsyncDisposable
{
    private readonly IKopiDriver _driver;
    private readonly Action<IReadOnlyList<CompletedJob>>? _onCompleted;
    private readonly CancellationTokenSource _abort = new();
    private readonly ILogger _logger;
    private readonly KopiMetrics? _metrics;
    private readonly ConcurrentDictionary<JobCompletion, byte> _tracked = new(ReferenceEqualityComparer.Instance);
    private int _failedWrites;
    private volatile Exception? _lastError;

    protected JobCompleter(
        IKopiDriver driver,
        JobCompleterOptions? options,
        Action<IReadOnlyList<CompletedJob>>? onCompleted,
        TimeProvider? timeProvider,
        ILogger? logger,
        KopiMetrics? metrics)
    {
        ArgumentNullException.ThrowIfNull(driver);
        _driver = driver;
        Options = options ?? new JobCompleterOptions();
        ArgumentOutOfRangeException.ThrowIfLessThan(Options.MaxBatchSize, 1, nameof(options));
        ArgumentOutOfRangeException.ThrowIfLessThan(Options.MaxConcurrentWrites, 1, nameof(options));
        _onCompleted = onCompleted;
        Time = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger.Instance;
        _metrics = metrics;
        MaxBatchSize = Math.Min(Options.MaxBatchSize, driver.Capabilities.MaxRowsPerStatement ?? int.MaxValue);
    }

    protected JobCompleterOptions Options { get; }

    protected TimeProvider Time { get; }

    protected int MaxBatchSize { get; }

    /// <summary>Cancelled by a hard stop: pending writes are abandoned.</summary>
    protected CancellationToken Abort => _abort.Token;

    /// <summary>How many outcomes were taken and are not yet stored, given up or abandoned.</summary>
    internal virtual int Pending => _tracked.Count;

    /// <summary>
    /// How long the oldest of them has waited since its attempt handed it over; zero when there is none. In normal work
    /// this is the flush interval plus one write. It grows for as long as the database takes no outcomes.
    /// </summary>
    internal TimeSpan OldestPendingAge =>
        Oldest is { CompletingTimestamp: not 0 } oldest ? Time.GetElapsedTime(oldest.CompletingTimestamp) : TimeSpan.Zero;

    /// <summary>The pending outcome that was handed over first, if any says when it was.</summary>
    protected virtual JobCompletion? Oldest
    {
        get
        {
            JobCompletion? oldest = null;
            foreach (var (completion, _) in _tracked)
            {
                if (completion.CompletingTimestamp != 0 && (oldest is null || completion.CompletingTimestamp < oldest.CompletingTimestamp))
                {
                    oldest = completion;
                }
            }

            return oldest;
        }
    }

    /// <summary>What is pending and whether writes fail, for the health check and the metrics. Uses no connection.</summary>
    internal CompleterHealth GetHealth() => new(Pending, OldestPendingAge, Volatile.Read(ref _failedWrites), _lastError);

    /// <summary>Counts <paramref name="completion"/> as pending until <see cref="Untrack"/>.</summary>
    protected void Track(JobCompletion completion) => _tracked.TryAdd(completion, 0);

    protected void Untrack(JobCompletion completion) => _tracked.TryRemove(completion, out _);

    /// <summary>Creates a completer of <paramref name="kind"/>.</summary>
    public static JobCompleter Create(
        CompleterKind kind,
        IKopiDriver driver,
        JobCompleterOptions? options = null,
        Action<IReadOnlyList<CompletedJob>>? onCompleted = null,
        TimeProvider? timeProvider = null,
        ILogger<JobCompleter>? logger = null,
        KopiMetrics? metrics = null) => kind switch
        {
            CompleterKind.Batch => new BatchJobCompleter(driver, options, onCompleted, timeProvider, logger, metrics),
            CompleterKind.Async => new AsyncJobCompleter(driver, options, onCompleted, timeProvider, logger, metrics),
            CompleterKind.Inline => new InlineJobCompleter(driver, options, onCompleted, timeProvider, logger, metrics),
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
        };

    public abstract ValueTask CompleteAsync(JobCompletion completion, CancellationToken cancellationToken);

    public virtual Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Writes what is pending; if <paramref name="cancellationToken"/> fires first, abandons it.</summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var steps = new StopSteps();
        if (!await steps.TryWithinAsync(() => DrainAsync().WaitAsync(cancellationToken), cancellationToken).ConfigureAwait(false)
            && cancellationToken.IsCancellationRequested)
        {
            await steps.TryAsync(_abort.CancelAsync).ConfigureAwait(false);
            await steps.TryAsync(DrainAsync).ConfigureAwait(false);
        }

        steps.ThrowIfFailed();
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await StopAsync(new CancellationToken(canceled: true)).ConfigureAwait(false);
        }
        finally
        {
            _abort.Dispose();
            DisposeCore();
        }
    }

    /// <summary>Stops taking completions and returns when everything taken was written or abandoned.</summary>
    protected abstract Task DrainAsync();

    protected virtual void DisposeCore()
    {
    }

    /// <summary>Logs and counts completions abandoned at a hard stop.</summary>
    protected void Abandoned(int count)
    {
        if (count > 0)
        {
            LogAbandoned(count);
            Measure(m => m.CompletionsAbandoned(count, KopiMetrics.AbandonedStopped));
        }
    }

    /// <summary>Records a metric. A metrics listener that throws must not stop the completer or undo a write.</summary>
    private void Measure(Action<KopiMetrics> record)
    {
        if (_metrics is null)
        {
            return;
        }

#pragma warning disable CA1031
        try
        {
            record(_metrics);
        }
        catch (Exception)
        {
        }
#pragma warning restore CA1031
    }

    /// <summary>Writes <paramref name="batch"/>, retrying with backoff until it succeeds or a hard stop abandons it.</summary>
    /// <remarks>
    /// <para>
    /// An outcome that the database refuses every time must not hold the others back for ever, and an outcome must not
    /// be given up over an error that passes. So each error is put to the driver (<see cref="IKopiDriver.ClassifyError"/>):
    /// </para>
    /// <list type="bullet">
    /// <item><see cref="DriverErrorKind.Transient"/> (a deadlock, a lock timeout, a full disk, an outage): the batch is
    /// tried again, whole, for as long as it takes. Nothing is split or given up.</item>
    /// <item><see cref="DriverErrorKind.Data"/>: something in the batch is refused. The batch is written in two halves at
    /// once, and so on down to the one outcome that is refused, which is given up (<see cref="GiveUpAsync"/>).</item>
    /// <item><see cref="DriverErrorKind.Unknown"/>: after every <see cref="ProbeAfterFailures"/> failures the completer
    /// asks whether the database takes outcomes at all (<see cref="TakesOutcomesAsync"/>). If it does not, this is an
    /// outage, and the batch is tried again as before. If it does, the batch is written in halves as above. The probe
    /// changes no row, so it cannot rule out an error that passes: one outcome on its own is given up only after
    /// <see cref="GiveUpAfterRefusals"/> such rounds in a row, with the retry delay between them.</item>
    /// </list>
    /// </remarks>
    /// <returns><c>true</c> if all of it was written.</returns>
    protected Task<bool> WriteAsync(IReadOnlyList<JobCompletion> batch) => WriteAsync(batch, suspect: false);

    /// <param name="batch">The completions to write.</param>
    /// <param name="suspect">Part of a batch that failed while the database took outcomes: it is probed at its first failure.</param>
    private async Task<bool> WriteAsync(IReadOnlyList<JobCompletion> batch, bool suspect)
    {
        var parameters = batch.Select(ToParams).ToArray();
        var delay = Options.RetryMinDelay;
        var refusals = 0;
        for (var failures = 1; ; failures++)
        {
            var (rows, error, kind) = await TryWriteAsync(parameters, failures, delay).ConfigureAwait(false);
            if (kind == DriverErrorKind.Transient)
            {
                refusals = 0;
            }
            else if (error is not null
                && (kind == DriverErrorKind.Data || ((suspect || failures % ProbeAfterFailures == 0) && await TakesOutcomesAsync().ConfigureAwait(false))))
            {
                if (kind != DriverErrorKind.Data)
                {
                    // Once more: the database may have come back between the failure and the probe.
                    (rows, error, kind) = await TryWriteAsync(parameters, failures, delay).ConfigureAwait(false);
                }

                if (error is not null && kind != DriverErrorKind.Transient)
                {
                    if (batch.Count > 1)
                    {
                        return await WriteHalvesAsync(batch, error).ConfigureAwait(false);
                    }

                    // From here the outcome is probed at every failure, so the rounds are a retry delay apart.
                    suspect = true;
                    refusals++;
                    if ((kind == DriverErrorKind.Data || refusals >= GiveUpAfterRefusals)
                        && await GiveUpAsync(batch[0], error).ConfigureAwait(false) is { } stored)
                    {
                        return stored;
                    }
                }
            }

            if (rows is not null)
            {
                // Outside the try: a stored batch must never be written again. By then its jobs could be running again, and
                // writing it would end those attempts with the old outcomes.
                Report(batch, rows);
                return true;
            }

            if (error is null || !await RetryDelay.WaitAsync(delay, Time, Abort).ConfigureAwait(false))
            {
                Abandoned(batch.Count);
                return false;
            }

            delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, Options.RetryMaxDelay.Ticks));
        }
    }

    /// <summary>
    /// How many rounds in a row one outcome must fail, with an error the driver cannot place, while the database takes
    /// outcomes, before it is given up. With the default delays the rounds span 1.5 s.
    /// </summary>
    internal const int GiveUpAfterRefusals = 5;

    /// <summary>The driver's word on <paramref name="error"/>; <see cref="DriverErrorKind.Unknown"/> for none, or if the driver throws.</summary>
    private DriverErrorKind Classify(Exception? error)
    {
        if (error is null)
        {
            return DriverErrorKind.Unknown;
        }

#pragma warning disable CA1031 // A driver that cannot classify an error must not stop the completer.
        try
        {
            return _driver.ClassifyError(error);
        }
        catch (Exception)
        {
            return DriverErrorKind.Unknown;
        }
#pragma warning restore CA1031
    }

    /// <summary>After how many failures in a row a write asks whether the database takes outcomes at all.</summary>
    internal const int ProbeAfterFailures = 3;

    /// <summary>The message stored in place of an error the database refuses.</summary>
    internal const string RefusedErrorMessage = "The attempt failed, but the database refused to store its error. The client's log has it (event 2205).";

    /// <summary>
    /// An outcome for no job: IDs start at 1, and no running job is on attempt 0. Writing it changes nothing, but it
    /// succeeds only if the database takes outcomes.
    /// </summary>
    private static readonly JobSetStateParams[] Probe =
        [new JobSetStateParams { Id = -1, State = JobState.Completed, RanAttempt = 0, FinalizedAt = DateTimeOffset.UnixEpoch }];

    /// <summary>Tries the write once.</summary>
    /// <returns>
    /// The rows when written; the error, and what the driver makes of it, when the write failed; neither when a hard stop ended it.
    /// </returns>
    private async Task<(IReadOnlyList<JobRow>? Rows, Exception? Error, DriverErrorKind Kind)> TryWriteAsync(
        JobSetStateParams[] parameters, int @try, TimeSpan delay)
    {
        try
        {
            var rows = await _driver.GetExecutor().JobSetStateIfRunningManyAsync(parameters, Abort).ConfigureAwait(false);
            Volatile.Write(ref _failedWrites, 0);
            _lastError = null;
            return (rows, null, DriverErrorKind.Unknown);
        }
        catch (Exception) when (Abort.IsCancellationRequested)
        {
            // A provider can report a command the stop cancelled as its own error (SqlClient: a SqlException), not a cancellation.
            return (null, null, DriverErrorKind.Unknown);
        }
#pragma warning disable CA1031 // A failed write (the database is down, say) is retried, never dropped or thrown at the executor.
        catch (Exception e)
#pragma warning restore CA1031
        {
            LogWriteFailed(e, parameters.Length, @try, delay);
            var kind = Classify(e);
            Interlocked.Increment(ref _failedWrites);
            _lastError = e;
            Measure(m => m.CompletionWriteFailed(e, kind));
            return (null, e, kind);
        }
    }

    /// <summary>Whether the database takes outcomes now: an outage, a failover to a read-only server and missing permissions all say no.</summary>
    private async Task<bool> TakesOutcomesAsync()
    {
        try
        {
            await _driver.GetExecutor().JobSetStateIfRunningManyAsync(Probe, Abort).ConfigureAwait(false);
            return true;
        }
#pragma warning disable CA1031 // Any failure means no.
        catch (Exception)
#pragma warning restore CA1031
        {
            return false;
        }
    }

    /// <summary>Writes each half of a batch that the database refuses as a whole, so that only what it refuses is held back.</summary>
    private async Task<bool> WriteHalvesAsync(IReadOnlyList<JobCompletion> batch, Exception error)
    {
        LogSplit(error, batch.Count);
        Measure(m => m.CompletionBatchSplit());
        var half = batch.Count / 2;
        var first = await WriteAsync([.. batch.Take(half)], suspect: true).ConfigureAwait(false);
        var second = await WriteAsync([.. batch.Skip(half)], suspect: true).ConfigureAwait(false);
        return first && second;
    }

    /// <summary>
    /// Ends the tries for one outcome that the database refuses while it takes others. If it has an error, the outcome is
    /// tried once without the error's text, which is the part that comes from outside KopiQueue. Otherwise, or if that
    /// fails too, the outcome is given up: the job stays running until the rescuer takes it.
    /// </summary>
    /// <returns>
    /// <c>true</c> if the outcome was stored without its error's text; <c>false</c> if it was given up; <c>null</c> if
    /// that try failed with an error that passes or a hard stop ended it, so nothing is decided yet.
    /// </returns>
    private async Task<bool?> GiveUpAsync(JobCompletion completion, Exception error)
    {
        if (completion.Error is { } refused && refused.Error != RefusedErrorMessage)
        {
            var plain = completion with { Error = refused with { Error = RefusedErrorMessage, Trace = null } };
            var (rows, plainError, plainKind) = await TryWriteAsync([ToParams(plain)], 1, TimeSpan.Zero).ConfigureAwait(false);
            if (rows is not null)
            {
                LogErrorRefused(error, completion.Job.Id, completion.Job.Kind, refused.Error);
                Report([plain], rows);
                return true;
            }

            if (plainError is null || plainKind == DriverErrorKind.Transient)
            {
                return null;
            }
        }

        LogRefused(error, completion.Job.Id, completion.Job.Kind, completion.State);
        Measure(m => m.CompletionsAbandoned(1, KopiMetrics.AbandonedRefused));
        return false;
    }

    /// <summary>What <paramref name="c"/> stores.</summary>
    internal static JobSetStateParams ToParams(JobCompletion c) => new()
    {
        Id = c.Job.Id,
        State = c.State,
        Attempt = c.Attempt,
        RanAttempt = c.Job.Attempt,
        RanAttemptedAt = c.Job.AttemptedAt,
        Error = c.Error,
        FinalizedAt = c.FinalizedAt,
        MetadataUpdates = c.MetadataUpdates,
        ScheduledAt = c.ScheduledAt,
    };

    /// <summary>Reports a stored batch. Never throws: see <see cref="WriteAsync(IReadOnlyList{JobCompletion})"/>.</summary>
    private void Report(IReadOnlyList<JobCompletion> batch, IReadOnlyList<JobRow> rows)
    {
        if (_onCompleted is null)
        {
            return;
        }

#pragma warning disable CA1031 // A failing subscriber, or failing to log that, must not undo a write or stop the completer.
        try
        {
            var completed = new CompletedJob[batch.Count];
            if (InIdOrder(rows))
            {
                // As the drivers return them: found by binary search, with nothing allocated for the lookup.
                for (var i = 0; i < completed.Length; i++)
                {
                    completed[i] = new CompletedJob(batch[i], Find(rows, batch[i].Job.Id));
                }
            }
            else
            {
                var byId = rows.ToDictionary(r => r.Id);
                for (var i = 0; i < completed.Length; i++)
                {
                    completed[i] = new CompletedJob(batch[i], byId.GetValueOrDefault(batch[i].Job.Id));
                }
            }

            _onCompleted(completed);
        }
        catch (Exception e)
        {
            try
            {
                LogSubscriberFailed(e);
            }
            catch (Exception)
            {
            }
        }
#pragma warning restore CA1031
    }

    /// <summary>Whether <paramref name="rows"/> are in ascending ID order, as <see cref="IKopiExecutor.JobSetStateIfRunningManyAsync"/> returns them.</summary>
    private static bool InIdOrder(IReadOnlyList<JobRow> rows)
    {
        for (var i = 1; i < rows.Count; i++)
        {
            if (rows[i - 1].Id >= rows[i].Id)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>The row with ID <paramref name="id"/> in <paramref name="rows"/>, which are in ascending ID order, or <c>null</c>.</summary>
    private static JobRow? Find(IReadOnlyList<JobRow> rows, long id)
    {
        var (low, high) = (0, rows.Count - 1);
        while (low <= high)
        {
            var middle = low + ((high - low) / 2);
            var found = rows[middle].Id;
            if (found == id)
            {
                return rows[middle];
            }

            (low, high) = found < id ? (middle + 1, high) : (low, middle - 1);
        }

        return null;
    }

    [LoggerMessage(EventId = 2200, Level = LogLevel.Warning, Message = "Writing {Count} job completions failed (try {Try}); trying again in {Delay}")]
    private partial void LogWriteFailed(Exception exception, int count, int @try, TimeSpan delay);

    [LoggerMessage(EventId = 2201, Level = LogLevel.Warning, Message = "Abandoned {Count} job completions at a hard stop; the jobs stay running and will be rescued")]
    private partial void LogAbandoned(int count);

    [LoggerMessage(EventId = 2202, Level = LogLevel.Error, Message = "A job completion subscriber failed")]
    private partial void LogSubscriberFailed(Exception exception);

    [LoggerMessage(EventId = 2204, Level = LogLevel.Warning, Message = "The database takes outcomes but refuses a batch of {Count} job completions; writing it in two halves to find the one it refuses")]
    private partial void LogSplit(Exception exception, int count);

    [LoggerMessage(EventId = 2205, Level = LogLevel.Error, Message = "The database refused the error of job {JobId} ({Kind}); the job's outcome was stored with a note in its place. The error was: {Error}")]
    private partial void LogErrorRefused(Exception exception, long jobId, string kind, string error);

    [LoggerMessage(EventId = 2206, Level = LogLevel.Error, Message = "The database takes outcomes but refuses that of job {JobId} ({Kind}), which ended as {State}; it is given up, and the job stays running until it is rescued")]
    private partial void LogRefused(Exception exception, long jobId, string kind, JobState state);

    /// <summary>Logs an unexpected error in the batch completer's loop.</summary>
    [LoggerMessage(EventId = 2203, Level = LogLevel.Error, Message = "Storing job completions failed unexpectedly; the {Count} collected so far are kept, and writing is tried again in {Delay}")]
    protected partial void LogLoopFailed(Exception exception, int count, TimeSpan delay);
}

/// <summary>Writes each completion before returning (design §5.3, <c>Inline</c>).</summary>
internal sealed class InlineJobCompleter(
    IKopiDriver driver,
    JobCompleterOptions? options,
    Action<IReadOnlyList<CompletedJob>>? onCompleted,
    TimeProvider? timeProvider,
    ILogger? logger,
    KopiMetrics? metrics = null)
    : JobCompleter(driver, options, onCompleted, timeProvider, logger, metrics)
{
    public override async ValueTask CompleteAsync(JobCompletion completion, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completion);
        Track(completion);
        try
        {
            await WriteAsync([completion]).ConfigureAwait(false);
        }
        finally
        {
            Untrack(completion);
        }
    }

    /// <summary>Writes happen on the callers' tasks; the producers' stop waits for those.</summary>
    protected override Task DrainAsync() => Task.CompletedTask;
}

/// <summary>Writes each completion on its own, at most <see cref="JobCompleterOptions.MaxConcurrentWrites"/> at once (design §5.3, <c>Async</c>).</summary>
internal sealed class AsyncJobCompleter : JobCompleter
{
    private readonly SemaphoreSlim _slots;
    private readonly ConcurrentDictionary<Task, byte> _writes = new();

    public AsyncJobCompleter(
        IKopiDriver driver,
        JobCompleterOptions? options,
        Action<IReadOnlyList<CompletedJob>>? onCompleted,
        TimeProvider? timeProvider,
        ILogger? logger,
        KopiMetrics? metrics = null)
        : base(driver, options, onCompleted, timeProvider, logger, metrics) =>
        _slots = new SemaphoreSlim(Options.MaxConcurrentWrites, Options.MaxConcurrentWrites);

    /// <summary>Returns once the write has started; waits first while the most writes are running (back-pressure).</summary>
    public override async ValueTask CompleteAsync(JobCompletion completion, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completion);
        Track(completion); // from here: an outcome that waits for a slot is not stored either
        try
        {
            await _slots.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            Untrack(completion);
            throw;
        }

        var write = Task.Run(async () =>
        {
            try
            {
                await WriteAsync([completion]).ConfigureAwait(false);
            }
            finally
            {
                Untrack(completion);
                _slots.Release();
            }
        }, CancellationToken.None);
        _writes.TryAdd(write, 0);
        _ = write.ContinueWith(t => _writes.TryRemove(t, out _), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    protected override Task DrainAsync() => Task.WhenAll(_writes.Keys);

    protected override void DisposeCore() => _slots.Dispose();
}

/// <summary>
/// Collects completions and writes them in batches (design §5.3, <c>Batch</c>, the default): a batch is written when
/// it reaches <see cref="JobCompleterOptions.MaxBatchSize"/> or <see cref="JobCompleterOptions.FlushInterval"/> after
/// its first completion, whichever comes first. One batch is written at a time; while it is, the next one collects.
/// </summary>
internal sealed class BatchJobCompleter : JobCompleter
{
    private readonly Channel<JobCompletion> _channel;
    private readonly Lock _lock = new();
    private Task? _loop;
    private volatile int _inHand;
    private volatile JobCompletion? _oldestInHand;

    public BatchJobCompleter(
        IKopiDriver driver,
        JobCompleterOptions? options,
        Action<IReadOnlyList<CompletedJob>>? onCompleted,
        TimeProvider? timeProvider,
        ILogger? logger,
        KopiMetrics? metrics = null)
        : base(driver, options, onCompleted, timeProvider, logger, metrics)
    {
        var capacity = Options.Capacity ?? (2 * MaxBatchSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1, nameof(options));
        _channel = Channel.CreateBounded<JobCompletion>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    /// <summary>The completions that wait in the queue, and those of the batch that is collected or written now.</summary>
    internal override int Pending => _channel.Reader.Count + _inHand;

    /// <summary>The first of the batch in hand, or else the next in the queue: both are in the order they were taken.</summary>
    protected override JobCompletion? Oldest => _oldestInHand ?? (_channel.Reader.TryPeek(out var next) ? next : null);

    public override Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_loop is not null)
            {
                throw new InvalidOperationException("The completer was already started.");
            }

            _loop = Task.Run(RunAsync, CancellationToken.None);
        }

        return Task.CompletedTask;
    }

    /// <summary>Returns once the completion is queued; waits first while the queue is full (back-pressure, design §5.3).</summary>
    /// <exception cref="InvalidOperationException">The completer was stopped.</exception>
    public override async ValueTask CompleteAsync(JobCompletion completion, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completion);
        try
        {
            await _channel.Writer.WriteAsync(completion, cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException e)
        {
            throw new InvalidOperationException("The completer was stopped; the job stays running and will be rescued.", e);
        }
    }

    protected override Task DrainAsync()
    {
        _channel.Writer.TryComplete();
        lock (_lock)
        {
            return _loop ?? Task.CompletedTask;
        }
    }

    private async Task RunAsync()
    {
        var batch = new List<JobCompletion>(MaxBatchSize);
        while (true)
        {
            try
            {
                // What an unexpected error left is written as it is: collecting more could fail again before it is written.
                if (batch.Count == 0)
                {
                    if (!await WaitToReadAsync(Timeout.InfiniteTimeSpan).ConfigureAwait(false))
                    {
                        break;
                    }

                    await CollectAsync(batch).ConfigureAwait(false);
                }

                if (batch.Count > 0)
                {
                    InHand(batch);
                    await WriteAsync([.. batch]).ConfigureAwait(false);
                    batch.Clear();
                    InHand(batch);
                }
            }
#pragma warning disable CA1031 // Without this loop, no outcome would be stored any more.
            catch (Exception e)
#pragma warning restore CA1031
            {
                LogLoopFailed(e, batch.Count, Options.RetryMinDelay);
                if (!await RetryDelay.WaitAsync(Options.RetryMinDelay, Time, Abort).ConfigureAwait(false))
                {
                    break;
                }
            }
        }

        Abandoned(batch.Count + _channel.Reader.Count);
        batch.Clear();
        InHand(batch);
    }

    /// <summary>Publishes what the loop holds, for <see cref="Pending"/> and <see cref="Oldest"/>.</summary>
    private void InHand(List<JobCompletion> batch)
    {
        _oldestInHand = batch.Count > 0 ? batch[0] : null;
        _inHand = batch.Count;
    }

    /// <summary>Collects completions until the batch is full or the flush interval has passed, by a clock that never goes back.</summary>
    private async Task CollectAsync(List<JobCompletion> batch)
    {
        var started = Time.GetTimestamp();
        while (true)
        {
            while (batch.Count < MaxBatchSize && _channel.Reader.TryRead(out var completion))
            {
                batch.Add(completion);
            }

            InHand(batch);

            var left = Options.FlushInterval - Time.GetElapsedTime(started);
            if (batch.Count >= MaxBatchSize || left <= TimeSpan.Zero || !await WaitToReadAsync(left).ConfigureAwait(false))
            {
                return;
            }
        }
    }

    /// <summary>Waits for a completion to read; <c>false</c> on timeout, when the channel is closed, or at a hard stop.</summary>
    private async Task<bool> WaitToReadAsync(TimeSpan timeout)
    {
        using var timer = timeout == Timeout.InfiniteTimeSpan ? new CancellationTokenSource() : new CancellationTokenSource(timeout, Time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(timer.Token, Abort);
        try
        {
            return await _channel.Reader.WaitToReadAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // A hard stop abandons what is still queued; a timeout flushes what was collected.
            return !Abort.IsCancellationRequested && _channel.Reader.Count > 0;
        }
    }
}

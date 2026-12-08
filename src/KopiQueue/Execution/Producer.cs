using System.Collections.Concurrent;
using System.Text.Json;
using KopiQueue.Drivers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KopiQueue.Execution;

/// <summary>Settings of one queue's <see cref="Producer"/> (design §5.1, §7).</summary>
internal sealed class ProducerOptions
{
    /// <summary>The queue.</summary>
    public required string Queue { get; init; }

    /// <summary>The most jobs of this queue that run at once on this client (FR-EXE-04).</summary>
    public required int MaxWorkers { get; init; }

    /// <summary>The client's ID, recorded in each fetched job's <c>attempted_by</c>.</summary>
    public required string ClientId { get; init; }

    /// <summary>The most jobs one fetch asks for. Default: 1,000.</summary>
    public int FetchBatchMax { get; init; } = 1_000;

    /// <summary>The least time between two fetches, which coalesces bursts of wake-ups. Default: 100 ms.</summary>
    public TimeSpan FetchCooldown { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>How long the producer waits for a wake-up before it fetches anyway (FR-EXE-03). Default: 1 s.</summary>
    public TimeSpan FetchPollInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>After a hard stop cancels the running jobs, how long to wait for them to unwind. Default: 5 s.</summary>
    public TimeSpan HardStopGrace { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Told the queue and whether it is now paused each time the queue pauses or resumes here. Must not block.</summary>
    public Action<string, bool>? PauseChanged { get; init; }
}

/// <summary>
/// Fetches one queue's jobs and runs them, never more than <see cref="ProducerOptions.MaxWorkers"/> at once (design
/// §3, §5.1; FR-EXE-01..04).
/// </summary>
/// <remarks>
/// <para>
/// The producer fetches when woken (an insert notification for its queue, a resync after the notifier reconnects, an
/// insert by its own client, a slot freed while work was waiting) or when the poll interval passes without a wake-up,
/// which is all it has in poll-only mode. Fetches are at least the cooldown apart. A fetch asks for the free slots,
/// capped at the batch size; a full batch means more work is likely, so the producer fetches again at once.
/// </para>
/// <para>
/// Each job runs through the run function on its own task, with a token that a hard stop cancels and a token of its own
/// that <see cref="CancelJob"/> cancels, for an external cancel (design §5.8). The slot stays
/// taken until the function returns, which for the executor is when the completer has accepted the outcome. The run
/// function must not throw; if it does, the error is logged and the slot freed.
/// </para>
/// <para>
/// A paused queue starts no new fetches; running jobs carry on, and a fetch in progress still starts the jobs it takes
/// (FR-QUE-03). It is paused while either its pause everywhere (the database's <c>paused_at</c>, applied by the
/// <see cref="QueueMaintainer"/>) or its local pause is set; clearing the last one fetches at once.
/// </para>
/// </remarks>
internal sealed partial class Producer : IStartStopService, IAsyncDisposable
{
    private readonly IKopiDriver _driver;
    private readonly ProducerOptions _options;
    private readonly Func<JobRow, CancellationToken, CancellationToken, Task> _runJob;
    private readonly Notifier? _notifier;
    private readonly LocalWaker? _localWaker;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly WakeSignal _wake = new();
    private readonly ConcurrentDictionary<long, RunningJob> _running = new();
    private readonly CancellationTokenSource _hardStop = new();

    /// <summary>Completes when the first hard stop has ended; <c>null</c> until one starts.</summary>
    private Task? _hardStopped;
    private readonly Lock _lock = new();

    // A fetch marks jobs running in the database before they are in _running, so a cancel can come in between. This lock
    // makes looking a job up and remembering its cancel one step, and so is adding it and looking for its cancel.
    private readonly Lock _cancelLock = new();
    private readonly HashSet<long> _earlyCancels = [];
    private readonly int _fetchMax;
    private bool _fetching; // under _cancelLock: from before a fetch is sent until its jobs have started
    private CancellationTokenSource? _stopFetching;
    private Task? _loop;
    private IDisposable[] _subscriptions = [];
    private int _waitingForSlot;
    private int _pausedEverywhere;
    private int _pausedLocally;
    private volatile FetchState _fetch = FetchState.Succeeded; // only the loop sets it

    /// <summary>A producer whose run function sees only the hard stop: an external cancel does not reach it.</summary>
    public Producer(
        IKopiDriver driver,
        ProducerOptions options,
        Func<JobRow, CancellationToken, Task> runJob,
        Notifier? notifier = null,
        LocalWaker? localWaker = null,
        TimeProvider? timeProvider = null,
        ILogger<Producer>? logger = null)
        : this(driver, options, Ignoring(runJob), notifier, localWaker, timeProvider, logger)
    {
    }

    /// <summary>
    /// A producer whose run function gets the hard-stop token and the job's own cancel token, which
    /// <see cref="CancelJob"/> cancels.
    /// </summary>
    public Producer(
        IKopiDriver driver,
        ProducerOptions options,
        Func<JobRow, CancellationToken, CancellationToken, Task> runJob,
        Notifier? notifier = null,
        LocalWaker? localWaker = null,
        TimeProvider? timeProvider = null,
        ILogger<Producer>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(driver);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(runJob);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.MaxWorkers, 1, nameof(options));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.FetchBatchMax, 1, nameof(options));
        _driver = driver;
        _options = options;
        _runJob = runJob;
        _notifier = notifier;
        _localWaker = localWaker;
        _time = timeProvider ?? TimeProvider.System;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        _fetchMax = Math.Min(options.FetchBatchMax, driver.Capabilities.MaxRowsPerStatement ?? int.MaxValue);
    }

    /// <summary>The queue.</summary>
    public string Queue => _options.Queue;

    /// <summary>How many jobs are running now.</summary>
    public int RunningCount => _running.Count;

    /// <summary>The IDs of the jobs running now.</summary>
    public IReadOnlyCollection<long> RunningJobIds => [.. _running.Keys];

    /// <summary>
    /// Cancels the token of running job <paramref name="jobId"/> only, for an external cancel (design §5.8). How the job
    /// ends is then up to its worker and the executor. If the job is not running here but a fetch is in progress, which
    /// may have taken it, the cancel applies if that fetch starts it. If a callback on the token throws, the error is
    /// logged, not thrown, because the token is cancelled and its other callbacks ran (#210).
    /// </summary>
    /// <returns><c>false</c> if the job is not running here yet, or any more.</returns>
    public bool CancelJob(long jobId)
    {
        RunningJob? running;
        lock (_cancelLock)
        {
            if (!_running.TryGetValue(jobId, out running))
            {
                if (_fetching)
                {
                    _earlyCancels.Add(jobId);
                }

                return false;
            }
        }

        try
        {
            if (!running.Cancellation.IsCancellationRequested)
            {
                LogCancelling(jobId, Queue);
                running.Cancellation.Cancel();
            }

            return true;
        }
        catch (ObjectDisposedException)
        {
            return false; // it finished meanwhile
        }
#pragma warning disable CA1031 // A worker's callback failed, but the token is cancelled and the other callbacks ran (#210).
        catch (Exception e)
#pragma warning restore CA1031
        {
            LogCancelCallbackFailed(e, jobId, Queue);
            return true;
        }
    }

    /// <summary>The producer's health now (FR-OBS-05). Meaningful between its start and its stop.</summary>
    public ProducerHealth GetHealth()
    {
        bool ended;
        lock (_lock)
        {
            ended = _loop is { IsCompleted: true };
        }

        var fetch = _fetch;
        return new ProducerHealth(
            Queue,
            RunningCount,
            _options.MaxWorkers,
            IsPaused,
            ended,
            fetch.Failures,
            fetch.Error,
            fetch.StartedAt is { } startedAt ? _time.GetElapsedTime(startedAt) : null);
    }

    /// <summary>Asks for a fetch as soon as the cooldown allows.</summary>
    public void Wake() => _wake.Set();

    /// <summary>Whether the queue is paused here, everywhere or locally, so nothing is fetched.</summary>
    public bool IsPaused => Volatile.Read(ref _pausedEverywhere) == 1 || Volatile.Read(ref _pausedLocally) == 1;

    /// <summary>
    /// Sets the queue's pause everywhere (<paramref name="locally"/> <c>false</c>) or its local pause. Fetching stops
    /// while either is set; when neither is any more, the producer fetches at once.
    /// </summary>
    public void SetPaused(bool paused, bool locally)
    {
        lock (_lock)
        {
            var was = IsPaused;
            if (locally)
            {
                Volatile.Write(ref _pausedLocally, paused ? 1 : 0);
            }
            else
            {
                Volatile.Write(ref _pausedEverywhere, paused ? 1 : 0);
            }

            if (was == IsPaused)
            {
                return;
            }

            if (was)
            {
                LogResumed(Queue);
                Wake();
            }
            else
            {
                LogPaused(Queue);
            }

            // Under the lock, so the events come in the order the pauses changed; publishing never waits.
            _options.PauseChanged?.Invoke(Queue, !was);
        }
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_loop is not null)
            {
                throw new InvalidOperationException($"The producer for queue '{Queue}' was already started.");
            }

            var subscriptions = new List<IDisposable>();
            if (_notifier is not null)
            {
                subscriptions.Add(_notifier.Subscribe(NotificationTopic.Insert, OnInsertNotification, Wake));
            }

            if (_localWaker is not null)
            {
                subscriptions.Add(_localWaker.Subscribe(Queue, Wake));
            }

            _subscriptions = [.. subscriptions];
            _stopFetching = new CancellationTokenSource();
            var stop = _stopFetching.Token;
            _wake.Set(); // Fetch at once: jobs may have been waiting while the client was down.
            _loop = Task.Run(() => RunAsync(stop), CancellationToken.None);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Stops fetching, then waits for the running jobs (a soft stop). If <paramref name="cancellationToken"/> fires first,
    /// cancels every running job's token (a hard stop) and waits at most <see cref="ProducerOptions.HardStopGrace"/> more.
    /// Jobs still running after that stay <c>running</c> in the database and are rescued later (design §5.9).
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var steps = new StopSteps();
        var stopped = await steps.TryWithinAsync(() => StopFetchingAsync().WaitAsync(cancellationToken), cancellationToken).ConfigureAwait(false);
        if ((!stopped && cancellationToken.IsCancellationRequested)
            || !await steps.TryWithinAsync(() => WaitForRunningAsync(cancellationToken), cancellationToken).ConfigureAwait(false))
        {
            await steps.TryAsync(HardStopAsync).ConfigureAwait(false);
        }

        steps.ThrowIfFailed();
    }

    /// <summary>
    /// Stops fetching and unsubscribes from wake-ups. A fetch in progress completes and its jobs start, since the
    /// database already marked them running; only <see cref="HardStopAsync"/> aborts it. Running jobs carry on.
    /// </summary>
    public async Task StopFetchingAsync()
    {
        var steps = new StopSteps();
        Task? loop;
        IDisposable[] subscriptions;
        lock (_lock)
        {
            (loop, subscriptions) = (_loop, _subscriptions);
            _subscriptions = [];
            steps.Try(() => _stopFetching?.Cancel());
        }

        foreach (var subscription in subscriptions)
        {
            steps.Try(subscription.Dispose);
        }

        if (loop is not null)
        {
            await steps.TryAsync(() => loop).ConfigureAwait(false);
        }

        steps.ThrowIfFailed();
    }

    /// <summary>Waits until no job is running.</summary>
    public Task WaitForRunningAsync(CancellationToken cancellationToken) =>
        Task.WhenAll(_running.Values.Select(r => r.Run.Unwrap())).WaitAsync(cancellationToken);

    /// <summary>
    /// Cancels every running job's token, then waits at most the grace period for them to finish. If a worker's
    /// cancellation callback throws, it still waits, and throws the callback's error afterwards. A later call only waits
    /// for the first one to end: the jobs have had their grace period, so it doesn't wait for them again, log again or
    /// throw the first call's errors again (#202).
    /// </summary>
    public async Task HardStopAsync()
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (Interlocked.CompareExchange(ref _hardStopped, first.Task, null) is { } earlier)
        {
            await earlier.ConfigureAwait(false); // never faults
            return;
        }

        try
        {
            await HardStopOnceAsync().ConfigureAwait(false);
        }
        finally
        {
            first.SetResult();
        }
    }

    private async Task HardStopOnceAsync()
    {
        var steps = new StopSteps();
        var count = _running.Count;
        if (count > 0)
        {
            steps.Try(() => LogHardStop(count, Queue));
        }

        lock (_lock)
        {
            steps.Try(() => _stopFetching?.Cancel());
        }

        await steps.TryAsync(_hardStop.CancelAsync).ConfigureAwait(false);

        // One timer for both waits, so a change of the clock cannot change the grace period. The loop first: a fetch the
        // hard stop aborted may still have started jobs.
        using (var grace = steps.StartLimit(_options.HardStopGrace, _time))
        {
            var loop = _loop ?? Task.CompletedTask;
            var ended = await steps.TryWithinAsync(() => loop.WaitAsync(grace.Token), grace.Token).ConfigureAwait(false);
            var finished = await steps.TryWithinAsync(() => WaitForRunningAsync(grace.Token), grace.Token).ConfigureAwait(false);
            if (!(ended && finished) && grace.IsCancellationRequested)
            {
                steps.Try(() => LogAbandoned(_running.Count, Queue));
            }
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
            _stopFetching?.Dispose();
            _hardStop.Dispose();
        }
    }

    /// <summary>Handles an insert notification: wakes the producer if it names this queue.</summary>
    internal void OnInsertNotification(string payload)
    {
        try
        {
            using var json = JsonDocument.Parse(payload);
            if (json.RootElement.ValueKind == JsonValueKind.Object
                && json.RootElement.TryGetProperty("queue", out var queue)
                && queue.ValueKind == JsonValueKind.String
                && queue.ValueEquals(Queue))
            {
                Wake();
            }
        }
        catch (JsonException)
        {
            LogBadNotification(Queue);
        }
    }

    /// <summary>
    /// Waits for a wake-up or the poll interval. If the client's clock can't start the timer, the error is logged and it waits
    /// for a wake-up again on the system's timers, for the poll interval or a minute, whichever is shorter. The loop then
    /// fetches as usual, so it neither goes round again without waiting nor stops fetching, and a wake-up still ends the
    /// wait (#212).
    /// </summary>
    /// <exception cref="OperationCanceledException"><paramref name="stop"/> was cancelled.</exception>
    private async Task WaitForWakeAsync(CancellationToken stop)
    {
        try
        {
            await _wake.WaitAsync(_options.FetchPollInterval, _time, stop).ConfigureAwait(false);
        }
        catch (Exception e) when (!stop.IsCancellationRequested)
        {
            var retry = RetryDelay.AtMostLongest(_options.FetchPollInterval);
            LogWaitFailed(e, Queue, retry);
            await _wake.WaitAsync(retry, TimeProvider.System, stop).ConfigureAwait(false);
        }
    }

    private async Task RunAsync(CancellationToken stop)
    {
        long? lastFetch = null; // a timestamp, so a change of the clock cannot stretch the cooldown
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await WaitForWakeAsync(stop).ConfigureAwait(false);
                if (IsPaused)
                {
                    // Look again after clearing, so a resume in between is not missed.
                    _wake.Clear();
                    if (IsPaused)
                    {
                        continue;
                    }
                }

                if (lastFetch is { } last && _options.FetchCooldown - _time.GetElapsedTime(last) is var cooldown && cooldown > TimeSpan.Zero)
                {
                    // On the system's timers if the clock can't start one, so the fetch isn't counted as failed (#212).
                    if (!await RetryDelay.WaitAsync(cooldown, _time, stop).ConfigureAwait(false) || IsPaused)
                    {
                        continue; // stopped, or paused during the cooldown: only a fetch already sent completes
                    }
                }

                var free = _options.MaxWorkers - _running.Count;
                if (free <= 0)
                {
                    // Ask to be woken when a slot frees, then look again: a slot freed in between is not missed.
                    Volatile.Write(ref _waitingForSlot, 1);
                    free = _options.MaxWorkers - _running.Count;
                    if (free <= 0)
                    {
                        continue;
                    }

                    Volatile.Write(ref _waitingForSlot, 0);
                }

                var limit = Math.Min(free, _fetchMax);
                lastFetch = _time.GetTimestamp();
                _wake.Clear(); // this fetch covers every wake-up so far

                if (await FetchAsync(limit).ConfigureAwait(false) >= limit)
                {
                    // A full batch: more is likely waiting. Fetch again after the cooldown, or when a slot frees up.
                    Wake();
                }
            }
            catch (Exception) when (stop.IsCancellationRequested || _hardStop.IsCancellationRequested)
            {
                // A provider can report a command the stop cancelled as its own error (SqlClient: a SqlException), not a cancellation.
                break;
            }
#pragma warning disable CA1031 // A failed fetch (for example the database is down) must not end the loop: poll again.
            catch (Exception e)
#pragma warning restore CA1031
            {
                _fetch = new FetchState(StartedAt: null, _fetch.Failures + 1, e);
                LogFetchFailed(e, Queue);
            }
        }
    }

    /// <summary>Fetches up to <paramref name="limit"/> jobs and starts them.</summary>
    /// <returns>How many jobs the fetch took.</returns>
    private async Task<int> FetchAsync(int limit)
    {
        lock (_cancelLock)
        {
            _fetching = true;
        }

        try
        {
            _fetch = _fetch with { StartedAt = _time.GetTimestamp() };

            // Not the stop token: cancelling a fetch mid-statement could leave jobs marked running that never start.
            var jobs = await _driver.GetExecutor()
                .JobGetAvailableAsync(new JobGetAvailableParams { Queue = Queue, Max = limit, ClientId = _options.ClientId }, _hardStop.Token)
                .ConfigureAwait(false);
            _fetch = FetchState.Succeeded;
            foreach (var job in jobs)
            {
                Start(job);
            }

            return jobs.Count;
        }
        finally
        {
            lock (_cancelLock)
            {
                _fetching = false;
                _earlyCancels.Clear(); // for jobs this fetch did not take, so not for a later attempt
            }
        }
    }

    private void Start(JobRow job)
    {
        // Created unstarted and registered first, so a stop that looks at the running set always sees the real task. The
        // job is the task's state, so no closure is allocated, and the task is unwrapped only when a stop waits for it.
        var running = new RunningJob(this, job, new CancellationTokenSource());
        var run = running.Run;
        bool added;
        bool cancelled;
        lock (_cancelLock)
        {
            added = _running.TryAdd(job.Id, running);
            cancelled = _earlyCancels.Remove(job.Id);
        }

        if (!added)
        {
            // The database hands a job to one fetch at a time; seeing it twice means it was rescued while still running here.
            LogDuplicate(job.Id, Queue);
            running.Cancellation.Dispose();
            return;
        }

        if (cancelled)
        {
            CancelJob(job.Id); // before it starts, so the worker's token is cancelled from the beginning
        }

        run.Start(TaskScheduler.Default);
    }

    private async Task RunJobAsync(JobRow job, RunningJob running)
    {
        try
        {
            await _runJob(job, _hardStop.Token, running.Cancellation.Token).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // The executor handles every outcome; anything that escapes it is logged so the slot is not lost.
        catch (Exception e)
#pragma warning restore CA1031
        {
            LogRunFailed(e, job.Id, Queue);
        }
        finally
        {
            _running.TryRemove(job.Id, out _);
            running.Cancellation.Dispose();
            if (Interlocked.Exchange(ref _waitingForSlot, 0) == 1)
            {
                Wake();
            }
        }
    }

    [LoggerMessage(EventId = 2000, Level = LogLevel.Warning, Message = "Fetching jobs of queue {Queue} failed; trying again at the next poll")]
    private partial void LogFetchFailed(Exception exception, string queue);

    [LoggerMessage(EventId = 2001, Level = LogLevel.Error, Message = "Running job {JobId} of queue {Queue} failed outside the executor")]
    private partial void LogRunFailed(Exception exception, long jobId, string queue);

    [LoggerMessage(EventId = 2002, Level = LogLevel.Warning, Message = "Job {JobId} of queue {Queue} was fetched while it was still running here; skipped")]
    private partial void LogDuplicate(long jobId, string queue);

    [LoggerMessage(EventId = 2003, Level = LogLevel.Warning, Message = "Hard stop: cancelling {Count} running jobs of queue {Queue}")]
    private partial void LogHardStop(int count, string queue);

    [LoggerMessage(EventId = 2004, Level = LogLevel.Warning, Message = "{Count} jobs of queue {Queue} did not stop within the grace period; they stay running and will be rescued")]
    private partial void LogAbandoned(int count, string queue);

    [LoggerMessage(EventId = 2005, Level = LogLevel.Debug, Message = "Ignored an insert notification for queue {Queue} that is not valid JSON")]
    private partial void LogBadNotification(string queue);

    [LoggerMessage(EventId = 2006, Level = LogLevel.Information, Message = "Queue {Queue} is paused here; running jobs carry on")]
    private partial void LogPaused(string queue);

    [LoggerMessage(EventId = 2007, Level = LogLevel.Information, Message = "Queue {Queue} is resumed here")]
    private partial void LogResumed(string queue);

    private static Func<JobRow, CancellationToken, CancellationToken, Task> Ignoring(Func<JobRow, CancellationToken, Task> runJob)
    {
        ArgumentNullException.ThrowIfNull(runJob);
        return (job, hardStop, _) => runJob(job, hardStop);
    }

    [LoggerMessage(EventId = 2008, Level = LogLevel.Information, Message = "Job {JobId} of queue {Queue} was cancelled from outside; cancelling its token")]
    private partial void LogCancelling(long jobId, string queue);

    [LoggerMessage(EventId = 2009, Level = LogLevel.Error, Message = "Queue {Queue} failed while waiting for its next fetch, which now runs in {Delay}")]
    private partial void LogWaitFailed(Exception exception, string queue, TimeSpan delay);

    [LoggerMessage(EventId = 2010, Level = LogLevel.Error, Message = "A cancellation callback of job {JobId} of queue {Queue} failed; the job's token is cancelled all the same")]
    private partial void LogCancelCallbackFailed(Exception exception, long jobId, string queue);

    private sealed class RunningJob
    {
        public RunningJob(Producer producer, JobRow job, CancellationTokenSource cancellation)
        {
            Producer = producer;
            Job = job;
            Cancellation = cancellation;
            Run = new Task<Task>(static state => ((RunningJob)state!).RunAsync(), this);
        }

        public Producer Producer { get; }

        public JobRow Job { get; }

        /// <summary>Cancelled by an external cancel of this job only; the hard stop has its own token.</summary>
        public CancellationTokenSource Cancellation { get; }

        /// <summary>The job's run, created unstarted; its result is the run's own task.</summary>
        public Task<Task> Run { get; }

        private Task RunAsync() => Producer.RunJobAsync(Job, this);
    }

    /// <summary>How fetching goes, for the health checks.</summary>
    /// <param name="StartedAt">The timestamp at which the fetch in progress started, or <c>null</c> when there is none.</param>
    /// <param name="Failures">How many fetches have failed since the last one that succeeded.</param>
    /// <param name="Error">Why the last of them failed.</param>
    private sealed record FetchState(long? StartedAt, int Failures, Exception? Error)
    {
        public static readonly FetchState Succeeded = new(StartedAt: null, Failures: 0, Error: null);
    }
}

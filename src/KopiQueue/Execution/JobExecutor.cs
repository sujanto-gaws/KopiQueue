using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KopiQueue.Execution;

/// <summary>Settings of the <see cref="JobExecutor"/> (design §7).</summary>
internal sealed class JobExecutorOptions
{
    /// <summary>
    /// How long a job may run when its worker does not say (FR-EXE-05). Default: 1 minute.
    /// <see cref="Timeout.InfiniteTimeSpan"/> means no limit.
    /// </summary>
    public TimeSpan JobTimeout { get; init; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How often the leader's scheduler makes due jobs available (design §5.7). A job due again within this interval is
    /// made <see cref="JobState.Available"/> at once instead of waiting for the scheduler, as River does. Default: 5 s.
    /// </summary>
    public TimeSpan SchedulerInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>When a failed job runs again, unless its worker says (FR-ERR-02). Default: <see cref="DefaultRetryPolicy"/>.</summary>
    public IRetryPolicy? RetryPolicy { get; init; }

    /// <summary>The worker middleware, the first outermost (FR-EXE-09). Default: none.</summary>
    public IReadOnlyList<IWorkerMiddleware> Middleware { get; init; } = [];

    /// <summary>Hears about each failed attempt and may cancel the job instead (FR-ERR-05). Default: none.</summary>
    public IJobErrorHandler? ErrorHandler { get; init; }

    /// <summary>Whether a failed attempt records only its exception's type unless the error handler gives a text (NFR-SEC-03). Default: no.</summary>
    public bool RedactErrors { get; init; }
}

/// <summary>
/// Runs one fetched job and hands its outcome to the completer (design §5.2; FR-DEF-03, FR-EXE-05, FR-EXE-07,
/// FR-EXE-08). <see cref="ExecuteAsync(JobRow, CancellationToken, CancellationToken)"/> is the producer's run function.
/// </summary>
/// <remarks>
/// <para>
/// Each job gets a new DI scope, in which its worker is resolved (or created) after its args are deserialised. The
/// worker runs with a token that its timeout and the client's hard stop cancel. Returning means the job completed.
/// <see cref="JobControl.Cancel"/> cancels it for good and <see cref="JobControl.Snooze"/> reschedules it without using
/// an attempt. A cancellation caused by the client stopping interrupts the attempt: the job is made available again and
/// the attempt does not count. After an external cancel (<c>JobCancelAsync</c>, design §5.8) signals the job's cancel
/// token, a worker that throws anything, its token's <see cref="OperationCanceledException"/> included, cancels the job
/// for good with that exception as its error, whatever attempts are left; a worker that returns still completes it. Any
/// other exception, a timeout included, is an error: recorded in the job's
/// <c>errors</c> with its message and stack trace, and retried after the worker's <c>NextRetry</c> or the retry policy
/// until the job's attempts run out, when it is discarded. Nothing a worker does escapes to the host. These rules are River's
/// (v0.51.2 <c>jobexecutor.reportError</c>), so jobs move the same way whichever library works them.
/// </para>
/// <para>
/// A job whose kind has no worker on this client is an error like any other (DQ-3, as River): it is retried with
/// backoff, so during a rolling deploy a client that has the worker picks it up, and a kind no client knows is
/// discarded once its attempts run out.
/// </para>
/// </remarks>
internal sealed partial class JobExecutor
{
    private readonly WorkerRegistry _workers;
    private readonly IJobArgsSerializer _serializer;
    private readonly IJobCompleter _completer;
    private readonly IServiceProvider _services;
    private readonly IServiceScopeFactory? _scopes;
    private readonly JobExecutorOptions _options;
    private readonly TimeProvider _time;
    private readonly IRetryPolicy _retryPolicy;
    private readonly ILogger _logger;

    /// <summary>The longest wait a .NET timer takes, about 49.7 days.</summary>
    private static readonly TimeSpan LongestTimer = TimeSpan.FromMilliseconds(uint.MaxValue - 1L);
    private readonly KopiTracing _tracing;

    public JobExecutor(
        WorkerRegistry workers,
        IJobArgsSerializer serializer,
        IJobCompleter completer,
        IServiceProvider? services = null,
        JobExecutorOptions? options = null,
        TimeProvider? timeProvider = null,
        ILogger<JobExecutor>? logger = null,
        KopiTracing? tracing = null)
    {
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(completer);
        _options = options ?? new JobExecutorOptions();
        if (_options.JobTimeout <= TimeSpan.Zero && _options.JobTimeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(options), _options.JobTimeout, "The job timeout must be positive, or infinite.");
        }

        _workers = workers;
        _serializer = serializer;
        _completer = completer;
        _services = services ?? EmptyServiceProvider.Instance;
        _scopes = _services.GetService<IServiceScopeFactory>();
        _time = timeProvider ?? TimeProvider.System;
        _retryPolicy = _options.RetryPolicy ?? DefaultRetryPolicy.Instance;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        _tracing = tracing ?? KopiTracing.Default;
    }

    private enum OutcomeKind
    {
        Completed,
        Interrupted,
        Failed,
        Cancelled,
        Snoozed,
    }

    /// <summary>Runs <paramref name="job"/> without an external cancel; see <see cref="ExecuteAsync(JobRow, CancellationToken, CancellationToken)"/>.</summary>
    public Task ExecuteAsync(JobRow job, CancellationToken hardStop) => ExecuteAsync(job, hardStop, CancellationToken.None);

    /// <summary>
    /// Runs <paramref name="job"/> and returns once the completer has accepted its outcome. Never throws for anything
    /// the job does; only the completer's own failures escape.
    /// </summary>
    /// <param name="job">A job the producer fetched: running, with this attempt's number.</param>
    /// <param name="hardStop">Cancelled when the client stops hard; the worker's token is cancelled with it.</param>
    /// <param name="cancel">
    /// Cancelled when the job is cancelled from outside while it runs (design §5.8); the worker's token is cancelled with
    /// it, and a failure afterwards cancels the job instead of retrying it.
    /// </param>
    public async Task ExecuteAsync(JobRow job, CancellationToken hardStop, CancellationToken cancel)
    {
        ArgumentNullException.ThrowIfNull(job);
        using var span = _tracing.StartProcess(job);
        var startedAt = _time.GetUtcNow();
        var started = _time.GetTimestamp();
        var outcome = await RunAsync(job, startedAt, hardStop, cancel).ConfigureAwait(false);
        var duration = _time.GetElapsedTime(started);
        if (_options.RedactErrors && outcome is { Kind: OutcomeKind.Failed, Exception: { } failure, Error: { } failed })
        {
            // Before the handler: what it does not replace stays withheld, the trace included. It still sees the exception.
            outcome = outcome with { ErrorReplaced = true, Error = failed with { Error = KopiTracing.RedactedMessage(failure.GetType()), Trace = null } };
        }

        if (outcome.Kind == OutcomeKind.Failed && _options.ErrorHandler is { } handler)
        {
            outcome = await HandleErrorAsync(handler, job, outcome, hardStop).ConfigureAwait(false);
        }

        if (outcome.Error is { } error)
        {
            outcome = outcome with { Error = Limit(error) };
        }

        if (span is not null)
        {
            Describe(span, outcome);
        }

        var completion = Classify(job, outcome, duration, completing: _time.GetTimestamp());
        await _completer.CompleteAsync(completion, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>Puts the attempt's outcome on its span. Only a failure is an error: a cancel or a snooze is asked for.</summary>
    /// <remarks>
    /// When the error handler replaced the error's message or trace, or errors are redacted, the span gets what is stored
    /// and not the exception's own text: what is kept out of the job's errors is kept out of the trace too (NFR-SEC-03).
    /// </remarks>
    private void Describe(System.Diagnostics.Activity span, Outcome outcome)
    {
        span.SetTag("kopi.job.outcome", outcome.Kind switch
        {
            OutcomeKind.Completed => "completed",
            OutcomeKind.Interrupted => "interrupted",
            OutcomeKind.Failed => "failed",
            OutcomeKind.Cancelled => "cancelled",
            _ => "snoozed",
        });
        if (outcome is { Kind: OutcomeKind.Failed, Exception: { } exception })
        {
            if (outcome is { ErrorReplaced: true, Error: { } stored })
            {
                KopiTracing.Fail(span, exception.GetType(), stored.Error, stored.Trace);
            }
            else
            {
                _tracing.Fail(span, exception);
            }
        }
    }

    /// <summary>Cuts an error's message and trace to the most KopiQueue records (NFR-SEC-03).</summary>
    internal static AttemptError Limit(AttemptError error) =>
        error.Error.Length <= AttemptError.MaxErrorLength && (error.Trace is null || error.Trace.Length <= AttemptError.MaxTraceLength)
            ? error
            : error with { Error = Truncate(error.Error, AttemptError.MaxErrorLength), Trace = error.Trace is null ? null : Truncate(error.Trace, AttemptError.MaxTraceLength) };

    /// <summary>The start of <paramref name="text"/> and a marker, in at most <paramref name="max"/> characters; a surrogate pair is never split.</summary>
    internal static string Truncate(string text, int max)
    {
        const string Marker = " [truncated]";
        if (text.Length <= max)
        {
            return text;
        }

        var keep = max - Marker.Length;
        if (char.IsHighSurrogate(text[keep - 1]))
        {
            keep--;
        }

        return string.Concat(text.AsSpan(0, keep), Marker);
    }

    private static AttemptError Error(JobRow job, DateTimeOffset startedAt, Exception exception) =>
        new() { At = startedAt, Attempt = job.Attempt, Error = exception.Message, Trace = exception.ToString() };

    /// <summary>
    /// Asks the error handler about a failed attempt: it may cancel the job instead. A handler that throws keeps the
    /// outcome as it was.
    /// </summary>
    private async ValueTask<Outcome> HandleErrorAsync(IJobErrorHandler handler, JobRow job, Outcome outcome, CancellationToken hardStop)
    {
        JobErrorResult? result;
        try
        {
            result = await handler.HandleErrorAsync(new JobErrorContext(job, outcome.Exception!, outcome.Source), hardStop).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // A broken error handler must not lose the job: the usual outcome stands.
        catch (Exception e)
#pragma warning restore CA1031
        {
            LogErrorHandlerFailed(e, job.Id, job.Kind);
            return outcome;
        }

        if (result is null)
        {
            return outcome;
        }

        if ((result.Error is not null || result.Trace is not null) && outcome.Error is { } error)
        {
            outcome = outcome with
            {
                ErrorReplaced = true,
                Error = error with
                {
                    Error = result.Error ?? error.Error,
                    Trace = result.Trace is null ? error.Trace : result.Trace.Length == 0 ? null : result.Trace,
                },
            };
        }

        if (result.Cancel)
        {
            LogCancelledByErrorHandler(job.Id, job.Kind);
            return outcome with { Kind = OutcomeKind.Cancelled };
        }

        return outcome;
    }

    /// <summary>Runs the worker and says how the attempt ended.</summary>
    /// <remarks>A <see cref="ValueTask{TResult}"/>, as is <see cref="WorkAsync"/>: a worker that finishes at once then costs no task.</remarks>
    private async ValueTask<Outcome> RunAsync(JobRow job, DateTimeOffset startedAt, CancellationToken hardStop, CancellationToken cancel)
    {
        if (!_workers.TryGet(job.Kind, out var registration))
        {
            LogUnknownKind(job.Id, job.Kind);
            var message = $"No worker is registered for kind '{job.Kind}' on this client.";
            return Outcome.Failed(new AttemptError { At = startedAt, Attempt = job.Attempt, Error = message }, new KopiQueueConfigurationException(message), JobErrorSource.Setup);
        }

        var scope = _scopes?.CreateAsyncScope();
        try
        {
            IWorkUnit unit;
            try
            {
                unit = registration.CreateWorkUnit(job, _serializer, scope?.ServiceProvider ?? _services);
            }
#pragma warning disable CA1031 // Bad args or a worker that cannot be built fail this attempt, not the host (FR-EXE-08).
            catch (Exception e)
#pragma warning restore CA1031
            {
                return Outcome.Failed(Error(job, startedAt, e), e, JobErrorSource.Setup);
            }

            try
            {
                var context = _options.Middleware.Count == 0 ? null : new JobContext(job, unit.Args, registration.WorkerType, scope?.ServiceProvider ?? _services);
                var outcome = await WorkAsync(job, unit, context, startedAt, hardStop, cancel).ConfigureAwait(false);
                return outcome.Kind == OutcomeKind.Failed ? outcome with { RetryDelay = RetryDelay(job, unit) } : outcome;
            }
            finally
            {
                await DisposeAsync(unit, job, "worker").ConfigureAwait(false);
            }
        }
        finally
        {
            if (scope is { } s)
            {
                await DisposeAsync(s, job, "scope").ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Disposes the job's worker or its DI scope. An error is logged and goes no further: the attempt has ended, and its
    /// outcome stands. If the error escaped, no outcome would be stored, and the job would stay running until the rescuer
    /// took it for stuck and ran it again, or for good if it has no timeout.
    /// </summary>
    private async ValueTask DisposeAsync(IAsyncDisposable disposable, JobRow job, string what)
    {
#pragma warning disable CA1031 // Whatever a worker or a scoped service throws when disposed, the attempt's outcome is still stored.
        try
        {
            await disposable.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception e)
        {
            try
            {
                LogDisposeFailed(e, what, job.Id, job.Kind);
            }
            catch (Exception)
            {
                // A logger that throws must not lose the outcome either.
            }
        }
#pragma warning restore CA1031
    }

    /// <summary>Runs the worker, through the middleware when <paramref name="context"/> is set, and classifies how it ended.</summary>
    private async ValueTask<Outcome> WorkAsync(JobRow job, IWorkUnit unit, JobContext? context, DateTimeOffset startedAt, CancellationToken hardStop, CancellationToken cancel)
    {
        TimeSpan timeout;
        try
        {
            timeout = unit.Timeout() ?? _options.JobTimeout;
        }
#pragma warning disable CA1031 // A worker's Timeout override that throws fails the attempt (FR-EXE-08).
        catch (Exception e)
#pragma warning restore CA1031
        {
            return Outcome.Failed(Error(job, startedAt, e), e, JobErrorSource.Setup);
        }

        // A zero timeout means the client's; any negative one means no limit.
        if (timeout == TimeSpan.Zero)
        {
            timeout = _options.JobTimeout;
        }

        // One source for the worker's token, which the hard stop, the external cancel and the timeout all cancel: the
        // timeout's timer cancels it directly and says so, so the catch clauses below can tell the three apart.
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(hardStop, cancel);
        var timeoutState = timeout < TimeSpan.Zero ? null : new TimeoutState(this, linked, job);
        ITimer? timeoutTimer;
        try
        {
            timeoutTimer = timeoutState is null ? null : StartTimeout(timeout, timeoutState);
        }
        catch (ArgumentOutOfRangeException e)
        {
            // A worker's own timeout can't be checked at startup. If this escaped, the job would stay running until it's rescued,
            // which can't be before its timeout has passed (#202).
            var message = $"The job's timeout of {timeout} is too long: a timer can wait about 49.7 days at most. For no timeout, use Timeout.InfiniteTimeSpan.";
            var error = new AttemptError { At = startedAt, Attempt = job.Attempt, Error = message, Trace = e.ToString() };
            return Outcome.Failed(error, new KopiQueueConfigurationException(message, e), JobErrorSource.Setup);
        }

        using var timer = timeoutTimer; // stopped before the source is disposed
        try
        {
            // The middleware runs within the timeout, and what it throws is classified as the worker's would be.
            await (context is null
                ? unit.WorkAsync(linked.Token)
                : MiddlewarePipeline.RunAsync(
                    _options.Middleware, context, static (middleware, c, next, ct) => middleware.InvokeAsync(c, next, ct), unit.WorkAsync, linked.Token))
                .ConfigureAwait(false);
            return Outcome.Completed;
        }
        catch (Exception e) when (Find<JobCancelException>(e) is { } cancelled)
        {
            LogCancelled(job.Id, job.Kind, cancelled.Reason);
            return new Outcome(OutcomeKind.Cancelled, new AttemptError { At = startedAt, Attempt = job.Attempt, Error = cancelled.Reason });
        }
        catch (Exception e) when (Find<JobSnoozeException>(e) is { } snooze)
        {
            return new Outcome(OutcomeKind.Snoozed, RetryDelay: snooze.Delay);
        }
        catch (OperationCanceledException) when (hardStop.IsCancellationRequested)
        {
            // Even after an external cancel: the completer writes an interrupted job that was asked to cancel as cancelled.
            LogInterrupted(job.Id, job.Kind);
            return Outcome.Interrupted;
        }
#pragma warning disable CA1031 // After an external cancel, whatever the worker throws (a timeout too) cancels the job (design §5.8).
        catch (Exception e) when (cancel.IsCancellationRequested)
#pragma warning restore CA1031
        {
            // No error handler runs for a cancel, so with RedactErrors nothing could give this exception's text a safe form.
            LogCancelledExternally(job.Id, job.Kind);
            return new Outcome(OutcomeKind.Cancelled, _options.RedactErrors
                ? new AttemptError { At = startedAt, Attempt = job.Attempt, Error = KopiTracing.RedactedMessage(e.GetType()) }
                : Error(job, startedAt, e));
        }
        catch (OperationCanceledException e) when (timeoutState is { TimedOut: true })
        {
            LogTimedOut(job.Id, job.Kind, timeout);
            var message = $"The job did not finish within its timeout of {timeout}.";
            return Outcome.Failed(new AttemptError { At = startedAt, Attempt = job.Attempt, Error = message, Trace = e.ToString() }, new TimeoutException(message, e), JobErrorSource.Timeout);
        }
#pragma warning disable CA1031 // Whatever the worker throws fails the attempt, never the host (FR-EXE-08).
        catch (Exception e)
#pragma warning restore CA1031
        {
            return Outcome.Failed(Error(job, startedAt, e), e, JobErrorSource.Worker);
        }
    }

    /// <summary>
    /// Starts the timer that cancels the worker's token source in <paramref name="state"/> at the job's timeout. Not
    /// <c>new CancellationTokenSource(timeout, time)</c>: its own timer cancels it where nothing catches an error from one of
    /// the worker's callbacks, which on the system's timers ends the process. This one logs the error, and the attempt times
    /// out as usual (#211).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="timeout"/> is too long for a timer.</exception>
    private ITimer StartTimeout(TimeSpan timeout, TimeoutState state)
    {
        // As that constructor checks it, so a client's clock without the limit behaves as the system's.
        ArgumentOutOfRangeException.ThrowIfGreaterThan(timeout, LongestTimer, nameof(timeout));
        return _time.CreateTimer(static s => ((TimeoutState)s!).TimeOut(), state, timeout, Timeout.InfiniteTimeSpan);
    }

    private void TimeOut(TimeoutState state)
    {
        var (source, job) = (state.Source, state.Job);
        try
        {
            source.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The job ended meanwhile. A callback's errors come wrapped in an AggregateException, so they don't get here.
        }
#pragma warning disable CA1031 // A worker's callback failed, but the token is cancelled and the other callbacks ran (#211).
        catch (Exception e)
#pragma warning restore CA1031
        {
            LogTimeoutCallbackFailed(e, job.Id, job.Kind);
        }
    }

    /// <summary>The worker's retry delay, or <c>null</c> for the default; a <c>NextRetry</c> override that throws is ignored.</summary>
    private TimeSpan? RetryDelay(JobRow job, IWorkUnit unit)
    {
        try
        {
            return unit.NextRetry();
        }
#pragma warning disable CA1031 // Fall back to the default backoff rather than lose the outcome.
        catch (Exception e)
#pragma warning restore CA1031
        {
            LogNextRetryFailed(e, job.Id, job.Kind);
            return null;
        }
    }

    /// <summary>The outcome table of design §5.2, for a completion handed over at the timestamp <c>completing</c>.</summary>
    private JobCompletion Classify(JobRow job, Outcome outcome, TimeSpan duration, long completing)
    {
        var now = _time.GetUtcNow();
        if (outcome.Kind == OutcomeKind.Completed)
        {
            return new JobCompletion(job, JobState.Completed, now, null, null, duration, CompletingTimestamp: completing);
        }

        if (outcome.Kind == OutcomeKind.Interrupted)
        {
            // The client stopped: run it again soon, as if this attempt had not happened (River: JobSetStateInterrupted).
            return new JobCompletion(job, JobState.Available, null, now, null, duration, Attempt: Math.Max(job.Attempt - 1, 0), CompletingTimestamp: completing);
        }

        if (outcome.Kind == OutcomeKind.Snoozed)
        {
            // River: JobSetStateSnoozed(Available): the attempt does not count, and metadata.snoozes counts the snoozes.
            var delay = outcome.RetryDelay!.Value;
            var snoozes = NextSnoozeCount(job.MetadataJson);
            LogSnoozed(job.Id, job.Kind, delay, snoozes);
            return new JobCompletion(
                job,
                delay <= _options.SchedulerInterval ? JobState.Available : JobState.Scheduled,
                null,
                now + delay,
                null,
                duration,
                Attempt: Math.Max(job.Attempt - 1, 0),
                MetadataUpdates: new JsonObject { ["snoozes"] = snoozes }.ToJsonString(),
                CompletingTimestamp: completing);
        }

        var error = outcome.Error!;
        if (outcome.Kind == OutcomeKind.Cancelled)
        {
            return new JobCompletion(job, JobState.Cancelled, now, null, error, duration, CompletingTimestamp: completing);
        }

        if (job.Attempt >= job.MaxAttempts)
        {
            LogDiscarded(job.Id, job.Kind, job.Attempt, error.Error);
            return new JobCompletion(job, JobState.Discarded, now, null, error, duration, CompletingTimestamp: completing);
        }

        var retryAt = NextRetry(job, outcome.RetryDelay, now);
        LogRetrying(job.Id, job.Kind, job.Attempt, retryAt - now, error.Error);
        var state = retryAt - now <= _options.SchedulerInterval ? JobState.Available : JobState.Retryable;
        return new JobCompletion(job, state, null, retryAt, error, duration, CompletingTimestamp: completing);
    }

    /// <summary>
    /// The worker's delay, else the retry policy's time; a time in the past (a negative delay, or a policy that got it
    /// wrong) falls back to <see cref="DefaultRetryPolicy"/>, as in River.
    /// </summary>
    private DateTimeOffset NextRetry(JobRow job, TimeSpan? workerDelay, DateTimeOffset now) =>
        RetrySchedule.Next(
            job,
            workerDelay,
            _retryPolicy,
            now,
            e => LogRetryPolicyFailed(e, job.Id, job.Kind),
            () => LogRetryInThePast(job.Id, job.Kind));

    /// <summary>The job's <c>snoozes</c> metadata plus one, read leniently as River does; 1 when absent.</summary>
    internal static long NextSnoozeCount(string metadataJson)
    {
        try
        {
            using var document = JsonDocument.Parse(metadataJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("snoozes", out var snoozes))
            {
                return 1;
            }

            return snoozes.ValueKind switch
            {
                JsonValueKind.Number when snoozes.TryGetInt64(out var n) => n + 1,
                JsonValueKind.Number => (long)snoozes.GetDouble() + 1,
                JsonValueKind.String when long.TryParse(snoozes.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) => n + 1,
                _ => 1,
            };
        }
        catch (JsonException)
        {
            return 1;
        }
    }

    /// <summary>Finds a <typeparamref name="T"/> in <paramref name="exception"/> or the exceptions it wraps.</summary>
    private static T? Find<T>(Exception exception)
        where T : Exception
    {
        for (var e = exception; e is not null; e = e.InnerException)
        {
            if (e is T found)
            {
                return found;
            }

            if (e is AggregateException { InnerExceptions.Count: > 1 } aggregate)
            {
                return aggregate.InnerExceptions.Select(Find<T>).FirstOrDefault(f => f is not null);
            }
        }

        return null;
    }

    [LoggerMessage(EventId = 2100, Level = LogLevel.Warning, Message = "Job {JobId} has kind {Kind}, which has no worker on this client; it will be retried")]
    private partial void LogUnknownKind(long jobId, string kind);

    [LoggerMessage(EventId = 2101, Level = LogLevel.Warning, Message = "Job {JobId} ({Kind}) timed out after {Timeout}")]
    private partial void LogTimedOut(long jobId, string kind, TimeSpan timeout);

    [LoggerMessage(EventId = 2102, Level = LogLevel.Warning, Message = "Job {JobId} ({Kind}) attempt {Attempt} failed; retrying in {Delay}: {Error}")]
    private partial void LogRetrying(long jobId, string kind, int attempt, TimeSpan delay, string error);

    [LoggerMessage(EventId = 2103, Level = LogLevel.Error, Message = "Job {JobId} ({Kind}) attempt {Attempt} failed and no attempts are left; discarded: {Error}")]
    private partial void LogDiscarded(long jobId, string kind, int attempt, string error);

    [LoggerMessage(EventId = 2104, Level = LogLevel.Warning, Message = "The NextRetry override of job {JobId} ({Kind}) threw; using the default backoff")]
    private partial void LogNextRetryFailed(Exception exception, long jobId, string kind);

    [LoggerMessage(EventId = 2105, Level = LogLevel.Information, Message = "Job {JobId} ({Kind}) was interrupted by the client stopping; it will run again")]
    private partial void LogInterrupted(long jobId, string kind);

    [LoggerMessage(EventId = 2106, Level = LogLevel.Information, Message = "Job {JobId} ({Kind}) was cancelled by its worker: {Reason}")]
    private partial void LogCancelled(long jobId, string kind, string reason);

    [LoggerMessage(EventId = 2107, Level = LogLevel.Debug, Message = "Job {JobId} ({Kind}) was snoozed for {Delay} (snooze {Snoozes})")]
    private partial void LogSnoozed(long jobId, string kind, TimeSpan delay, long snoozes);

    [LoggerMessage(EventId = 2108, Level = LogLevel.Warning, Message = "The retry policy failed for job {JobId} ({Kind}); using the default policy")]
    private partial void LogRetryPolicyFailed(Exception exception, long jobId, string kind);

    [LoggerMessage(EventId = 2109, Level = LogLevel.Warning, Message = "The next retry of job {JobId} ({Kind}) was in the past; using the default policy")]
    private partial void LogRetryInThePast(long jobId, string kind);

    [LoggerMessage(EventId = 2110, Level = LogLevel.Information, Message = "Job {JobId} ({Kind}) stopped after it was cancelled from outside; cancelled")]
    private partial void LogCancelledExternally(long jobId, string kind);

    [LoggerMessage(EventId = 2111, Level = LogLevel.Warning, Message = "The error handler threw for job {JobId} ({Kind}); keeping the usual outcome")]
    private partial void LogErrorHandlerFailed(Exception exception, long jobId, string kind);

    [LoggerMessage(EventId = 2112, Level = LogLevel.Information, Message = "Job {JobId} ({Kind}) failed and the error handler cancelled it")]
    private partial void LogCancelledByErrorHandler(long jobId, string kind);

    [LoggerMessage(EventId = 2113, Level = LogLevel.Error, Message = "A cancellation callback of job {JobId} ({Kind}) failed at its timeout; the job times out all the same")]
    private partial void LogTimeoutCallbackFailed(Exception exception, long jobId, string kind);

    [LoggerMessage(EventId = 2114, Level = LogLevel.Error, Message = "Disposing the {What} of job {JobId} ({Kind}) failed; the attempt's outcome stands")]
    private partial void LogDisposeFailed(Exception exception, string what, long jobId, string kind);

    /// <summary>
    /// A job's timeout: what its timer needs, as the timer's state so that no closure is allocated, and whether it fired.
    /// </summary>
    private sealed class TimeoutState(JobExecutor executor, CancellationTokenSource source, JobRow job)
    {
        private volatile bool _timedOut;

        public CancellationTokenSource Source => source;

        public JobRow Job => job;

        /// <summary>Whether the timer fired: set before it cancels <see cref="Source"/>.</summary>
        public bool TimedOut => _timedOut;

        public void TimeOut()
        {
            _timedOut = true;
            executor.TimeOut(this);
        }
    }

    /// <summary>How an attempt ended, before classification.</summary>
    /// <remarks>A failure also carries its exception and where it happened, for the error handler.</remarks>
    private sealed record Outcome(
        OutcomeKind Kind, AttemptError? Error = null, TimeSpan? RetryDelay = null, Exception? Exception = null, JobErrorSource Source = JobErrorSource.Worker)
    {
        /// <summary>Whether the error's message or trace was replaced, by the error handler or by redaction, so that the exception's own text must not leave with the span.</summary>
        public bool ErrorReplaced { get; init; }

        public static readonly Outcome Completed = new(OutcomeKind.Completed);

        public static readonly Outcome Interrupted = new(OutcomeKind.Interrupted);

        public static Outcome Failed(AttemptError error, Exception exception, JobErrorSource source) =>
            new(OutcomeKind.Failed, error, Exception: exception, Source: source);
    }

    /// <summary>The services of a client created without DI: workers with public constructors still work.</summary>
    internal sealed class EmptyServiceProvider : IServiceProvider
    {
        public static readonly EmptyServiceProvider Instance = new();

        public object? GetService(Type serviceType) => null;
    }
}

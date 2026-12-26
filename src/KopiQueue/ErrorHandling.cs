namespace KopiQueue;

/// <summary>
/// Hears about every failed attempt, for telemetry or to change what happens next. Register it
/// with <see cref="KopiClientOptions.ErrorHandler"/> or <c>UseErrorHandler</c>.
/// </summary>
/// <remarks>
/// <para>
/// The handler runs once for each attempt that fails: the worker or its middleware threw, the job timed out, or the
/// attempt failed before its worker could run (<see cref="JobErrorContext.Source"/>). It does not run for a job that
/// completes, is cancelled or snoozed with <see cref="JobControl"/>, is cancelled from outside, or is interrupted by the
/// client stopping.
/// </para>
/// <para>
/// Returning <c>null</c> (or a result that changes nothing) keeps the usual outcome: retry after the worker's
/// <c>NextRetry</c> or the retry policy, or discard once the attempts run out. <see cref="JobErrorResult.Cancel"/>
/// cancels the job for good instead, with the error recorded. A handler that throws is logged and the usual outcome
/// stands, so a broken handler loses no job.
/// </para>
/// <para>
/// One instance serves every job of the client, concurrently, so it must be thread-safe. It runs after the job's DI
/// scope is disposed, and the job's slot stays taken until it returns, so it should be quick.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// public sealed class PermanentFailureHandler(ILogger&lt;PermanentFailureHandler&gt; logger) : IJobErrorHandler
/// {
///     public ValueTask&lt;JobErrorResult?&gt; HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
///     {
///         logger.LogWarning(context.Exception, "Job {JobId} ({Kind}) failed", context.Job.Id, context.Job.Kind);
///         return ValueTask.FromResult(context.Exception is ArgumentException ? new JobErrorResult { Cancel = true } : null);
///     }
/// }
/// </code>
/// </example>
public interface IJobErrorHandler
{
    /// <summary>Handles one failed attempt of <see cref="JobErrorContext.Job"/>.</summary>
    /// <param name="context">The job, what went wrong and where.</param>
    /// <param name="cancellationToken">Cancelled when the client stops hard.</param>
    /// <returns>How to change the outcome, or <c>null</c> to keep it.</returns>
    ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken);
}

/// <summary>Where a failed attempt went wrong (<see cref="JobErrorContext.Source"/>).</summary>
public enum JobErrorSource
{
    /// <summary>The worker, or a worker middleware, threw.</summary>
    Worker,

    /// <summary>The attempt did not finish within its timeout. The exception is a <see cref="TimeoutException"/>.</summary>
    Timeout,

    /// <summary>
    /// The attempt failed before its worker could run, outside the worker's own error handling: no worker is
    /// registered for the kind on this client (a <see cref="KopiQueueConfigurationException"/>), the args could not be
    /// deserialised, the worker could not be created, its <c>Timeout</c> override threw, or the job's timeout is too
    /// long for a timer (a <see cref="KopiQueueConfigurationException"/>).
    /// </summary>
    Setup,
}

/// <summary>One failed attempt, as an error handler sees it (<see cref="IJobErrorHandler"/>).</summary>
public sealed class JobErrorContext
{
    internal JobErrorContext(JobRow job, Exception exception, JobErrorSource source)
    {
        Job = job;
        Exception = exception;
        Source = source;
    }

    /// <summary>The job as fetched for this attempt: running, with <see cref="JobRow.Attempt"/> counting it.</summary>
    public JobRow Job { get; }

    /// <summary>
    /// What went wrong. Its message is the error recorded in the job's <c>errors</c>, and its <c>ToString()</c> the
    /// trace, unless the handler replaces them (<see cref="JobErrorResult.Error"/>, <see cref="JobErrorResult.Trace"/>).
    /// </summary>
    public Exception Exception { get; }

    /// <summary>Where it went wrong.</summary>
    public JobErrorSource Source { get; }

    /// <summary>Whether this was the job's last attempt, so that unless the handler cancels it, it is discarded.</summary>
    public bool IsLastAttempt => Job.Attempt >= Job.MaxAttempts;
}

/// <summary>How an error handler changes a failed attempt's outcome (<see cref="IJobErrorHandler"/>).</summary>
public sealed class JobErrorResult
{
    /// <summary>
    /// Cancel the job for good instead of retrying or discarding it. The attempt's error is recorded as usual. Default:
    /// <c>false</c>.
    /// </summary>
    public bool Cancel { get; init; }

    /// <summary>
    /// The error message to record in the job's <c>errors</c> instead of the exception's, for example with secrets
    /// removed (NFR-SEC-03). Default: <c>null</c>, which records the exception's message.
    /// </summary>
    /// <remarks>
    /// Whatever is recorded is cut to <see cref="AttemptError.MaxErrorLength"/> characters. The handler doesn't run for
    /// a cancel or snooze from a worker, or for an external cancel; their messages are recorded as they are, within the
    /// same limit. When this or <see cref="Trace"/> is set, the attempt's span reports what is recorded and not the
    /// exception's own message and stack trace.
    /// </remarks>
    public string? Error { get; init; }

    /// <summary>
    /// The stack trace to record in the job's <c>errors</c> instead of the exception's <c>ToString()</c>; an empty
    /// string records none (NFR-SEC-03). Default: <c>null</c>, which records the exception's.
    /// </summary>
    /// <remarks>Whatever is recorded is cut to <see cref="AttemptError.MaxTraceLength"/> characters.</remarks>
    public string? Trace { get; init; }
}

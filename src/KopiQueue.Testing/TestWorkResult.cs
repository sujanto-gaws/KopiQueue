namespace KopiQueue.Testing;

/// <summary>How an attempt run by <see cref="TestWorker{TArgs}"/> ended.</summary>
public enum TestWorkOutcome
{
    /// <summary>The worker returned.</summary>
    Completed,

    /// <summary>
    /// The attempt failed or timed out. The job will be retried, or is <see cref="JobState.Discarded"/> after its last
    /// attempt. <see cref="TestWorkResult.Exception"/> says why.
    /// </summary>
    Failed,

    /// <summary>The job was cancelled for good: by <see cref="JobControl.Cancel"/>, the error handler or an external cancel.</summary>
    Cancelled,

    /// <summary>The worker put the job off with <see cref="JobControl.Snooze"/>, which uses no attempt.</summary>
    Snoozed,

    /// <summary>
    /// The harness's cancellation token stopped the worker, as a client that stops hard would. The job is available again,
    /// and the attempt doesn't count.
    /// </summary>
    Interrupted,
}

/// <summary>What one attempt run by <see cref="TestWorker{TArgs}"/> did.</summary>
public sealed class TestWorkResult
{
    internal TestWorkResult(TestWorkOutcome outcome, JobRow job, Exception? exception)
    {
        Outcome = outcome;
        Job = job;
        Exception = exception;
    }

    /// <summary>How the attempt ended.</summary>
    public TestWorkOutcome Outcome { get; }

    /// <summary>
    /// The job after the attempt: as stored in the transaction, or as a database would have stored it. It has the state,
    /// the next attempt's time and the errors. Pass it to <c>WorkJobAsync</c> for the next attempt.
    /// </summary>
    public JobRow Job { get; }

    /// <summary>
    /// What failed the attempt: the worker's or a middleware's exception, a <see cref="TimeoutException"/>, or the reason
    /// that the worker could not be created or its args could not be read. It stays set when the error handler cancels the
    /// job. <c>null</c> when the attempt didn't fail, which includes a cancel that the worker or an external cancel caused:
    /// see the last of the job's <see cref="JobRow.Errors"/> for those.
    /// </summary>
    public Exception? Exception { get; }
}

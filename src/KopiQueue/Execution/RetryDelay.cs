namespace KopiQueue.Execution;

/// <summary>
/// The waits before a background loop tries again after an error (#202), and a wait that falls back to the system's timers
/// (#202, #212).
/// </summary>
internal static class RetryDelay
{
    /// <summary>The longest wait after an unexpected error, however long the loop's own interval is.</summary>
    public static readonly TimeSpan Longest = TimeSpan.FromMinutes(1);

    /// <summary>The usual wait, but at most <see cref="Longest"/>.</summary>
    public static TimeSpan AtMostLongest(TimeSpan usual) => usual < Longest ? usual : Longest;

    /// <summary>
    /// Waits for <paramref name="delay"/>, which must be short enough for a timer. If <paramref name="time"/> cannot start
    /// a timer, which may be the error itself, it uses the system's, so the loop neither ends nor retries in a tight loop.
    /// </summary>
    /// <returns><c>false</c> if <paramref name="cancellationToken"/> ended the wait.</returns>
    public static async Task<bool> WaitAsync(TimeSpan delay, TimeProvider time, CancellationToken cancellationToken)
    {
        Task wait;
        try
        {
            wait = Task.Delay(delay, time, cancellationToken);
        }
#pragma warning disable CA1031 // Any failure to start the timer: use the system's instead.
        catch (Exception)
#pragma warning restore CA1031
        {
            wait = Task.Delay(delay, cancellationToken);
        }

        await wait.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return !cancellationToken.IsCancellationRequested;
    }
}

using System.Runtime.ExceptionServices;

namespace KopiQueue.Execution;

/// <summary>
/// The steps of a stop (design §5.9, #202). A step that fails is remembered and the later ones still run;
/// <see cref="ThrowIfFailed"/> then throws what failed. Steps may run at the same time.
/// </summary>
/// <param name="onFailed">Told about each failed step, to log it. Its own errors are ignored.</param>
internal sealed class StopSteps(Action<Exception, string>? onFailed = null)
{
    private readonly Lock _lock = new();
    private readonly List<Exception> _errors = [];

    /// <summary>Runs a step that does not wait.</summary>
    /// <returns>Whether it succeeded.</returns>
    public bool Try(Action step, string name = "")
    {
        try
        {
            step();
            return true;
        }
#pragma warning disable CA1031 // Whatever a step throws, the later ones must run. ThrowIfFailed throws it.
        catch (Exception e)
#pragma warning restore CA1031
        {
            Add(e, name);
            return false;
        }
    }

    /// <summary>Runs a step.</summary>
    /// <returns>Whether it succeeded.</returns>
    public Task<bool> TryAsync(Func<Task> step, string name = "") => TryWithinAsync(step, CancellationToken.None, name);

    /// <summary>
    /// Runs a step that waits until <paramref name="limit"/> is cancelled at the latest: a cancellation then ends it, but
    /// is not an error.
    /// </summary>
    /// <returns>Whether it succeeded: <c>false</c> if it failed or reached its limit.</returns>
    public async Task<bool> TryWithinAsync(Func<Task> step, CancellationToken limit, string name = "")
    {
        try
        {
            await step().ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (limit.IsCancellationRequested)
        {
            return false;
        }
#pragma warning disable CA1031 // See Try.
        catch (Exception e)
#pragma warning restore CA1031
        {
            Add(e, name);
            return false;
        }
    }

    /// <summary>
    /// Starts a step's time limit. If that fails, the failure is remembered and the limit runs on the system's timers
    /// instead, so the step still gets its time and the stop cannot wait forever.
    /// </summary>
    public CancellationTokenSource StartLimit(TimeSpan limit, TimeProvider time, string name = "")
    {
        CancellationTokenSource? source = null;
        return Try(() => source = new CancellationTokenSource(limit, time), name)
            ? source!
            : new CancellationTokenSource(limit < KopiClient.MaxTimerWait ? limit : KopiClient.MaxTimerWait);
    }

    /// <summary>Throws what failed: the original error, or an <see cref="AggregateException"/> if there are several.</summary>
    public void ThrowIfFailed()
    {
        lock (_lock)
        {
            if (_errors.Count == 1)
            {
                ExceptionDispatchInfo.Throw(_errors[0]);
            }

            if (_errors.Count > 1)
            {
                throw new AggregateException("Several steps of stopping failed.", _errors);
            }
        }
    }

    private void Add(Exception error, string name)
    {
        lock (_lock)
        {
            // Stopping a component and then closing it can report the same error twice.
            if (_errors.Any(known => known == error || (known is AggregateException several && several.Flatten().InnerExceptions.Contains(error))))
            {
                return;
            }

            _errors.Add(error);
        }

        try
        {
            onFailed?.Invoke(error, name);
        }
#pragma warning disable CA1031 // Failing to log a failed step must not keep the later ones from running.
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }
}

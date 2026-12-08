namespace KopiQueue.StressTests;

/// <summary>
/// A job of the workload. <see cref="N"/> numbers every job the runner tries to insert, so the runner can tell which ones
/// it saw committed and which were rolled back. The rest says how the job behaves.
/// </summary>
/// <param name="N">The job's number in this run.</param>
/// <param name="SleepMs">How long each attempt works.</param>
/// <param name="FailUntil">Attempts up to this one fail. One of <see cref="Workload.Poison"/> or more fails them all.</param>
/// <param name="Snooze">The first run snoozes for a second (no attempt used).</param>
/// <param name="Hang">The first attempt works until its timeout cancels it.</param>
/// <param name="SelfCancel">The worker cancels the job (<see cref="JobCancelException"/>).</param>
[JobKind(Kind)]
internal sealed record WorkArgs(long N, int SleepMs, int FailUntil, bool Snooze, bool Hang, bool SelfCancel) : IJobArgs
{
    public const string Kind = "stress_work";
}

/// <summary>A unique job: at most one with each key is available, running, retryable or scheduled at a time (invariant 5).</summary>
[JobKind(Kind)]
internal sealed record UniqueArgs(int Key) : IJobArgs
{
    public const string Kind = "stress_unique";
}

internal static class Workload
{
    /// <summary>The queues the nodes work, and each one's workers on a node.</summary>
    public static readonly IReadOnlyDictionary<string, int> Queues = new Dictionary<string, int>(StringComparer.Ordinal)
    {
        ["stress_a"] = 20,
        ["stress_b"] = 10,
        ["stress_c"] = 4,
    };

    /// <summary>A <see cref="WorkArgs.FailUntil"/> that no job outlives: it is discarded after <see cref="PoisonAttempts"/>.</summary>
    public const int Poison = 1_000;

    public const int PoisonAttempts = 3;

    /// <summary>The states in which a unique job holds its key. Leaving out <c>completed</c> lets a key be used again.</summary>
    public static readonly UniqueOptions Unique = new()
    {
        ByArgs = true,
        ByState = [JobState.Available, JobState.Pending, JobState.Running, JobState.Retryable, JobState.Scheduled],
    };
}

/// <summary>Retries soon, so a run's retries finish within its drain: 200 ms per attempt, at most 2 s.</summary>
internal sealed class FastRetryPolicy : IRetryPolicy
{
    public DateTimeOffset NextRetry(JobRow job, DateTimeOffset now) =>
        now + TimeSpan.FromMilliseconds(Math.Min(200 * Math.Max(1, job.Attempt), 2_000));
}

internal sealed class WorkWorker(RunLog log) : Worker<WorkArgs>
{
    public override async Task WorkAsync(Job<WorkArgs> job, CancellationToken cancellationToken)
    {
        var snoozes = job.Metadata["snoozes"]?.GetValue<int>() ?? 0;
        var run = await log.StartAsync(job.Id, job.Attempt, snoozes, cancellationToken);
        var outcome = "error";
        try
        {
            var args = job.Args;
            if (args.Hang && job.Attempt == 1 && Node.Sabotaged)
            {
                await Task.Delay(Node.SabotagedHang, CancellationToken.None);
            }
            else if (args.Hang && job.Attempt == 1)
            {
                await Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
            }
            else if (args.SleepMs > 0)
            {
                await Task.Delay(args.SleepMs, cancellationToken);
            }

            if (args.SelfCancel)
            {
                outcome = "cancel";
                throw new JobCancelException("The stress workload cancels this job.");
            }

            if (args.Snooze && snoozes == 0)
            {
                outcome = "snooze";
                throw new JobSnoozeException(TimeSpan.FromSeconds(1));
            }

            if (job.Attempt <= args.FailUntil)
            {
                outcome = "fail";
                throw new InvalidOperationException($"The stress workload fails attempt {job.Attempt} of job {job.Id}.");
            }

            outcome = "ok";
        }
        catch (OperationCanceledException)
        {
            outcome = "cancelled";
            throw;
        }
        finally
        {
            await log.EndAsync(run, outcome);
        }
    }
}

internal sealed class UniqueWorker(RunLog log) : Worker<UniqueArgs>
{
    public override async Task WorkAsync(Job<UniqueArgs> job, CancellationToken cancellationToken)
    {
        var snoozes = job.Metadata["snoozes"]?.GetValue<int>() ?? 0;
        var run = await log.StartAsync(job.Id, job.Attempt, snoozes, cancellationToken);
        var outcome = "error";
        try
        {
            await Task.Delay(50, cancellationToken);
            outcome = "ok";
        }
        catch (OperationCanceledException)
        {
            outcome = "cancelled";
            throw;
        }
        finally
        {
            await log.EndAsync(run, outcome);
        }
    }
}

/// <summary>
/// Records each worker run in <c>stress_run</c>, outside the job's own statements: its start before the work, its end
/// after. If the start can't be written, the attempt fails before it works. An end that can't be written within about 10 s
/// is left open and reported to the runner on standard error; the checks leave such a run out.
/// </summary>
internal sealed class RunLog(Dialect dialect, string clientId)
{
    public async Task<long> StartAsync(long job, int attempt, int snoozes, CancellationToken cancellationToken)
    {
        await using var connection = await dialect.OpenAsync(cancellationToken);
        await using var command = Sql.Command(
            connection,
            dialect.StartRunSql,
            ("@job", job), ("@attempt", attempt), ("@snoozes", snoozes), ("@client", clientId), ("@started", Now()));
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async Task EndAsync(long run, string outcome)
    {
        var finished = Now();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await using var connection = await dialect.OpenAsync(timeout.Token);
                await using var command = Sql.Command(connection, dialect.EndRunSql, ("@id", run), ("@finished", finished), ("@outcome", outcome));
                await command.ExecuteNonQueryAsync(timeout.Token);
                return;
            }
#pragma warning disable CA1031 // A killed session or an outage: try again, then give up and say so.
            catch (Exception e) when (attempt < 5)
#pragma warning restore CA1031
            {
                _ = e;
                await Task.Delay(TimeSpan.FromSeconds(1));
            }
#pragma warning disable CA1031
            catch (Exception e)
#pragma warning restore CA1031
            {
                await Console.Error.WriteLineAsync($"run-end-lost {run} {e.GetType().Name}");
                return;
            }
        }
    }

    public static long Now() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}

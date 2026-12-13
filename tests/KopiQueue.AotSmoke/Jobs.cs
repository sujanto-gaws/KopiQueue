using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json.Serialization;
using OpenTelemetry;

namespace KopiQueue.AotSmoke;

/// <summary>A job that ends its attempt as <see cref="What"/> says. <see cref="Order"/> is its unique key.</summary>
[JobKind("aot_script")]
public sealed record ScriptArgs(string What, [property: UniqueKey] string? Order = null, string? Note = null) : IJobArgs;

/// <summary>The periodic job.</summary>
[JobKind("aot_tick")]
public sealed record TickArgs : IJobArgs;

/// <summary>Every args type, for source-generated serialisation: reflection-based JSON is off in a Native AOT app.</summary>
[JsonSerializable(typeof(ScriptArgs))]
[JsonSerializable(typeof(TickArgs))]
public sealed partial class AotJsonContext : JsonSerializerContext;

/// <summary>What the app's extensions saw.</summary>
public sealed class Recorder
{
    private int _ticks;
    private int _middlewareRuns;
    private int _spans;

    public ConcurrentBag<long> HandledErrors { get; } = [];

    public int Ticks => Volatile.Read(ref _ticks);

    public int MiddlewareRuns => Volatile.Read(ref _middlewareRuns);

    public int Spans => Volatile.Read(ref _spans);

    public void Tick() => Interlocked.Increment(ref _ticks);

    public void MiddlewareRan() => Interlocked.Increment(ref _middlewareRuns);

    public void SpanEnded() => Interlocked.Increment(ref _spans);
}

/// <summary>Ends each attempt as its script says.</summary>
public sealed class ScriptWorker : Worker<ScriptArgs>
{
    public override TimeSpan? NextRetry(Job<ScriptArgs> job) => TimeSpan.FromMilliseconds(100);

    public override TimeSpan? Timeout(Job<ScriptArgs> job) => job.Args.What == "hang" ? TimeSpan.FromMilliseconds(300) : null;

    public override async Task WorkAsync(Job<ScriptArgs> job, CancellationToken cancellationToken)
    {
        switch (job.Args.What)
        {
            case "ok":
                return;
            case "fail-once" when job.Attempt == 1:
                throw new InvalidOperationException("the first attempt fails");
            case "fail-once":
                return;
            case "snooze-once" when !job.Metadata.ContainsKey("snoozes"):
                throw JobControl.Snooze(TimeSpan.FromMilliseconds(200));
            case "snooze-once":
                return;
            case "cancel":
                throw JobControl.Cancel("the worker cancels");
            case "hang":
                await Task.Delay(Timeout(job)!.Value * 100, cancellationToken);
                return;
            case "wait-for-cancel" when job.Attempt == 1:
                await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, cancellationToken);
                return;
            case "wait-for-cancel":
                return;
            default:
                throw new ArgumentOutOfRangeException(nameof(job), job.Args.What, "Unknown script.");
        }
    }
}

/// <summary>Created by DI for each job, so its constructor and dependency must survive trimming.</summary>
public sealed class TickWorker(Recorder recorder) : Worker<TickArgs>
{
    public override Task WorkAsync(Job<TickArgs> job, CancellationToken cancellationToken)
    {
        recorder.Tick();
        return Task.CompletedTask;
    }
}

/// <summary>Resolved from DI by type.</summary>
public sealed class CountingMiddleware(Recorder recorder) : IWorkerMiddleware
{
    public Task InvokeAsync(JobContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(next);
        recorder.MiddlewareRan();
        return next(cancellationToken);
    }
}

/// <summary>Tags every job it inserts.</summary>
public sealed class TaggingMiddleware : IJobInsertMiddleware
{
    public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        foreach (var job in context.Jobs)
        {
            job.Tags.Add("aot");
        }

        return next(cancellationToken);
    }
}

/// <summary>Resolved from DI by type.</summary>
public sealed class RecordingErrorHandler(Recorder recorder) : IJobErrorHandler
{
    public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        recorder.HandledErrors.Add(context.Job.Id);
        return ValueTask.FromResult<JobErrorResult?>(null);
    }
}

/// <summary>Counts the spans KopiQueue's instrumentation records.</summary>
public sealed class CountingProcessor(Recorder recorder) : BaseProcessor<Activity>
{
    public override void OnEnd(Activity data) => recorder.SpanEnded();
}

/// <summary>A check that did not hold.</summary>
public sealed class CheckException(string message) : Exception(message);

/// <summary>Runs the checks and counts the results.</summary>
public sealed class Checks
{
    public int Passed { get; private set; }

    public int Failed { get; private set; }

    public static void True(bool condition, string problem)
    {
        if (!condition)
        {
            throw new CheckException(problem);
        }
    }

    public async Task RunAsync(string name, Func<Task> check)
    {
        ArgumentNullException.ThrowIfNull(check);
        var watch = Stopwatch.StartNew();
        try
        {
            await check();
            Passed++;
            Console.WriteLine($"ok    {name} ({watch.ElapsedMilliseconds} ms)");
        }
#pragma warning disable CA1031 // a failed check is reported, and the others still run
        catch (Exception e)
#pragma warning restore CA1031
        {
            Failed++;
            Console.WriteLine($"FAIL  {name}: {e.GetType().Name}: {e.Message}");
        }
    }
}

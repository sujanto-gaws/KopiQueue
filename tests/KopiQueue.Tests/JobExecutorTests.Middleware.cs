using KopiQueue.Execution;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>Worker middleware around each attempt (plan task 6.1: FR-EXE-09).</summary>
public sealed partial class JobExecutorTests
{
    [Fact]
    public async Task Worker_middleware_wraps_the_worker_the_first_outermost_and_sees_the_job()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var log = new List<string>();
        JobContext? seen = null;
        PingArgs? workerArgs = null;
        var outer = new LambdaWorkerMiddleware(async (context, next, ct) =>
        {
            seen = context;
            log.Add("outer in");
            await next(ct);
            log.Add("outer out");
        });
        var inner = new LambdaWorkerMiddleware(async (_, next, ct) =>
        {
            log.Add("inner in");
            await next(ct);
            log.Add("inner out");
        });
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((job, _) =>
        {
            workerArgs = job.Args;
            log.Add("worker");
            return Task.CompletedTask;
        }));

        await WithMiddleware(workers, completer, time, middleware: [outer, inner]).ExecuteAsync(Row("ping", """{"Text":"hi"}""", attempt: 2), Ct);

        Assert.Equal(["outer in", "inner in", "worker", "inner out", "outer out"], log);
        Assert.Equal(JobState.Completed, Assert.Single(completer.Completions).State);
        Assert.NotNull(seen);
        Assert.Equal((7L, "ping", 2), (seen.Job.Id, seen.Job.Kind, seen.Job.Attempt));
        Assert.Same(workerArgs, seen.Args);
        Assert.Equal("hi", ((PingArgs)seen.Args).Text);
        Assert.Equal(typeof(LambdaWorker<PingArgs>), seen.WorkerType);
        Assert.NotNull(seen.Services);
    }

    [Fact]
    public async Task Worker_middleware_that_does_not_call_next_skips_the_worker_and_the_job_completes()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var worked = false;
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) =>
        {
            worked = true;
            return Task.CompletedTask;
        }));

        await WithMiddleware(workers, completer, time, middleware: [new LambdaWorkerMiddleware((_, _, _) => Task.CompletedTask)]).ExecuteAsync(Row("ping"), Ct);

        Assert.False(worked);
        Assert.Equal(JobState.Completed, Assert.Single(completer.Completions).State);
    }

    [Fact]
    public async Task What_worker_middleware_throws_is_classified_as_the_workers_error_cancel_or_snooze()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        Exception toThrow = new InvalidOperationException("from middleware");
        var middleware = new LambdaWorkerMiddleware((_, _, _) => throw toThrow);
        var executor = WithMiddleware(new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) => Task.CompletedTask)), completer, time, middleware: [middleware]);

        await executor.ExecuteAsync(Row("ping"), Ct);
        toThrow = JobControl.Cancel("no tenant");
        await executor.ExecuteAsync(Row("ping"), Ct);
        toThrow = JobControl.Snooze(TimeSpan.FromMinutes(5));
        await executor.ExecuteAsync(Row("ping"), Ct);

        var completions = completer.Completions;
        Assert.Equal([JobState.Available, JobState.Cancelled, JobState.Scheduled], completions.Select(c => c.State));
        Assert.Equal("from middleware", completions[0].Error!.Error);
        Assert.Contains("no tenant", completions[1].Error!.Error, StringComparison.Ordinal);
        Assert.Equal(time.GetUtcNow() + TimeSpan.FromMinutes(5), completions[2].ScheduledAt);
    }

    [Fact]
    public async Task Calling_next_twice_fails_the_attempt_and_runs_the_worker_once()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var runs = 0;
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) =>
        {
            runs++;
            return Task.CompletedTask;
        }));
        var twice = new LambdaWorkerMiddleware(async (_, next, ct) =>
        {
            await next(ct);
            await next(ct);
        });

        await WithMiddleware(workers, completer, time, middleware: [twice]).ExecuteAsync(Row("ping"), Ct);

        Assert.Equal(1, runs);
        var completion = Assert.Single(completer.Completions);
        Assert.Equal(JobState.Available, completion.State); // a first error retries within the scheduler interval
        Assert.Contains("called next more than once", completion.Error!.Error, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_jobs_timeout_covers_worker_middleware()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var middleware = new LambdaWorkerMiddleware((_, _, ct) => Task.Delay(Timeout.Infinite, ct));
        var executor = WithMiddleware(
            new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) => Task.CompletedTask)), completer, time, TimeSpan.FromSeconds(30), middleware: [middleware]);

        var run = executor.ExecuteAsync(Row("ping"), Ct);
        await Task.Delay(50, Ct);
        time.Advance(TimeSpan.FromSeconds(30));
        await run.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        var completion = Assert.Single(completer.Completions);
        Assert.Equal(JobState.Available, completion.State);
        Assert.NotNull(completion.Error);
    }

    [Fact]
    public async Task Worker_middleware_resolves_scoped_services_from_the_jobs_scope()
    {
        var completer = new RecordingCompleter();
        await using var services = new ServiceCollection().AddScoped<ScopedThing>().BuildServiceProvider();
        ScopedThing? fromMiddleware = null;
        var middleware = new LambdaWorkerMiddleware((context, next, ct) =>
        {
            fromMiddleware = context.Services.GetRequiredService<ScopedThing>();
            return next(ct);
        });
        var executor = new JobExecutor(
            new WorkerRegistry().Add<PingArgs, ScopedMiddlewareWorker>(), Serializer, completer, services, new JobExecutorOptions { Middleware = [middleware] });

        await executor.ExecuteAsync(Row("ping"), Ct);

        Assert.Same(ScopedMiddlewareWorker.Last, fromMiddleware);
        Assert.True(fromMiddleware!.Disposed);
    }

    [Fact]
    public async Task Worker_middleware_does_not_run_when_the_args_cannot_be_deserialised()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var ran = false;
        var middleware = new LambdaWorkerMiddleware((_, next, ct) =>
        {
            ran = true;
            return next(ct);
        });
        var executor = WithMiddleware(new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) => Task.CompletedTask)), completer, time, middleware: [middleware]);

        await executor.ExecuteAsync(Row("ping", "not json"), Ct);

        Assert.False(ran);
        Assert.NotEqual(JobState.Completed, Assert.Single(completer.Completions).State);
    }

    [Fact]
    public void A_null_worker_middleware_is_rejected_when_the_client_is_created()
    {
        var error = Assert.Throws<ArgumentException>(() => new KopiClient(
            new KopiClientTests.RecordingDriver(), new KopiClientOptions { WorkerMiddleware = [new LambdaWorkerMiddleware((_, n, ct) => n(ct)), null!] }));

        Assert.Contains("WorkerMiddleware[1]", error.Message, StringComparison.Ordinal);
    }

    private static JobExecutor WithMiddleware(
        WorkerRegistry workers, RecordingCompleter completer, FakeTimeProvider time, TimeSpan? timeout = null, IReadOnlyList<IWorkerMiddleware>? middleware = null) =>
        new(
            workers,
            Serializer,
            completer,
            options: new JobExecutorOptions { JobTimeout = timeout ?? TimeSpan.FromMinutes(1), Middleware = middleware ?? [] },
            timeProvider: time);

    public sealed class ScopedMiddlewareWorker(ScopedThing thing) : Worker<PingArgs>
    {
        public static ScopedThing? Last { get; private set; }

        public override Task WorkAsync(Job<PingArgs> job, CancellationToken cancellationToken)
        {
            Last = thing;
            return Task.CompletedTask;
        }
    }

    private sealed class LambdaWorkerMiddleware(Func<JobContext, Func<CancellationToken, Task>, CancellationToken, Task> invoke) : IWorkerMiddleware
    {
        public Task InvokeAsync(JobContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken) =>
            invoke(context, next, cancellationToken);
    }
}

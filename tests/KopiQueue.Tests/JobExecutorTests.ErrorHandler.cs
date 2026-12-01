using System.Collections.Concurrent;
using KopiQueue.Execution;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>The error handler hook (plan task 6.2: FR-ERR-05).</summary>
public sealed partial class JobExecutorTests
{
    [Fact]
    public async Task The_error_handler_sees_a_workers_exception_and_by_default_the_job_is_retried()
    {
        var (completer, time, handler) = (new RecordingCompleter(), new FakeTimeProvider(), new RecordingErrorHandler());
        var boom = new InvalidOperationException("boom");

        await WithErrorHandler(Throwing(boom), completer, time, handler).ExecuteAsync(Row("ping", attempt: 2, maxAttempts: 5, errors: 1), Ct);

        var context = Assert.Single(handler.Seen);
        Assert.Same(boom, context.Exception);
        Assert.Equal((JobErrorSource.Worker, 7L, 2, false), (context.Source, context.Job.Id, context.Job.Attempt, context.IsLastAttempt));
        var completion = Assert.Single(completer.Completions);
        Assert.Equal(JobState.Retryable, completion.State);
        Assert.Equal("boom", completion.Error!.Error);
    }

    [Fact]
    public async Task An_error_handler_can_cancel_the_job_instead_of_retrying_or_discarding_it()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var handler = new RecordingErrorHandler { Result = new JobErrorResult { Cancel = true } };
        var executor = WithErrorHandler(Throwing(new ArgumentException("bad input")), completer, time, handler);

        await executor.ExecuteAsync(Row("ping", attempt: 1, maxAttempts: 5), Ct);
        await executor.ExecuteAsync(Row("ping", attempt: 5, maxAttempts: 5), Ct);

        Assert.Equal([false, true], handler.Seen.Select(c => c.IsLastAttempt));
        Assert.All(completer.Completions, completion =>
        {
            Assert.Equal((JobState.Cancelled, time.GetUtcNow(), (DateTimeOffset?)null), (completion.State, completion.FinalizedAt, completion.ScheduledAt));
            Assert.Equal("bad input", completion.Error!.Error);
            Assert.Contains("ArgumentException", completion.Error.Trace, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_result_that_does_not_cancel_keeps_the_usual_outcome()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var handler = new RecordingErrorHandler { Result = new JobErrorResult() };

        await WithErrorHandler(Throwing(new InvalidOperationException("x")), completer, time, handler).ExecuteAsync(Row("ping", attempt: 3, maxAttempts: 3), Ct);

        Assert.Equal(JobState.Discarded, Assert.Single(completer.Completions).State);
    }

    [Fact]
    public async Task A_timeout_reaches_the_error_handler_as_a_timeout_exception()
    {
        var (completer, time, handler) = (new RecordingCompleter(), new FakeTimeProvider(), new RecordingErrorHandler());
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, ct) => Task.Delay(Timeout.Infinite, ct)));
        var executor = WithErrorHandler(workers, completer, time, handler, TimeSpan.FromSeconds(10));

        var run = executor.ExecuteAsync(Row("ping"), Ct);
        await Task.Delay(50, Ct);
        time.Advance(TimeSpan.FromSeconds(10));
        await run.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        var context = Assert.Single(handler.Seen);
        Assert.Equal(JobErrorSource.Timeout, context.Source);
        var timeout = Assert.IsType<TimeoutException>(context.Exception);
        Assert.Equal(Assert.Single(completer.Completions).Error!.Error, timeout.Message);
        Assert.IsAssignableFrom<OperationCanceledException>(timeout.InnerException);
    }

    [Fact]
    public async Task Failures_before_the_worker_runs_reach_the_error_handler_as_setup_errors()
    {
        var (completer, time, handler) = (new RecordingCompleter(), new FakeTimeProvider(), new RecordingErrorHandler());
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) => Task.CompletedTask)
        {
            TimeoutOverride = job => job.Args.Text switch
            {
                "bad timeout" => throw new InvalidOperationException("no timeout for you"),
                "long timeout" => TimeSpan.FromDays(60),
                _ => null,
            },
        });
        var executor = WithErrorHandler(workers, completer, time, handler);

        await executor.ExecuteAsync(Row("unknown_kind"), Ct);
        await executor.ExecuteAsync(Row("ping", "not json"), Ct);
        await executor.ExecuteAsync(Row("ping", """{"Text":"bad timeout"}"""), Ct);
        await executor.ExecuteAsync(Row("ping", """{"Text":"long timeout"}"""), Ct);

        Assert.Equal(4, handler.Seen.Count);
        Assert.All(handler.Seen, c => Assert.Equal(JobErrorSource.Setup, c.Source));
        var unknown = Assert.IsType<KopiQueueConfigurationException>(handler.Seen[0].Exception);
        Assert.Contains("unknown_kind", unknown.Message, StringComparison.Ordinal);
        Assert.Contains("Json", handler.Seen[1].Exception.GetType().Name, StringComparison.Ordinal);
        Assert.Equal("no timeout for you", handler.Seen[2].Exception.Message);
        Assert.IsType<KopiQueueConfigurationException>(handler.Seen[3].Exception);
        Assert.All(completer.Completions, c => Assert.NotNull(c.Error));
    }

    [Fact]
    public async Task An_error_handler_that_throws_is_ignored_and_the_usual_outcome_stands()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var handler = new RecordingErrorHandler { Throw = new InvalidOperationException("handler broke") };

        await WithErrorHandler(Throwing(new InvalidOperationException("boom")), completer, time, handler).ExecuteAsync(Row("ping", attempt: 2, errors: 1), Ct);

        Assert.Single(handler.Seen);
        var completion = Assert.Single(completer.Completions);
        Assert.Equal((JobState.Retryable, "boom"), (completion.State, completion.Error!.Error));
    }

    [Fact]
    public async Task The_error_handler_is_not_called_for_completed_cancelled_or_snoozed_jobs()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var handler = new RecordingErrorHandler { Result = new JobErrorResult { Cancel = true } };
        Exception? toThrow = null;
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) => toThrow is null ? Task.CompletedTask : throw toThrow));
        var executor = WithErrorHandler(workers, completer, time, handler);

        await executor.ExecuteAsync(Row("ping"), Ct);
        toThrow = JobControl.Cancel("not wanted");
        await executor.ExecuteAsync(Row("ping"), Ct);
        toThrow = JobControl.Snooze(TimeSpan.FromMinutes(1));
        await executor.ExecuteAsync(Row("ping"), Ct);

        Assert.Empty(handler.Seen);
        Assert.Equal([JobState.Completed, JobState.Cancelled, JobState.Scheduled], completer.Completions.Select(c => c.State));
    }

    private static JobExecutor WithErrorHandler(
        WorkerRegistry workers, RecordingCompleter completer, FakeTimeProvider time, IJobErrorHandler handler, TimeSpan? timeout = null) =>
        new(
            workers,
            Serializer,
            completer,
            options: new JobExecutorOptions { JobTimeout = timeout ?? TimeSpan.FromMinutes(1), ErrorHandler = handler, RetryPolicy = new DefaultRetryPolicy(() => 0.5) },
            timeProvider: time);

    private sealed class RecordingErrorHandler : IJobErrorHandler
    {
        private readonly ConcurrentQueue<JobErrorContext> _seen = new();

        public IReadOnlyList<JobErrorContext> Seen => [.. _seen];

        public JobErrorResult? Result { get; init; }

        public Exception? Throw { get; init; }

        public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
        {
            _seen.Enqueue(context);
            return Throw is { } e ? ValueTask.FromException<JobErrorResult?>(e) : ValueTask.FromResult(Result);
        }
    }
}

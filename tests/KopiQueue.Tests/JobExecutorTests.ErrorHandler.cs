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

    [Fact]
    public async Task An_error_handler_can_replace_the_recorded_error_and_trace()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var redact = new RecordingErrorHandler { Result = new JobErrorResult { Error = "login failed for [redacted]", Trace = "[redacted]" } };
        var noTrace = new RecordingErrorHandler { Result = new JobErrorResult { Trace = string.Empty, Cancel = true } };
        var failing = Throwing(new InvalidOperationException("login failed for password=hunter2"));

        await WithErrorHandler(failing, completer, time, redact).ExecuteAsync(Row("ping"), Ct);
        await WithErrorHandler(failing, completer, time, noTrace).ExecuteAsync(Row("ping"), Ct);

        Assert.Equal(
            [
                (JobState.Available, "login failed for [redacted]", (string?)"[redacted]"), // retried at once: the first retry is due within seconds
                (JobState.Cancelled, "login failed for password=hunter2", null), // only the trace replaced, by none
            ],
            completer.Completions.Select(c => (c.State, c.Error!.Error, c.Error.Trace)));
    }

    [Fact]
    public async Task Long_errors_and_traces_are_cut_to_the_most_recorded()
    {
        var (completer, time) = (new RecordingCompleter(), new FakeTimeProvider());
        var message = new string('m', AttemptError.MaxTraceLength); // so the exception's ToString() is too long as well
        var handler = new RecordingErrorHandler { Result = new JobErrorResult { Trace = new string('t', AttemptError.MaxTraceLength * 2) } };
        Exception? toThrow = null;
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) => throw toThrow!));

        toThrow = new InvalidOperationException(message);
        await Executor(workers, completer, time).ExecuteAsync(Row("ping"), Ct);
        await WithErrorHandler(workers, completer, time, handler).ExecuteAsync(Row("ping"), Ct);
        toThrow = JobControl.Cancel(message);
        await Executor(workers, completer, time).ExecuteAsync(Row("ping"), Ct);

        Assert.All(completer.Completions, c =>
        {
            Assert.Equal(AttemptError.MaxErrorLength, c.Error!.Error.Length);
            Assert.EndsWith(" [truncated]", c.Error.Error, StringComparison.Ordinal);
            Assert.StartsWith("mmm", c.Error.Error, StringComparison.Ordinal);
        });
        var traces = completer.Completions.Take(2).Select(c => c.Error!.Trace!).ToList();
        Assert.StartsWith("System.InvalidOperationException: mmm", traces[0], StringComparison.Ordinal); // the exception's ToString(), from its start
        Assert.Equal(AttemptError.MaxTraceLength, traces[0].Length);
        Assert.Equal(new string('t', AttemptError.MaxTraceLength - 12) + " [truncated]", traces[1]);
    }

    [Fact]
    public void Cutting_never_splits_a_surrogate_pair_and_leaves_short_text_alone()
    {
        Assert.Equal("short", JobExecutor.Truncate("short", 20));
        Assert.Equal(new string('x', 20), JobExecutor.Truncate(new string('x', 20), 20));
        var emoji = new string('x', 7) + "\U0001F600" + new string('x', 20); // the pair is at 7 and 8; the cut is after 8 characters

        var cut = JobExecutor.Truncate(emoji, 20);

        Assert.Equal(new string('x', 7) + " [truncated]", cut);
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

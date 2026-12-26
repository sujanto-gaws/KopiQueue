using System.Diagnostics;
using KopiQueue.Execution;
using KopiQueue.TestInfrastructure;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>The span of an attempt (plan task 6.4: FR-OBS-04).</summary>
public sealed partial class JobExecutorTests
{
    [Fact]
    public async Task An_attempt_has_a_span_of_its_own_trace_linked_to_the_insert()
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        Activity? current = null;
        var workers = new WorkerRegistry().Add(new LambdaWorker<PingArgs>((_, _) =>
        {
            current = Activity.Current;
            return Task.CompletedTask;
        }));
        var metadata = """{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01","tracestate":"vendor=a"}""";

        await WithTracing(workers, system).ExecuteAsync(Row("ping", attempt: 2, metadata: metadata), Ct);

        var span = Assert.Single(spans.Spans);
        Assert.Same(span, current); // the worker's own spans are its children
        Assert.Equal(("kopi.process ping", ActivityKind.Consumer, default(ActivitySpanId)), (span.OperationName, span.Kind, span.ParentSpanId));
        var link = Assert.Single(span.Links).Context;
        Assert.Equal(("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331", "vendor=a"), (link.TraceId.ToHexString(), link.SpanId.ToHexString(), link.TraceState));
        Assert.NotEqual(link.TraceId, span.TraceId);
        Assert.Equal(
            ("kopiqueue", "process", "process", "default", "7"),
            (span.GetTagItem("messaging.system"), span.GetTagItem("messaging.operation.name"), span.GetTagItem("messaging.operation.type"),
                span.GetTagItem("messaging.destination.name"), span.GetTagItem("messaging.message.id")));
        Assert.Equal(("ping", 2, "completed"), (span.GetTagItem("kopi.job.kind"), span.GetTagItem("kopi.job.attempt"), span.GetTagItem("kopi.job.outcome")));
        Assert.Equal(ActivityStatusCode.Unset, span.Status);
    }

    [Theory]
    [InlineData("failed", true)]
    [InlineData("cancelled", false)]
    [InlineData("snoozed", false)]
    [InlineData("interrupted", false)]
    [InlineData("unknown kind", true)]
    public async Task Only_a_failed_attempt_is_an_error(string outcome, bool error)
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        var workers = Throwing(outcome switch
        {
            "cancelled" => JobControl.Cancel("no longer wanted"),
            "snoozed" => JobControl.Snooze(TimeSpan.FromMinutes(1)),
            "interrupted" => new OperationCanceledException(),
            _ => new InvalidOperationException("boom"),
        });

        await WithTracing(workers, system).ExecuteAsync(
            Row(outcome == "unknown kind" ? "nobody" : "ping", metadata: """{"traceparent":"broken"}"""),
            hardStop: new CancellationToken(canceled: outcome == "interrupted"));

        var span = Assert.Single(spans.Spans);
        Assert.Empty(span.Links);
        Assert.Equal(outcome == "unknown kind" ? "failed" : outcome, span.GetTagItem("kopi.job.outcome"));
        Assert.Equal(error ? ActivityStatusCode.Error : ActivityStatusCode.Unset, span.Status);
        Assert.Equal(error, span.GetTagItem("error.type") is not null);
        Assert.Equal(error ? 1 : 0, span.Events.Count());
    }

    [Fact]
    public async Task An_error_the_handler_replaced_is_what_the_span_says()
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        var failing = Throwing(new InvalidOperationException("login failed for password=hunter2"));
        var redact = new RecordingErrorHandler { Result = new JobErrorResult { Error = "login failed for [redacted]", Trace = "[redacted]" } };
        var noTrace = new RecordingErrorHandler { Result = new JobErrorResult { Error = "login failed", Trace = string.Empty } };

        await WithTracing(failing, system, redact).ExecuteAsync(Row("ping"), Ct);
        await WithTracing(failing, system, noTrace).ExecuteAsync(Row("ping"), Ct);

        Assert.Equal(2, spans.Spans.Count);
        Assert.All(spans.Spans, span =>
        {
            Assert.Equal((ActivityStatusCode.Error, "System.InvalidOperationException"), (span.Status, span.GetTagItem("error.type")));
            Assert.DoesNotContain(Texts(span), t => t.Contains("hunter2", StringComparison.Ordinal));
        });
        Assert.Equal(
            [
                ("login failed for [redacted]", "exception", "System.InvalidOperationException", "login failed for [redacted]", "[redacted]"),
                ("login failed", "exception", "System.InvalidOperationException", "login failed", null),
            ],
            spans.Spans.Select(span =>
            {
                var e = Assert.Single(span.Events);
                return (span.StatusDescription, e.Name, Tag(e, "exception.type"), Tag(e, "exception.message"), Tag(e, "exception.stacktrace"));
            }));
    }

    [Fact]
    public async Task What_the_span_says_of_a_replaced_error_is_cut_like_the_stored_one()
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        var handler = new RecordingErrorHandler { Result = new JobErrorResult { Error = new string('m', AttemptError.MaxErrorLength * 2) } };

        await WithTracing(Throwing(new InvalidOperationException("boom")), system, handler).ExecuteAsync(Row("ping"), Ct);

        var span = Assert.Single(spans.Spans);
        Assert.Equal(AttemptError.MaxErrorLength, span.StatusDescription!.Length);
        Assert.Contains("boom", Tag(Assert.Single(span.Events), "exception.stacktrace"), StringComparison.Ordinal); // the trace was not replaced
    }

    [Fact]
    public async Task An_error_the_handler_left_alone_is_the_exceptions_own_on_the_span()
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        var handler = new RecordingErrorHandler { Result = new JobErrorResult() };

        await WithTracing(Throwing(new InvalidOperationException("boom")), system, handler).ExecuteAsync(Row("ping"), Ct);

        var span = Assert.Single(spans.Spans);
        var e = Assert.Single(span.Events);
        Assert.Equal(("boom", "exception", "boom"), (span.StatusDescription, e.Name, Tag(e, "exception.message")));
        Assert.Contains("System.InvalidOperationException: boom", Tag(e, "exception.stacktrace"), StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="KopiClientOptions.RedactErrors"/>: with no handler, nothing of the exception but its type is stored or
    /// leaves with the span.
    /// </summary>
    [Fact]
    public async Task With_RedactErrors_only_the_exceptions_type_is_stored_and_on_the_span()
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        var completer = new RecordingCompleter();
        var executor = Redacting(Throwing(new InvalidOperationException("login failed for password=hunter2")), system, completer);

        await executor.ExecuteAsync(Row("ping"), Ct);

        var withheld = "System.InvalidOperationException: the message and stack trace were withheld, because RedactErrors is on.";
        var stored = Assert.Single(completer.Completions).Error!;
        Assert.Equal((withheld, null), (stored.Error, stored.Trace));
        var span = Assert.Single(spans.Spans);
        var e = Assert.Single(span.Events);
        Assert.Equal((ActivityStatusCode.Error, withheld, "System.InvalidOperationException"), (span.Status, span.StatusDescription, span.GetTagItem("error.type")));
        Assert.Equal(("System.InvalidOperationException", withheld, null), (Tag(e, "exception.type"), Tag(e, "exception.message"), Tag(e, "exception.stacktrace")));
        Assert.DoesNotContain(Texts(span), t => t.Contains("hunter2", StringComparison.Ordinal));
    }

    /// <summary>
    /// The handler still sees the exception, and what it returns is recorded. What it leaves out stays withheld: a
    /// handler that replaces only the message does not let the exception's stack trace through.
    /// </summary>
    [Theory]
    [InlineData("login failed", null, "login failed", null)]
    [InlineData(null, "at Login()", "System.InvalidOperationException: the message and stack trace were withheld, because RedactErrors is on.", "at Login()")]
    [InlineData("login failed", "at Login()", "login failed", "at Login()")]
    public async Task With_RedactErrors_the_handlers_text_is_recorded_and_the_rest_stays_withheld(string? error, string? trace, string storedError, string? storedTrace)
    {
        var system = "db-" + Guid.NewGuid().ToString("N");
        using var spans = new SpanRecorder("db.system.name", system);
        var completer = new RecordingCompleter();
        var handler = new RecordingErrorHandler { Result = new JobErrorResult { Error = error, Trace = trace } };
        var executor = Redacting(Throwing(new InvalidOperationException("login failed for password=hunter2")), system, completer, handler);

        await executor.ExecuteAsync(Row("ping"), Ct);

        var stored = Assert.Single(completer.Completions).Error!;
        Assert.Equal((storedError, storedTrace), (stored.Error, stored.Trace));
        var span = Assert.Single(spans.Spans);
        var e = Assert.Single(span.Events);
        Assert.Equal((storedError, storedError, storedTrace), (span.StatusDescription, Tag(e, "exception.message"), Tag(e, "exception.stacktrace")));
        Assert.DoesNotContain(Texts(span), t => t.Contains("hunter2", StringComparison.Ordinal));
    }

    [Fact]
    public async Task With_RedactErrors_the_exception_that_ends_a_job_cancelled_from_outside_is_withheld_too()
    {
        var completer = new RecordingCompleter();
        var executor = Redacting(
            new WorkerRegistry().Add(new LambdaWorker<PingArgs>(async (_, ct) =>
            {
                await Task.Delay(Timeout.Infinite, ct).ContinueWith(_ => { }, TaskScheduler.Default);
                throw new InvalidOperationException("the cleanup failed for password=hunter2");
            })),
            "db-" + Guid.NewGuid().ToString("N"),
            completer);
        using var cancel = new CancellationTokenSource();

        var run = executor.ExecuteAsync(Row("ping"), Ct, cancel.Token);
        await cancel.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        var completion = Assert.Single(completer.Completions);
        Assert.Equal(
            (JobState.Cancelled, "System.InvalidOperationException: the message and stack trace were withheld, because RedactErrors is on.", null),
            (completion.State, completion.Error!.Error, completion.Error.Trace));
    }

    private static JobExecutor Redacting(WorkerRegistry workers, string system, RecordingCompleter completer, IJobErrorHandler? handler = null) =>
        new(
            workers,
            Serializer,
            completer,
            options: new JobExecutorOptions { ErrorHandler = handler, RedactErrors = true },
            timeProvider: new FakeTimeProvider(),
            tracing: new KopiTracing(system, redactErrors: true));

    private static string? Tag(ActivityEvent e, string key) => e.Tags.FirstOrDefault(t => t.Key == key).Value as string;

    /// <summary>Every piece of text on a span: its status, its tags and its events' tags.</summary>
    private static IEnumerable<string> Texts(Activity span) =>
        span.TagObjects.Concat(span.Events.SelectMany(e => e.Tags)).Select(t => t.Value?.ToString() ?? string.Empty).Append(span.StatusDescription ?? string.Empty);

    private static JobExecutor WithTracing(WorkerRegistry workers, string system, IJobErrorHandler? handler = null) =>
        new(
            workers,
            Serializer,
            new RecordingCompleter(),
            options: new JobExecutorOptions { ErrorHandler = handler },
            timeProvider: new FakeTimeProvider(),
            tracing: new KopiTracing(system));
}

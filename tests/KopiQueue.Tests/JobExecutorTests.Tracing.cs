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

    private static JobExecutor WithTracing(WorkerRegistry workers, string system) =>
        new(workers, Serializer, new RecordingCompleter(), timeProvider: new FakeTimeProvider(), tracing: new KopiTracing(system));
}

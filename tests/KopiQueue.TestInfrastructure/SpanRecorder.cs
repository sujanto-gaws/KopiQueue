using System.Collections.Concurrent;
using System.Diagnostics;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// Records the finished KopiQueue spans that have one of the given values for an attribute when they start. Activity
/// listeners are process-wide: recording every span would also give the inserts of tests that run in parallel a trace
/// context. The unit tests compile this file too.
/// </summary>
internal sealed class SpanRecorder : IDisposable
{
    private readonly ConcurrentQueue<Activity> _spans = new();
    private readonly ActivityListener _listener;

    public SpanRecorder(string attribute, params string[] values)
    {
        bool IsOurs(IEnumerable<KeyValuePair<string, object?>>? tags) =>
            tags is not null && tags.Any(t => t.Key == attribute && t.Value is string value && values.Contains(value));

        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == KopiQueueDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                IsOurs(options.Tags) ? ActivitySamplingResult.AllDataAndRecorded : ActivitySamplingResult.None,
            ActivityStopped = span =>
            {
                if (IsOurs(span.TagObjects)) // a span another test's listener asked for is reported here too
                {
                    _spans.Enqueue(span);
                }
            },
        };
        ActivitySource.AddActivityListener(_listener);
    }

    /// <summary>The finished spans, in the order they finished.</summary>
    public IReadOnlyList<Activity> Spans => [.. _spans];

    public void Dispose() => _listener.Dispose();
}

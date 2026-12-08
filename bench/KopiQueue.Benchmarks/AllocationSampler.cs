using System.Collections.Concurrent;
using System.Diagnostics.Tracing;

namespace KopiQueue.Benchmarks;

/// <summary>
/// Counts the runtime's allocation-tick events by type: one event each time about 100 KB has been allocated, naming
/// the type of the allocation that crossed the line. Over many events, each type's share estimates its share of bytes.
/// </summary>
internal sealed class AllocationSampler : EventListener
{
    private const EventKeywords GcKeyword = (EventKeywords)0x1;

    private readonly ConcurrentDictionary<string, int> _types = new();
    private volatile bool _sampling;

    public void Start() => _sampling = true;

    public void Pause() => _sampling = false;

    public IReadOnlyList<(string Type, int Count)> Samples => [.. _types.Select(t => (t.Key, t.Value))];

    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (eventSource.Name == "Microsoft-Windows-DotNETRuntime")
        {
            EnableEvents(eventSource, EventLevel.Verbose, GcKeyword);
        }
    }

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        if (eventData.EventName?.StartsWith("GCAllocationTick", StringComparison.Ordinal) == true
            && _sampling
            && eventData.PayloadNames?.IndexOf("TypeName") is >= 0 and var index
            && eventData.Payload?[index] is string type)
        {
            _types.AddOrUpdate(type, 1, (_, n) => n + 1);
        }
    }
}

using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// Records the metrics of the clients it is the meter factory of, and of no others, so tests can run in parallel. The
/// unit tests compile this file too.
/// </summary>
internal sealed class MetricsRecorder : IMeterFactory
{
    private readonly ConcurrentQueue<RecordedMetric> _recorded = new();
    private readonly MeterListener _listener = new();
    private readonly Lock _lock = new();
    private Meter? _meter;

    public MetricsRecorder()
    {
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter, _meter))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.Start();
    }

    /// <summary>The one meter, however often it is asked for, as the factory of an application does.</summary>
    public Meter Create(MeterOptions options)
    {
        lock (_lock)
        {
            return _meter ??= new Meter(options.Name, options.Version, options.Tags, scope: this);
        }
    }

    /// <summary>What was recorded for an instrument, in order.</summary>
    public IReadOnlyList<RecordedMetric> Of(string name) => [.. _recorded.Where(r => r.Name == name)];

    /// <summary>What was recorded for an instrument, added up for each set of tags.</summary>
    public IReadOnlyDictionary<string, double> Totals(string name) =>
        Of(name).GroupBy(r => r.Tags).ToDictionary(g => g.Key, g => g.Sum(r => r.Value));

    /// <summary>What an observable instrument reports now, by its tags. Fails if it reports the same tags twice.</summary>
    public IReadOnlyDictionary<string, double> Observe(string name)
    {
        lock (_lock)
        {
            var before = Of(name).Count;
            _listener.RecordObservableInstruments();
            return Of(name).Skip(before).ToDictionary(r => r.Tags, r => r.Value);
        }
    }

    public void Dispose()
    {
        _listener.Dispose();
        _meter?.Dispose();
    }

    /// <summary>An instrument whose measurements throw, as a faulty listener of the application's would.</summary>
    public string? Throws { get; init; }

    private void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (instrument.Name == Throws)
        {
            throw new InvalidOperationException("The listener failed.");
        }

        var sorted = tags.ToArray().OrderBy(t => t.Key, StringComparer.Ordinal).Select(t => $"{t.Key}={t.Value}");
        _recorded.Enqueue(new RecordedMetric(instrument.Name, value, string.Join(',', sorted)));
    }
}

/// <summary>One measurement.</summary>
/// <param name="Name">The instrument.</param>
/// <param name="Value">The value.</param>
/// <param name="Tags">The tags as <c>key=value</c>, in the order of their keys, with commas between them.</param>
internal sealed record RecordedMetric(string Name, double Value, string Tags);

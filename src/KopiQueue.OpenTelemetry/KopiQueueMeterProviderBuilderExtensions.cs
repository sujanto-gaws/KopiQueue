using KopiQueue;

namespace OpenTelemetry.Metrics;

/// <summary>Collects KopiQueue's metrics with OpenTelemetry (FR-OBS-03; design §10).</summary>
public static class KopiQueueMeterProviderBuilderExtensions
{
    /// <summary>
    /// Collects KopiQueue's metrics. The same as <c>AddMeter(KopiQueueDiagnostics.MeterName)</c>. The histograms
    /// suggest their own buckets, which a view can replace.
    /// </summary>
    /// <param name="builder">The meter provider's builder.</param>
    /// <returns>The builder.</returns>
    public static MeterProviderBuilder AddKopiQueueInstrumentation(this MeterProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddMeter(KopiQueueDiagnostics.MeterName);
    }
}

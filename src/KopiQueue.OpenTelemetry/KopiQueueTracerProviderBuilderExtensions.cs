using KopiQueue;

namespace OpenTelemetry.Trace;

/// <summary>Collects KopiQueue's spans with OpenTelemetry (FR-OBS-04; design §10).</summary>
public static class KopiQueueTracerProviderBuilderExtensions
{
    /// <summary>
    /// Collects KopiQueue's spans: inserts, job attempts and the leader's maintenance. The same as
    /// <c>AddSource(KopiQueueDiagnostics.ActivitySourceName)</c>.
    /// </summary>
    /// <example>
    /// <code>
    /// builder.Services.AddOpenTelemetry()
    ///     .WithTracing(tracing => tracing.AddKopiQueueInstrumentation())
    ///     .WithMetrics(metrics => metrics.AddKopiQueueInstrumentation());
    /// </code>
    /// </example>
    /// <param name="builder">The tracer provider's builder.</param>
    /// <returns>The builder.</returns>
    public static TracerProviderBuilder AddKopiQueueInstrumentation(this TracerProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddSource(KopiQueueDiagnostics.ActivitySourceName);
    }
}

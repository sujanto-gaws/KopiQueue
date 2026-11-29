using System.Collections.Concurrent;
using System.Diagnostics;
using KopiQueue.Drivers;
using KopiQueue.Serialization;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace KopiQueue.Tests;

/// <summary><c>AddKopiQueueInstrumentation</c> with the OpenTelemetry SDK (plan task 6.5: FR-OBS-03, FR-OBS-04).</summary>
/// <remarks>
/// The SDK listens to the whole process, so it would give the inserts of tests that run in parallel a trace context.
/// These tests don't run in parallel with any others.
/// </remarks>
[Collection(nameof(ProcessWideListenerTests))]
public sealed class OpenTelemetryTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_tracer_provider_collects_the_spans_only_with_the_instrumentation(bool instrumented)
    {
        var exporter = new SpanExporter();
        var builder = Sdk.CreateTracerProviderBuilder().SetSampler(new AlwaysOnSampler()).AddProcessor(new SimpleActivityExportProcessor(exporter));
        using (instrumented ? builder.AddKopiQueueInstrumentation().Build() : builder.Build())
        {
            await InsertAsync();
        }

        Assert.Equal(instrumented ? ["kopi.insert"] : [], exporter.Names);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_meter_provider_collects_the_metrics_only_with_the_instrumentation(bool instrumented)
    {
        var exporter = new MetricExporter();
        var builder = Sdk.CreateMeterProviderBuilder().AddReader(new BaseExportingMetricReader(exporter));
        using (var provider = instrumented ? builder.AddKopiQueueInstrumentation().Build() : builder.Build())
        {
            await InsertAsync();
            provider.ForceFlush();
        }

        Assert.Equal(instrumented, exporter.Names.Contains("kopi.jobs.inserted"));
    }

    [Fact]
    public void A_missing_builder_is_refused()
    {
        Assert.Throws<ArgumentNullException>(() => KopiQueueTracerProviderBuilderExtensions.AddKopiQueueInstrumentation(null!));
        Assert.Throws<ArgumentNullException>(() => KopiQueueMeterProviderBuilderExtensions.AddKopiQueueInstrumentation(null!));
    }

    private static async Task InsertAsync()
    {
        var driver = new KopiClientTests.RecordingDriver { Capabilities = new DriverCapabilities { ListenNotify = false, BulkCopy = false } };
        var client = new KopiClient(driver, new KopiClientOptions { ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default) });
        await client.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);
    }

    private sealed class SpanExporter : BaseExporter<Activity>
    {
        private readonly ConcurrentQueue<string> _names = new();

        public IReadOnlyList<string> Names => [.. _names];

        public override ExportResult Export(in Batch<Activity> batch)
        {
            foreach (var span in batch)
            {
                _names.Enqueue(span.OperationName);
            }

            return ExportResult.Success;
        }
    }

    private sealed class MetricExporter : BaseExporter<Metric>
    {
        private readonly ConcurrentQueue<string> _names = new();

        public IReadOnlyList<string> Names => [.. _names];

        public override ExportResult Export(in Batch<Metric> batch)
        {
            foreach (var metric in batch)
            {
                _names.Enqueue(metric.Name);
            }

            return ExportResult.Success;
        }
    }
}

[CollectionDefinition(nameof(ProcessWideListenerTests), DisableParallelization = true)]
public sealed class ProcessWideListenerTests;

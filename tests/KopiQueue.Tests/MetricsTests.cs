using System.Diagnostics.Metrics;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using KopiQueue.Serialization;
using KopiQueue.TestInfrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace KopiQueue.Tests;

/// <summary>The client's metrics (plan task 6.4: FR-OBS-03).</summary>
public sealed class MetricsTests
{
    private const string Ping = "db.system.name=testdb,kind=ping,queue=default";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Every_insert_path_counts_its_jobs_by_queue_and_kind()
    {
        using var metrics = new MetricsRecorder();
        var client = Client(new KopiClientTests.RecordingDriver { Capabilities = Capabilities("testdb") }, metrics);

        await client.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);
        await client.InsertManyAsync(
            [new(new RebuildIndexArgs("a")), new(new RebuildIndexArgs("b")), new(new RebuildIndexArgs("c"), new InsertOptions { Queue = "slow" })], cancellationToken: Ct);
        await client.InsertManyFastAsync([new(new RebuildIndexArgs("a")), new(new RebuildIndexArgs("b"))], cancellationToken: Ct);

        Assert.Equal(
            new Dictionary<string, double>
            {
                ["db.system.name=testdb,kind=rebuild_index,queue=default"] = 5,
                ["db.system.name=testdb,kind=rebuild_index,queue=slow"] = 1,
            },
            metrics.Totals("kopi.jobs.inserted"));
    }

    [Fact]
    public async Task Duplicates_and_failed_inserts_are_not_counted()
    {
        using var metrics = new MetricsRecorder();
        var duplicates = Client(new KopiClientTests.RecordingDriver { SkipAsDuplicate = true }, metrics);
        var failing = Client(new KopiClientTests.RecordingDriver { FailWith = new TimeoutException() }, metrics);

        await duplicates.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);
        await duplicates.InsertManyAsync([new(new RebuildIndexArgs("a"))], cancellationToken: Ct);
        await Assert.ThrowsAsync<TimeoutException>(() => failing.InsertManyAsync([new(new RebuildIndexArgs("a"))], cancellationToken: Ct));

        Assert.Empty(metrics.Of("kopi.jobs.inserted"));
    }

    [Fact]
    public async Task A_driver_that_names_no_database_leaves_the_tag_out()
    {
        using var metrics = new MetricsRecorder();

        await Client(new KopiClientTests.RecordingDriver(), metrics).InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Equal("kind=rebuild_index,queue=default", Assert.Single(metrics.Of("kopi.jobs.inserted")).Tags);
    }

    [Fact]
    public void A_started_attempt_counts_and_records_how_long_its_job_waited()
    {
        using var recorder = new MetricsRecorder();
        var metrics = new KopiMetrics(recorder, "testdb");

        metrics.Started(EventTests.Row(scheduledAt: EventTests.Now.AddSeconds(-3), attemptedAt: EventTests.Now.AddSeconds(-1)));
        metrics.Started(EventTests.Row(scheduledAt: EventTests.Now.AddSeconds(5))); // fetched early

        Assert.Equal(2, recorder.Totals("kopi.jobs.started")[Ping]);
        Assert.Equal([(2, Ping), (0, Ping)], recorder.Of("kopi.job.queue_latency").Select(r => (r.Value, r.Tags)));
    }

    [Theory]
    [InlineData("completed", JobState.Completed, JobState.Completed, "completed")]
    [InlineData("failed", JobState.Retryable, JobState.Retryable, "failed")]
    [InlineData("failed", JobState.Discarded, JobState.Discarded, "failed", "discarded")]
    [InlineData("cancelled", JobState.Cancelled, JobState.Cancelled, "cancelled")]
    [InlineData("failed", JobState.Retryable, JobState.Cancelled, "cancelled")] // cancelled from outside while it ran
    [InlineData("snoozed", JobState.Scheduled, JobState.Scheduled, "snoozed")]
    [InlineData("interrupted", JobState.Available, JobState.Available)]
    public void A_stored_outcome_is_counted_and_timed(string outcome, JobState written, JobState stored, params string[] counted)
    {
        using var recorder = new MetricsRecorder();

        new KopiMetrics(recorder, "testdb").Completed([new(EventTests.Completion(outcome, written), EventTests.Row(stored))]);

        string[] all = ["completed", "failed", "cancelled", "snoozed", "discarded"];
        Assert.Equal(counted, all.Where(name => recorder.Totals($"kopi.jobs.{name}").GetValueOrDefault(Ping) == 1));
        Assert.Equal(counted.Length, all.Sum(name => recorder.Of($"kopi.jobs.{name}").Count));
        Assert.Equal(
            counted.Take(1).Select(name => (4.0, $"db.system.name=testdb,kind=ping,outcome={name},queue=default")),
            recorder.Of("kopi.job.duration").Select(r => (r.Value, r.Tags)));
    }

    [Fact]
    public void A_batch_records_its_size_including_jobs_that_were_no_longer_running()
    {
        using var recorder = new MetricsRecorder();
        var done = EventTests.Completion("completed", JobState.Completed);

        new KopiMetrics(recorder, "testdb").Completed([new(done, EventTests.Row(JobState.Completed)), new(done, null)]);

        Assert.Equal(new RecordedMetric("kopi.completer.batch_size", 2, "db.system.name=testdb"), Assert.Single(recorder.Of("kopi.completer.batch_size")));
        Assert.Equal(1, recorder.Totals("kopi.jobs.completed")[Ping]);
    }

    [Fact]
    public void Clients_that_share_a_meter_report_one_value_for_each_queue_and_database()
    {
        using var recorder = new MetricsRecorder();
        var first = new KopiMetrics(recorder, "one");
        var second = new KopiMetrics(recorder, "one");
        var other = new KopiMetrics(recorder, "two");

        using var a = first.Observe(() => false, () => [("default", 2), ("slow", 1)]);
        using var c = other.Observe(() => false, () => [("default", 7)]);
        using (second.Observe(() => true, () => [("default", 3)]))
        {
            Assert.Equal(
                new Dictionary<string, double> { ["db.system.name=one,queue=default"] = 5, ["db.system.name=one,queue=slow"] = 1, ["db.system.name=two,queue=default"] = 7 },
                recorder.Observe("kopi.workers.active"));
            Assert.Equal(new Dictionary<string, double> { ["db.system.name=one"] = 1, ["db.system.name=two"] = 0 }, recorder.Observe("kopi.leader.is_leader"));
        }

        Assert.Equal(2, recorder.Observe("kopi.workers.active")["db.system.name=one,queue=default"]);
        Assert.Equal(0, recorder.Observe("kopi.leader.is_leader")["db.system.name=one"]);
    }

    [Fact]
    public void Clients_that_share_a_meter_report_their_unstored_outcomes_together_and_the_oldest_of_them()
    {
        using var recorder = new MetricsRecorder();
        var (first, second, other) = (new KopiMetrics(recorder, "one"), new KopiMetrics(recorder, "one"), new KopiMetrics(recorder, "two"));

        using var a = first.Observe(() => false, () => [], () => (3, TimeSpan.FromSeconds(2)));
        using var b = second.Observe(() => false, () => [], () => (4, TimeSpan.FromSeconds(90)));
        using var c = other.Observe(() => false, () => []);

        Assert.Equal(new Dictionary<string, double> { ["db.system.name=one"] = 7, ["db.system.name=two"] = 0 }, recorder.Observe("kopi.completions.pending"));
        Assert.Equal(new Dictionary<string, double> { ["db.system.name=one"] = 90, ["db.system.name=two"] = 0 }, recorder.Observe("kopi.completions.oldest_age"));
    }

    [Fact]
    public async Task A_client_reports_its_workers_and_leadership_only_while_it_works()
    {
        using var metrics = new MetricsRecorder();
        var client = new KopiClient(new KopiClientLifecycleTests.IdleDriver { Capabilities = Capabilities("testdb") }, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["a"] = new() { MaxWorkers = 1 }, ["b"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(new KopiClientLifecycleTests.NoopWorker()),
            ArgsSerializer = KopiClientLifecycleTests.Json,
            MeterFactory = metrics,
        });
        Assert.Empty(metrics.Observe("kopi.workers.active"));

        await client.StartAsync(Ct);
        Assert.Equal(
            new Dictionary<string, double> { ["db.system.name=testdb,queue=a"] = 0, ["db.system.name=testdb,queue=b"] = 0 },
            metrics.Observe("kopi.workers.active"));
        Assert.Equal(new Dictionary<string, double> { ["db.system.name=testdb"] = 0 }, metrics.Observe("kopi.leader.is_leader"));
        Assert.Equal(new Dictionary<string, double> { ["db.system.name=testdb"] = 0 }, metrics.Observe("kopi.completions.pending"));
        Assert.Equal(new Dictionary<string, double> { ["db.system.name=testdb"] = 0 }, metrics.Observe("kopi.completions.oldest_age"));

        await client.StopAsync(Ct);
        Assert.Empty(metrics.Observe("kopi.completions.pending"));
        Assert.Empty(metrics.Observe("kopi.workers.active"));
        Assert.Empty(metrics.Observe("kopi.leader.is_leader"));
    }

    [Fact]
    public void Each_meter_has_one_set_of_instruments()
    {
        using var recorder = new MetricsRecorder();

        Assert.Same(KopiInstruments.For(null), KopiInstruments.For(null));
        Assert.Same(KopiInstruments.For(recorder), KopiInstruments.For(recorder));
        Assert.NotSame(KopiInstruments.For(null), KopiInstruments.For(recorder));
        Assert.Equal(KopiQueueDiagnostics.MeterName, KopiInstruments.For(null).Inserted.Meter.Name);
        Assert.DoesNotContain('+', KopiInstruments.For(null).Inserted.Meter.Version!);
    }

    [Fact]
    public async Task A_hosted_client_uses_the_applications_meter_factory()
    {
        using var metrics = new MetricsRecorder();
        var builder = Host.CreateEmptyApplicationBuilder(null);
        builder.Services.AddSingleton<IMeterFactory>(metrics);
        builder.Services.AddKopiQueue(kq => kq.UseDriver(_ => new KopiClientTests.RecordingDriver())
            .UseArgsSerializer(new SystemTextJsonArgsSerializer(WebJsonContext.Default)));
        using var host = builder.Build();

        await host.Services.GetRequiredService<IKopiClient>().InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Single(metrics.Of("kopi.jobs.inserted"));
    }

    private static KopiClient Client(IKopiDriver driver, IMeterFactory metrics) =>
        new(driver, new KopiClientOptions { ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default), MeterFactory = metrics });

    private static DriverCapabilities Capabilities(string system) => new() { ListenNotify = false, BulkCopy = false, DatabaseSystem = system };
}

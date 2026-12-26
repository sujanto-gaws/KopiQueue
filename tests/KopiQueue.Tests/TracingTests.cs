using System.Diagnostics;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using KopiQueue.Serialization;
using KopiQueue.TestInfrastructure;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>Insert and maintenance spans, and the trace context saved with jobs (plan task 6.4: FR-OBS-04).</summary>
public sealed class TracingTests
{
    private const string TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    /// <summary>Unique to each test, so that its recorder sees only its own spans.</summary>
    private readonly string _system = "db-" + Guid.NewGuid().ToString("N");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("one")]
    [InlineData("many")]
    [InlineData("fast")]
    public async Task Every_insert_path_has_a_span_whose_context_is_saved_with_its_jobs(string path)
    {
        using var spans = new SpanRecorder("db.system.name", _system);
        using var caller = Caller();
        caller.TraceStateString = "vendor=a";
        var (driver, client) = Create();

        await InsertAsync(client, path);

        var span = Assert.Single(spans.Spans);
        Assert.Equal(("kopi.insert", ActivityKind.Producer, caller.SpanId, caller.TraceId), (span.OperationName, span.Kind, span.ParentSpanId, span.TraceId));
        Assert.Equal(
            ("kopiqueue", "insert", "send", "default", "rebuild_index"),
            (Tag(span, "messaging.system"), Tag(span, "messaging.operation.name"), Tag(span, "messaging.operation.type"),
                Tag(span, "messaging.destination.name"), Tag(span, "kopi.job.kind")));
        Assert.Equal(path == "one" ? "1" : null, Tag(span, "messaging.message.id"));
        Assert.Equal(path == "one" ? null : 2, Tag(span, "messaging.batch.message_count"));
        Assert.Equal(ActivityStatusCode.Unset, span.Status);
        Assert.Same(caller, Activity.Current);
        Assert.All(driver.Inserts, job =>
        {
            var metadata = JsonNode.Parse(job.MetadataJson)!.AsObject();
            Assert.Equal((span.Id, "vendor=a", 2), (metadata["traceparent"]!.GetValue<string>(), metadata["tracestate"]!.GetValue<string>(), metadata.Count));
        });
    }

    [Fact]
    public async Task A_mixed_batch_names_neither_a_queue_nor_a_kind()
    {
        using var spans = new SpanRecorder("db.system.name", _system);
        var (_, client) = Create();

        await client.InsertManyAsync(
            [new(new RebuildIndexArgs("a")), new(new ResizeArgs(7), new InsertOptions { Queue = "slow" })], cancellationToken: Ct);

        var span = Assert.Single(spans.Spans);
        Assert.Equal((null, null, 2), (Tag(span, "messaging.destination.name"), Tag(span, "kopi.job.kind"), Tag(span, "messaging.batch.message_count")));
    }

    [Fact]
    public async Task Without_a_listener_the_callers_own_context_is_saved()
    {
        using var caller = Caller();
        var (driver, client) = Create();

        await InsertAsync(client, "one");

        Assert.Equal($$"""{"traceparent":"{{caller.Id}}"}""", Assert.Single(driver.Inserts).MetadataJson);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Without_a_w3c_trace_the_metadata_is_left_alone(bool hierarchical)
    {
        using var caller = hierarchical ? new Activity("caller").SetIdFormat(ActivityIdFormat.Hierarchical).Start() : null;
        var (driver, client) = Create();

        await InsertAsync(client, "many");

        Assert.All(driver.Inserts, job => Assert.Equal("{}", job.MetadataJson));
    }

    [Fact]
    public async Task The_context_joins_the_jobs_own_metadata_and_never_replaces_its_traceparent()
    {
        using var caller = Caller();
        var (driver, client) = Create();

        await client.InsertManyAsync(
            [
                new(new RebuildIndexArgs("a"), new InsertOptions { Metadata = new JsonObject { ["tenant"] = "acme", ["tracestate"] = "stale=1" } }),
                new(new RebuildIndexArgs("b"), new InsertOptions { Metadata = new JsonObject { ["traceparent"] = TraceParent, ["tracestate"] = "theirs=1" } }),
            ],
            cancellationToken: Ct);

        Assert.Equal($$"""{"tenant":"acme","traceparent":"{{caller.Id}}"}""", driver.Inserts[0].MetadataJson);
        Assert.Equal($$"""{"traceparent":"{{TraceParent}}","tracestate":"theirs=1"}""", driver.Inserts[1].MetadataJson);
    }

    [Fact]
    public async Task The_job_links_to_the_insert_even_when_middleware_has_a_span_of_its_own()
    {
        using var spans = new SpanRecorder("db.system.name", _system);
        using var caller = Caller();
        ActivitySpanId middleware = default;
        var (driver, client) = Create(new LambdaMiddleware(async (_, next, ct) =>
        {
            using var own = new Activity("middleware").Start();
            middleware = own.SpanId;
            await next(ct);
        }));

        await InsertAsync(client, "one");

        var span = Assert.Single(spans.Spans);
        Assert.Equal(middleware, span.ParentSpanId);
        Assert.Equal(span.Id, JsonNode.Parse(Assert.Single(driver.Inserts).MetadataJson)!["traceparent"]!.GetValue<string>());
    }

    [Fact]
    public async Task The_context_does_not_change_a_jobs_unique_key()
    {
        var (driver, client) = Create();
        var options = new InsertOptions { Unique = new UniqueOptions { ByArgs = true } };

        await client.InsertAsync(new RebuildIndexArgs("a"), options, Ct);
        using (Caller())
        {
            await client.InsertAsync(new RebuildIndexArgs("a"), options, Ct);
        }

        Assert.NotEqual(driver.Inserts[0].MetadataJson, driver.Inserts[1].MetadataJson);
        Assert.NotNull(driver.Inserts[0].UniqueKey);
        Assert.Equal((driver.Inserts[0].UniqueStates, Convert.ToHexString(driver.Inserts[0].UniqueKey!)),
            (driver.Inserts[1].UniqueStates, Convert.ToHexString(driver.Inserts[1].UniqueKey!)));
    }

    [Fact]
    public async Task A_failed_insert_marks_its_span()
    {
        using var spans = new SpanRecorder("db.system.name", _system);
        var (driver, client) = Create();
        driver.FailWith = new TimeoutException("too slow");

        await Assert.ThrowsAsync<TimeoutException>(() => InsertAsync(client, "many"));

        var span = Assert.Single(spans.Spans);
        Assert.Equal((ActivityStatusCode.Error, "too slow", "System.TimeoutException"), (span.Status, span.StatusDescription, Tag(span, "error.type")));
        Assert.Equal("exception", Assert.Single(span.Events).Name);
    }

    [Fact]
    public async Task With_RedactErrors_a_failed_insert_or_maintenance_batch_reports_only_its_exceptions_type()
    {
        using var spans = new SpanRecorder("db.system.name", _system);
        var driver = new KopiClientTests.RecordingDriver
        {
            Capabilities = new DriverCapabilities { ListenNotify = false, BulkCopy = false, DatabaseSystem = _system },
            FailWith = new TimeoutException("too slow for tenant acme"),
        };
        var client = new KopiClient(driver, new KopiClientOptions { ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default), RedactErrors = true });
        var time = new FakeTimeProvider(); // never advanced: the loop stays in its wait
        var service = new MaintenanceHostTests.FakeService(time, "cleaner") { Fails = true };
        await using var host = new MaintenanceHost([service], timeProvider: time, tracing: new KopiTracing(_system, redactErrors: true));

        await Assert.ThrowsAsync<TimeoutException>(() => InsertAsync(client, "many")); // the caller still gets the exception itself
        await host.OnLeadershipChangedAsync(true, Ct);
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (spans.Spans.Count < 2)
        {
            Assert.True(DateTime.UtcNow < limit, "No maintenance span ended within 10 s.");
            await Task.Delay(10, Ct);
        }

        Assert.Equal(
            [
                (ActivityStatusCode.Error, "System.TimeoutException: the message and stack trace were withheld, because RedactErrors is on.", "System.TimeoutException"),
                (ActivityStatusCode.Error, "System.InvalidOperationException: the message and stack trace were withheld, because RedactErrors is on.", "System.InvalidOperationException"),
            ],
            spans.Spans.Select(span => (span.Status, span.StatusDescription, Tag(span, "error.type") as string)));
        Assert.All(spans.Spans, span => Assert.DoesNotContain(
            Assert.Single(span.Events).Tags, t => t.Key == "exception.stacktrace" || (t.Value as string)?.Contains("acme", StringComparison.Ordinal) == true));
    }

    [Fact]
    public async Task Periodic_jobs_link_to_the_leaders_insert_and_keep_their_tick_key()
    {
        var plain = await InsertTickAsync(_system);
        using var spans = new SpanRecorder("db.system.name", _system);

        JobInsertParams traced;
        using (new Activity("maintenance").SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            traced = await InsertTickAsync(_system);
        }

        var metadata = JsonNode.Parse(traced.MetadataJson)!;
        Assert.Equal((Assert.Single(spans.Spans).Id, true), (metadata["traceparent"]!.GetValue<string>(), metadata["periodic"]!.GetValue<bool>()));
        Assert.Equal("""{"periodic":true}""", plain.MetadataJson);
        Assert.NotNull(plain.UniqueKey);
        Assert.Equal(plain.UniqueKey, traced.UniqueKey);
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("""{"traceparent":7}""")]
    [InlineData("""{"traceparent":"not a trace"}""")]
    [InlineData("""{"nested":{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}}""")]
    [InlineData("""["traceparent"]""")]
    [InlineData("traceparent")]
    public void Metadata_without_a_valid_context_has_none(string metadata) => Assert.Null(KopiTracing.InsertContextOf(metadata));

    [Fact]
    public void The_saved_context_is_read_back_as_remote()
    {
        var context = KopiTracing.InsertContextOf($$"""{"traceparent":"{{TraceParent}}","tracestate":"vendor=a"}""")!.Value;

        Assert.Equal(
            ("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331", "vendor=a", true),
            (context.TraceId.ToHexString(), context.SpanId.ToHexString(), context.TraceState, context.IsRemote));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Each_maintenance_batch_has_a_span_that_ends_before_the_wait(bool fails)
    {
        using var spans = new SpanRecorder("db.system.name", _system);
        var time = new FakeTimeProvider(); // never advanced: the loop stays in its wait
        var service = new MaintenanceHostTests.FakeService(time, "cleaner") { Handles = 3, Fails = fails };
        await using var host = new MaintenanceHost([service], timeProvider: time, tracing: new KopiTracing(_system));

        await host.OnLeadershipChangedAsync(true, Ct);
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (spans.Spans.Count == 0)
        {
            Assert.True(DateTime.UtcNow < limit, "No span ended within 10 s.");
            await Task.Delay(10, Ct);
        }

        var span = Assert.Single(spans.Spans);
        Assert.Equal(
            ("kopi.maintenance.cleaner", ActivityKind.Internal, "cleaner"),
            (span.OperationName, span.Kind, Tag(span, "kopi.maintenance.service")));
        Assert.Equal(fails ? null : 3, Tag(span, "kopi.maintenance.handled"));
        Assert.Equal(fails ? ActivityStatusCode.Error : ActivityStatusCode.Unset, span.Status);
    }

    [Fact]
    public async Task Work_does_not_join_the_trace_that_started_the_client()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["a"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(new KopiClientLifecycleTests.NoopWorker()),
            ArgsSerializer = KopiClientLifecycleTests.Json,
            FetchPollInterval = TimeSpan.FromMilliseconds(20),
        });
        using var caller = Caller();

        await client.StartAsync(Ct);
        var current = Activity.Current;
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (driver.Fetches == 0)
        {
            Assert.True(DateTime.UtcNow < limit, "Nothing was fetched within 10 s.");
            await Task.Delay(10, Ct);
        }

        await client.StopAsync(Ct);

        Assert.Same(caller, current);
        Assert.False(driver.FetchedInActivity);
    }

    private static Activity Caller() => new Activity("caller").SetIdFormat(ActivityIdFormat.W3C).Start();

    private static object? Tag(Activity span, string name) => span.GetTagItem(name);

    private static async Task InsertAsync(KopiClient client, string path)
    {
        InsertRequest[] two = [new(new RebuildIndexArgs("a")), new(new RebuildIndexArgs("b"))];
        await (path switch
        {
            "one" => client.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct),
            "many" => client.InsertManyAsync(two, cancellationToken: Ct),
            _ => (Task)client.InsertManyFastAsync(two, cancellationToken: Ct),
        });
    }

    private static async Task<JobInsertParams> InsertTickAsync(string system)
    {
        var driver = new KopiClientTests.RecordingDriver();
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 11, 29, 12, 0, 30, TimeSpan.Zero)); // between ticks: nothing to catch up
        var client = new KopiClient(driver, new KopiClientOptions
        {
            ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default),
            TimeProvider = time,
            PeriodicJobs = [new PeriodicJob(PeriodicSchedule.Every(TimeSpan.FromMinutes(1)), () => new InsertRequest(new RebuildIndexArgs("a")))],
        });
        var enqueuer = new PeriodicEnqueuer(
            driver, client.PeriodicJobs, client.Prepare, new PeriodicEnqueuerOptions { CatchUpWindow = TimeSpan.FromSeconds(1) },
            timeProvider: time, tracing: new KopiTracing(system));
        await enqueuer.RunBatchAsync(Ct);
        time.Advance(TimeSpan.FromMinutes(1));
        await enqueuer.RunBatchAsync(Ct);
        return Assert.Single(driver.Inserts);
    }

    private (KopiClientTests.RecordingDriver Driver, KopiClient Client) Create(params IJobInsertMiddleware[] middleware)
    {
        var driver = new KopiClientTests.RecordingDriver
        {
            Capabilities = new DriverCapabilities { ListenNotify = false, BulkCopy = false, DatabaseSystem = _system },
        };
        return (driver, new KopiClient(driver, new KopiClientOptions
        {
            ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default),
            InsertMiddleware = middleware,
        }));
    }

    private sealed class LambdaMiddleware(Func<InsertContext, Func<CancellationToken, Task>, CancellationToken, Task> invoke) : IJobInsertMiddleware
    {
        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken) =>
            invoke(context, next, cancellationToken);
    }
}

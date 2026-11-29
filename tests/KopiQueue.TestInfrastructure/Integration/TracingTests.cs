using System.Diagnostics;
using System.Text.Json.Nodes;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>Traces from insert to execution on a real database (plan task 6.4: FR-OBS-04).</summary>
public abstract class TracingTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private const string Queue = "traced";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_jobs_attempts_link_to_its_insert_through_the_stored_metadata()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        using var spans = new SpanRecorder("kopi.job.kind", "traced", "periodically_traced");
        var client = new KopiClient(schema.Driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [Queue] = new() { MaxWorkers = 4 } },
            Workers = new WorkerRegistry().Add(new TracedWorker()).Add(new PeriodicallyTracedWorker()),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
            ElectInterval = TimeSpan.FromMilliseconds(500),
            PeriodicJobs =
            [
                // Only the insert on start: 31 February has no ticks. With a tick shortly before or during the test, the
                // leader would insert that too.
                new PeriodicJob(
                    PeriodicSchedule.Cron("0 0 31 2 *"),
                    () => new InsertRequest(new PeriodicallyTracedArgs(), new InsertOptions { Queue = Queue })) { RunOnStart = true },
            ],
        });

        ActivityTraceId startup;
        using (var starting = Start("startup"))
        {
            startup = starting.TraceId;
            await client.StartAsync(Ct);
        }

        long id;
        ActivityTraceId request;
        try
        {
            using (var caller = Start("request"))
            {
                request = caller.TraceId;
                id = (await client.InsertAsync(new TracedArgs(), new InsertOptions { Queue = Queue }, Ct)).Job.Id;
            }

            var limit = DateTime.UtcNow.AddSeconds(30);
            while (Processed(spans, "traced").Count < 2 || Processed(spans, "periodically_traced").Count < 1)
            {
                Assert.True(DateTime.UtcNow < limit, $"Only {spans.Spans.Count} spans ended within 30 s.");
                await Task.Delay(20, Ct);
            }
        }
        finally
        {
            await client.StopAsync(Ct);
        }

        var job = (await schema.JobsAsync(Ct)).Single(j => j.Id == id);
        foreach (var (kind, trace) in new[] { ("traced", (ActivityTraceId?)request), ("periodically_traced", null) })
        {
            var insert = Assert.Single(spans.Spans, s => s.OperationName == "kopi.insert" && Equals(s.GetTagItem("kopi.job.kind"), kind));
            Assert.Equal(schema.Driver.Capabilities.DatabaseSystem, insert.GetTagItem("db.system.name"));
            Assert.Equal(trace ?? insert.TraceId, insert.TraceId);
            Assert.All(Processed(spans, kind), attempt =>
            {
                Assert.Equal(insert.Context.SpanId, Assert.Single(attempt.Links).Context.SpanId);
                Assert.Equal(default, attempt.ParentSpanId);
            });
        }

        Assert.Equal(["failed", "completed"], Processed(spans, "traced").Select(s => s.GetTagItem("kopi.job.outcome")));
        Assert.Contains(request.ToHexString(), JsonNode.Parse(job.MetadataJson)!["traceparent"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.DoesNotContain(spans.Spans, s => s.TraceId == startup);
    }

    private static Activity Start(string name) => new Activity(name).SetIdFormat(ActivityIdFormat.W3C).Start();

    private static List<Activity> Processed(SpanRecorder spans, string kind) => [.. spans.Spans.Where(s => s.OperationName == $"kopi.process {kind}")];

    [JobKind("traced")]
    public sealed record TracedArgs : IJobArgs;

    [JobKind("periodically_traced")]
    public sealed record PeriodicallyTracedArgs : IJobArgs;

    private sealed class TracedWorker : Worker<TracedArgs>
    {
        public override Task WorkAsync(Job<TracedArgs> job, CancellationToken cancellationToken) =>
            job.Attempt == 1 ? throw new InvalidOperationException("the first attempt fails") : Task.CompletedTask;

        public override TimeSpan? NextRetry(Job<TracedArgs> job) => TimeSpan.Zero;
    }

    private sealed class PeriodicallyTracedWorker : Worker<PeriodicallyTracedArgs>
    {
        public override Task WorkAsync(Job<PeriodicallyTracedArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>Metrics of a working client on a real database (plan task 6.4: FR-OBS-03).</summary>
public abstract class MetricsTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private const string Queue = "measured";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_working_client_measures_its_jobs_from_insert_to_outcome()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        using var metrics = new MetricsRecorder();
        var worker = new MeasuredWorker();
        var client = new KopiClient(schema.Driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [Queue] = new() { MaxWorkers = 4 } },
            Workers = new WorkerRegistry().Add(worker),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
            ElectInterval = TimeSpan.FromMilliseconds(500),
            MeterFactory = metrics,
            PeriodicJobs =
            [
                // Only the insert on start: 31 February has no ticks. With a tick shortly before or during the test, the
                // leader would insert that too.
                new PeriodicJob(
                    PeriodicSchedule.Cron("0 0 31 2 *"),
                    () => new InsertRequest(new PeriodicallyMeasuredArgs(), new InsertOptions { Queue = "unworked" })) { RunOnStart = true },
            ],
        });
        var system = $"db.system.name={schema.Driver.Capabilities.DatabaseSystem}";
        var tags = $"{system},kind=measured,queue={Queue}";
        await client.StartAsync(Ct);
        try
        {
            await client.InsertAsync(new MeasuredArgs(Wait: true), new InsertOptions { Queue = Queue }, Ct);
            await worker.Waiting.Task.WaitAsync(TimeSpan.FromSeconds(20), Ct);
            Assert.Equal(new Dictionary<string, double> { [$"{system},queue={Queue}"] = 1 }, metrics.Observe("kopi.workers.active"));

            await client.InsertAsync(new MeasuredArgs(Wait: false), new InsertOptions { Queue = Queue }, Ct);
            await UntilAsync(() => metrics.Of("kopi.jobs.failed").Count > 0);
            worker.Finish.TrySetResult();
            await UntilAsync(() => metrics.Of("kopi.jobs.completed").Count > 0);
            await UntilAsync(() => metrics.Observe("kopi.leader.is_leader").GetValueOrDefault(system) == 1);
            await UntilAsync(() => metrics.Of("kopi.jobs.inserted").Count == 3);
            await UntilAsync(() => metrics.Of("kopi.maintenance.duration").Any(r => r.Tags == $"{system},service=rescuer"));
            await UntilAsync(() => metrics.Observe("kopi.completions.pending").GetValueOrDefault(system, -1) == 0);
            Assert.Equal(0, metrics.Observe("kopi.completions.oldest_age")[system]);
        }
        finally
        {
            worker.Finish.TrySetResult();
            await client.StopAsync(Ct);
        }

        Assert.Equal(
            new Dictionary<string, double> { [tags] = 2, [$"{system},kind=periodically_measured,queue=unworked"] = 1 },
            metrics.Totals("kopi.jobs.inserted"));
        Assert.Equal(2, metrics.Totals("kopi.jobs.started")[tags]);
        Assert.Equal((1, 1), (metrics.Totals("kopi.jobs.completed")[tags], metrics.Totals("kopi.jobs.failed")[tags]));
        Assert.Equal(
            [$"{system},kind=measured,outcome=completed,queue={Queue}", $"{system},kind=measured,outcome=failed,queue={Queue}"],
            metrics.Of("kopi.job.duration").Select(r => r.Tags).Order(StringComparer.Ordinal));
        Assert.All(metrics.Of("kopi.job.queue_latency"), r => Assert.InRange(r.Value, 0, 20));
        Assert.Equal(2, metrics.Totals("kopi.completer.batch_size")[system]);
        Assert.Empty(metrics.Observe("kopi.workers.active"));
        Assert.Empty(metrics.Observe("kopi.completions.pending"));
        Assert.Empty(metrics.Of("kopi.completions.write_failures"));
        Assert.Empty(metrics.Of("kopi.completions.abandoned"));
        Assert.All(metrics.Of("kopi.maintenance.duration"), r => Assert.InRange(r.Value, 0, 20));
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(20);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 20 s.");
            await Task.Delay(20, Ct);
        }
    }

    [JobKind("measured")]
    public sealed record MeasuredArgs(bool Wait) : IJobArgs;

    [JobKind("periodically_measured")]
    public sealed record PeriodicallyMeasuredArgs : IJobArgs;

    private sealed class MeasuredWorker : Worker<MeasuredArgs>
    {
        public TaskCompletionSource Waiting { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Finish { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task WorkAsync(Job<MeasuredArgs> job, CancellationToken cancellationToken)
        {
            if (!job.Args.Wait)
            {
                throw new InvalidOperationException("not today");
            }

            Waiting.TrySetResult();
            await Finish.Task.WaitAsync(cancellationToken);
        }

        public override TimeSpan? NextRetry(Job<MeasuredArgs> job) => TimeSpan.FromMinutes(10);
    }
}

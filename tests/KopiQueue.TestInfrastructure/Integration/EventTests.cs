using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>Event subscriptions on a real database (plan task 6.3: FR-OBS-01).</summary>
public abstract class EventTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private const string Queue = "observed";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_subscription_sees_each_stored_outcome_and_the_queues_pauses_and_ends_when_the_client_stops()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [Queue] = new() { MaxWorkers = 4 } },
            Workers = new WorkerRegistry().Add(new ObservedWorker()),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
        });
        using var jobs = client.Subscribe(KopiEventKind.JobCompleted, KopiEventKind.JobFailed, KopiEventKind.JobCancelled, KopiEventKind.JobSnoozed);
        using var queues = client.Subscribe(KopiEventKind.QueuePaused, KopiEventKind.QueueResumed);
        await client.StartAsync(Ct);

        var ids = new Dictionary<long, string>();
        foreach (var what in new[] { "complete", "fail", "cancel", "snooze" })
        {
            ids[(await client.InsertAsync(new ObservedArgs(what), new InsertOptions { Queue = Queue }, Ct)).Job.Id] = what;
        }

        var seen = new Dictionary<string, KopiEvent>();
        using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            timeout.CancelAfter(TimeSpan.FromSeconds(20));
            while (seen.Count < ids.Count)
            {
                var e = await jobs.Reader.ReadAsync(timeout.Token);
                seen[ids[e.Job!.Id]] = e;
            }
        }

        Assert.Equal(
            (KopiEventKind.JobCompleted, KopiEventKind.JobFailed, KopiEventKind.JobCancelled, KopiEventKind.JobSnoozed),
            (seen["complete"].Kind, seen["fail"].Kind, seen["cancel"].Kind, seen["snooze"].Kind));
        Assert.Equal(
            (JobState.Completed, JobState.Retryable, JobState.Cancelled, JobState.Scheduled),
            (seen["complete"].Job!.State, seen["fail"].Job!.State, seen["cancel"].Job!.State, seen["snooze"].Job!.State));
        Assert.Equal("not today", Assert.Single(seen["fail"].Job!.Errors).Error); // the row as stored
        Assert.All(seen.Values, e =>
        {
            Assert.Equal(Queue, e.Queue);
            Assert.InRange(e.Statistics!.QueueWaitDuration, TimeSpan.Zero, TimeSpan.FromSeconds(10));
            Assert.InRange(e.Statistics.CompleteDuration, TimeSpan.Zero, TimeSpan.FromSeconds(10));
        });
        Assert.InRange(seen["complete"].Statistics!.RunDuration, TimeSpan.FromMilliseconds(40), TimeSpan.FromSeconds(10));

        await client.QueuePauseAsync(Queue, new QueuePauseOptions { LocalOnly = true }, Ct);
        await client.QueueResumeAsync(Queue, new QueuePauseOptions { LocalOnly = true }, Ct);
        var paused = await queues.Reader.ReadAsync(Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct);
        var resumed = await queues.Reader.ReadAsync(Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct);
        Assert.Equal((KopiEventKind.QueuePaused, Queue, (JobRow?)null), (paused.Kind, paused.Queue, paused.Job));
        Assert.Equal((KopiEventKind.QueueResumed, Queue), (resumed.Kind, resumed.Queue));

        await client.StopAsync(Ct);

        await jobs.Reader.Completion.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await queues.Reader.Completion.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        Assert.Equal(0, jobs.Dropped);
    }

    [JobKind("observed")]
    public sealed record ObservedArgs(string What) : IJobArgs;

    private sealed class ObservedWorker : Worker<ObservedArgs>
    {
        public override async Task WorkAsync(Job<ObservedArgs> job, CancellationToken cancellationToken)
        {
            switch (job.Args.What)
            {
                case "fail":
                    throw new InvalidOperationException("not today");
                case "cancel":
                    throw JobControl.Cancel("no longer wanted");
                case "snooze":
                    throw JobControl.Snooze(TimeSpan.FromMinutes(10));
                default:
                    await Task.Delay(50, cancellationToken);
                    break;
            }
        }

        public override TimeSpan? NextRetry(Job<ObservedArgs> job) => TimeSpan.FromMinutes(10);
    }
}

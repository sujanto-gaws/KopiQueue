using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// The scheduler on a real database (plan task 3.3: FR-SCH-01, FR-SCH-02, FR-MNT-02; design §5.7): only the leader
/// schedules, and a scheduled job runs soon after it is due.
/// </summary>
public abstract class SchedulerTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    /// <summary>How long a test waits for something to happen.</summary>
    protected static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    /// <summary>How far the database's clock may differ from this one when judging whether a job is due.</summary>
    private static readonly TimeSpan ClockAllowance = TimeSpan.FromMilliseconds(500);

    /// <summary>How late a timer may fire on a loaded machine.</summary>
    private static readonly TimeSpan TimerAllowance = TimeSpan.FromMilliseconds(500);

    /// <summary>The driver's fixture.</summary>
    protected TFixture Fixture => db;

    /// <summary>The current test's cancellation token.</summary>
    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_follower_does_not_schedule_and_the_leader_does_as_soon_as_it_wins()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        await schema.SetLeaderAsync("someone-else", TimeSpan.FromHours(1), Ct);

        var job = (await driver.GetExecutor().JobInsertManyAsync([Due("sched_work", JobState.Scheduled, DateTimeOffset.UtcNow.AddMinutes(-1))], Ct)).Single().Job;
        var worker = new RecordingWorker();
        var client = await StartedAsync(driver, worker, "follower", TimeSpan.FromMilliseconds(200));
        try
        {
            // Many scheduler intervals and election attempts: the follower never promotes the job.
            await Task.Delay(TimeSpan.FromSeconds(1.5), Ct);
            Assert.Equal(JobState.Scheduled, (await driver.GetExecutor().JobGetByIdAsync(job.Id, Ct))!.State);
            Assert.Equal("someone-else", await schema.LeaderAsync(Ct));

            await schema.DeleteLeaderAsync(Ct);

            await worker.Ran.Task.WaitAsync(Timeout, Ct);
            Assert.Equal("follower", await schema.LeaderAsync(Ct));
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task An_insert_only_client_does_not_schedule()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var client = new KopiClient(driver, new KopiClientOptions { SchedulerInterval = TimeSpan.FromMilliseconds(100) });
        await client.StartAsync(Ct);
        try
        {
            var job = await client.InsertAsync(new ScheduledArgs(), new InsertOptions { Queue = "sched_work", ScheduledAt = DateTimeOffset.UtcNow.AddMilliseconds(200) }, Ct);
            Assert.Equal(JobState.Scheduled, job.Job.State);

            await Task.Delay(TimeSpan.FromSeconds(1), Ct);

            Assert.Equal(JobState.Scheduled, (await driver.GetExecutor().JobGetByIdAsync(job.Job.Id, Ct))!.State);
            Assert.Null(await schema.LeaderAsync(Ct));
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    /// <summary>
    /// Checks the scheduler's own timing, not the whole path from due to run (#195). Under a loaded test run, SQL Server
    /// took up to 0.86 s for one scheduling query, and once stalled every query of the client for about 4 s, so it lost
    /// its leadership. A limit on the whole path measured that, not the scheduler.
    /// </summary>
    [Fact]
    public async Task A_job_scheduled_a_few_seconds_ahead_is_made_available_by_the_first_pass_after_it_is_due()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var recorder = new ScheduleRecorder(schema.Driver);
        var interval = TimeSpan.FromSeconds(1);
        var worker = new RecordingWorker();
        var client = await StartedAsync(recorder.Driver, worker, "on-time", interval);
        try
        {
            await schema.WaitForLeaderAsync(l => l is not null, Timeout, Ct);

            var dueAt = DateTimeOffset.UtcNow.AddSeconds(3);
            var job = (await client.InsertAsync(new ScheduledArgs(), new InsertOptions { Queue = "sched_work", ScheduledAt = dueAt }, Ct)).Job;
            Assert.Equal(JobState.Scheduled, job.State);

            string Timeline() =>
                $"Relative to when the job was due: passes {string.Join(", ", recorder.Passes.Select(p => $"{Since(p.Started)} to {Since(p.Ended)} ({(p.Changed is { } c ? $"{c.Count} changed" : "failed")})"))}; "
                + $"elected {string.Join(", ", recorder.Elections.Select(Since))}.";
            string Since(DateTimeOffset at) => $"{(at - dueAt).TotalSeconds:+0.000;-0.000} s";

            // Only a loose limit on the whole path: the database can take seconds.
            await Task.WhenAny(worker.Ran.Task, Task.Delay(dueAt - DateTimeOffset.UtcNow + Timeout, Ct));
            Assert.True(worker.Ran.Task.IsCompleted, $"The job did not run within {Timeout.TotalSeconds} s of being due. {Timeline()}");
            var ranAt = await worker.Ran.Task;
            Assert.True(ranAt - dueAt >= TimeSpan.FromMilliseconds(-100), $"Ran {dueAt - ranAt} before it was due. {Timeline()}");

            var passes = recorder.Passes;
            var took = passes.FirstOrDefault(p => p.Changed?.Contains(job.Id) == true);
            Assert.True(took is not null, $"No scheduling pass made the job available. {Timeline()}");

            // Due is judged by the database's clock, which can differ from this one (#158): only a pass that started well
            // before the job was due must have left it, and only one that started well after must have taken it. (A fetch
            // takes only due jobs, so the run time alone would not show a job made available early.)
            Assert.True(took.Started >= dueAt - ClockAllowance, $"A pass made the job available {(dueAt - took.Started).TotalSeconds:0.000} s before it was due. {Timeline()}");
            var missed = passes.Where(p => p.Started < took.Started && p.Changed is not null && p.Started > dueAt + ClockAllowance).ToList();
            Assert.True(missed.Count == 0, $"{missed.Count} pass(es) started after the job was due and left it scheduled. {Timeline()}");

            // A pass starts the interval ±10% after the previous one ends, and a new term's first pass starts at once.
            var previousEnded = passes.LastOrDefault(p => p.Started < took.Started)?.Ended ?? DateTimeOffset.MinValue;
            var elected = recorder.Elections.LastOrDefault(e => e <= took.Started);
            var from = previousEnded > elected ? previousEnded : elected;
            var waited = took.Started - from;
            Assert.True(
                waited <= (interval * 1.1) + TimerAllowance,
                $"The pass that took the job started {waited.TotalSeconds:0.000} s after {(from == elected ? "the client was elected" : "the previous pass ended")}. {Timeline()}");
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }


    /// <summary>A job of kind <c>scheduled_job</c> in <paramref name="queue"/>.</summary>
    protected static JobInsertParams Due(string queue, JobState state, DateTimeOffset scheduledAt) => new()
    {
        Kind = "scheduled_job",
        ArgsJson = "{}",
        Queue = queue,
        State = state,
        Priority = 1,
        MaxAttempts = 25,
        ScheduledAt = scheduledAt,
    };

    private static async Task<KopiClient> StartedAsync(IKopiDriver driver, RecordingWorker worker, string clientId, TimeSpan schedulerInterval)
    {
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["sched_work"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(worker),
            ClientId = clientId,
            ElectInterval = TimeSpan.FromMilliseconds(200),
            LeaderTtl = TimeSpan.FromSeconds(2),
            SchedulerInterval = schedulerInterval,
        });
        await client.StartAsync(Ct);
        return client;
    }

    [JobKind("scheduled_job")]
    public sealed record ScheduledArgs : IJobArgs;

    private sealed class RecordingWorker : Worker<ScheduledArgs>
    {
        public TaskCompletionSource<DateTimeOffset> Ran { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override Task WorkAsync(Job<ScheduledArgs> job, CancellationToken cancellationToken)
        {
            Ran.TrySetResult(DateTimeOffset.UtcNow);
            return Task.CompletedTask;
        }
    }
}

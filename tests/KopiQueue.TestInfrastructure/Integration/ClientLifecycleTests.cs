using System.Diagnostics;
using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>A working <see cref="KopiClient"/> on a real database: start, pick-up, soft and hard stop (plan task 2.7: FR-HST-03, FR-EXE-03).</summary>
public abstract class ClientLifecycleTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_job_inserted_by_another_client_is_picked_up_through_listen_long_before_the_next_poll()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        Assert.SkipUnless(db.HasNotifications, "The driver has no notifications.");
        var driver = schema.Driver;
        var client = Client(driver, new Work(), o => o with { FetchPollInterval = TimeSpan.FromMinutes(5) });
        await client.StartAsync(Ct);
        try
        {
            await Task.Delay(300, Ct); // the initial fetch has run and the listener is up
            var id = (await new KopiClient(driver).InsertAsync(new LifecycleArgs("complete"), new InsertOptions { Queue = "work" }, Ct)).Job.Id;

            var job = await WaitForStateAsync(driver, id, JobState.Completed, TimeSpan.FromSeconds(10));

            Assert.Equal([client.ClientId], job.AttemptedBy);
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task Poll_only_picks_up_jobs_on_the_next_poll()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var client = Client(driver, new Work(), o => o with { NotificationMode = NotificationMode.PollOnly, FetchPollInterval = TimeSpan.FromMilliseconds(200) });
        await client.StartAsync(Ct);
        try
        {
            var id = (await new KopiClient(driver).InsertAsync(new LifecycleArgs("complete"), new InsertOptions { Queue = "work" }, Ct)).Job.Id;

            await WaitForStateAsync(driver, id, JobState.Completed, TimeSpan.FromSeconds(10));
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task A_soft_stop_waits_for_running_jobs_and_stores_their_outcome()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var work = new Work();
        var client = Client(driver, work);
        var id = (await client.InsertAsync(new LifecycleArgs("gated"), new InsertOptions { Queue = "work" }, Ct)).Job.Id;
        await client.StartAsync(Ct);
        await work.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        var stop = client.StopAsync(Ct);
        await Task.Delay(300, Ct);
        var waited = !stop.IsCompleted;
        work.Release.SetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        Assert.True(waited);
        Assert.False(work.SawCancellation);
        Assert.Equal(JobState.Completed, (await GetAsync(driver, id)).State);
    }

    [Fact]
    public async Task A_hard_stop_cancels_running_jobs_which_are_stored_available_to_run_again()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var work = new Work();
        var client = Client(driver, work);
        var id = (await client.InsertAsync(new LifecycleArgs("gated"), new InsertOptions { Queue = "work" }, Ct)).Job.Id;
        await client.StartAsync(Ct);
        await work.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        using var shutdown = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));

        await client.StopAsync(shutdown.Token).WaitAsync(TimeSpan.FromSeconds(10), Ct);

        AssertInterrupted(work, await GetAsync(driver, id));
    }

    [Fact]
    public async Task The_soft_stop_timeout_turns_a_stop_into_a_hard_stop()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var work = new Work();
        var client = Client(driver, work, o => o with { SoftStopTimeout = TimeSpan.FromMilliseconds(300) });
        var id = (await client.InsertAsync(new LifecycleArgs("gated"), new InsertOptions { Queue = "work" }, Ct)).Job.Id;
        await client.StartAsync(Ct);
        await work.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        await client.StopAsync(Ct).WaitAsync(TimeSpan.FromSeconds(10), Ct);

        AssertInterrupted(work, await GetAsync(driver, id));
    }

    /// <summary>
    /// Closing a queue used to hard stop it again, so a stop waited the grace period once more for each queue, one after
    /// another, and logged the warnings again (#202).
    /// </summary>
    [Fact]
    public async Task A_hard_stop_waits_one_grace_period_for_jobs_that_ignore_it_however_many_queues_there_are()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var (work, log, grace) = (new Stubborn(), new EventLog(), TimeSpan.FromSeconds(2));
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["a"] = new() { MaxWorkers = 1 }, ["b"] = new() { MaxWorkers = 1 }, ["c"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(work),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
            NotificationMode = NotificationMode.PollOnly,
            SoftStopTimeout = TimeSpan.Zero,
            HardStopGrace = grace,
            LoggerFactory = log,
        });
        foreach (var queue in new[] { "a", "b", "c" })
        {
            await client.InsertAsync(new StubbornArgs(), new InsertOptions { Queue = queue }, Ct);
        }

        await client.StartAsync(Ct);
        try
        {
            await work.AllStarted.Task.WaitAsync(TimeSpan.FromSeconds(20), Ct);
            var watch = Stopwatch.StartNew();

            await client.StopAsync(Ct).WaitAsync(TimeSpan.FromSeconds(60), Ct);

            // One grace period, and some time to store outcomes and resign; it was about four grace periods.
            Assert.InRange(watch.Elapsed, grace - TimeSpan.FromMilliseconds(100), 2.5 * grace);
            Assert.Equal((3, 3), (log.Count(2003), log.Count(2004))); // once for each queue
        }
        finally
        {
            work.Release.TrySetResult();
        }
    }

    /// <summary>
    /// A retention or rescue time just over the driver's limit is a configuration error when the client starts (#204). The
    /// longest one works on the database: see the conformance test.
    /// </summary>
    [Theory]
    [InlineData(nameof(KopiClientOptions.RescueStuckJobsAfter))]
    [InlineData(nameof(KopiClientOptions.QueueRetention))]
    [InlineData(nameof(KopiClientOptions.CompletedJobRetention))]
    [InlineData(nameof(KopiClientOptions.CancelledJobRetention))]
    [InlineData(nameof(KopiClientOptions.DiscardedJobRetention))]
    public async Task A_retention_or_rescue_time_just_over_the_drivers_limit_fails_start(string setting)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var tooLong = driver.Capabilities.MaxDuration!.Value + TimeSpan.FromTicks(1);
        TimeSpan? Duration(string name) => name == setting ? tooLong : null;
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["work"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(new Work()),
            RescueStuckJobsAfter = Duration(nameof(KopiClientOptions.RescueStuckJobsAfter)),
            QueueRetention = Duration(nameof(KopiClientOptions.QueueRetention)),
            CompletedJobRetention = Duration(nameof(KopiClientOptions.CompletedJobRetention)),
            CancelledJobRetention = Duration(nameof(KopiClientOptions.CancelledJobRetention)),
            DiscardedJobRetention = Duration(nameof(KopiClientOptions.DiscardedJobRetention)),
        });

        var error = await Assert.ThrowsAsync<KopiQueueConfigurationException>(() => client.StartAsync(Ct));

        Assert.StartsWith($"KopiClientOptions.{setting} must be at most ", error.Message, StringComparison.Ordinal);
        Assert.False(client.IsWorking);
    }

    private static void AssertInterrupted(Work work, JobRow job)
    {
        Assert.True(work.SawCancellation);
        Assert.Equal((JobState.Available, 0), (job.State, job.Attempt)); // River: interrupted, not an error
        Assert.Empty(job.Errors);
        Assert.Null(job.FinalizedAt);
    }

    private static KopiClient Client(IKopiDriver driver, Work work, Func<Settings, Settings>? configure = null)
    {
        var s = (configure ?? (x => x))(new Settings());
        return new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["work"] = new() { MaxWorkers = 5 } },
            Workers = new WorkerRegistry().Add(work),
            FetchPollInterval = s.FetchPollInterval,
            FetchCooldown = TimeSpan.FromMilliseconds(5),
            NotificationMode = s.NotificationMode,
            SoftStopTimeout = s.SoftStopTimeout,
            HardStopGrace = TimeSpan.FromSeconds(5),
        });
    }

    private static async Task<JobRow> WaitForStateAsync(IKopiDriver driver, long id, JobState state, TimeSpan limit)
    {
        var deadline = DateTime.UtcNow + limit;
        while (true)
        {
            var job = await GetAsync(driver, id);
            if (job.State == state)
            {
                return job;
            }

            Assert.True(DateTime.UtcNow < deadline, $"Job {id} is {job.State}, not {state}, after {limit}.");
            await Task.Delay(20, Ct);
        }
    }

    private static async Task<JobRow> GetAsync(IKopiDriver driver, long id) =>
        await driver.GetExecutor().JobGetByIdAsync(id, Ct) ?? throw new InvalidOperationException($"Job {id} is missing.");

    private sealed record Settings
    {
        public TimeSpan FetchPollInterval { get; init; } = TimeSpan.FromMilliseconds(100);

        public NotificationMode NotificationMode { get; init; } = NotificationMode.Auto;

        public TimeSpan? SoftStopTimeout { get; init; }
    }

    [JobKind("lifecycle-stubborn")]
    public sealed record StubbornArgs : IJobArgs;

    /// <summary>Ignores its token until released; <see cref="AllStarted"/> is set once three jobs have started.</summary>
    private sealed class Stubborn : Worker<StubbornArgs>
    {
        private int _started;

        public TaskCompletionSource AllStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task WorkAsync(Job<StubbornArgs> job, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _started) == 3)
            {
                AllStarted.TrySetResult();
            }

            await Release.Task; // ignores the token
        }
    }

    [JobKind("lifecycle")]
    public sealed record LifecycleArgs(string What) : IJobArgs;

    private sealed class Work : Worker<LifecycleArgs>
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool SawCancellation { get; private set; }

        public override async Task WorkAsync(Job<LifecycleArgs> job, CancellationToken cancellationToken)
        {
            if (job.Args.What != "gated")
            {
                return;
            }

            Started.TrySetResult();
            try
            {
                await Release.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                SawCancellation = true;
                throw;
            }
        }
    }
}

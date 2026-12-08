using System.Collections.Concurrent;
using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// Working clients on a real database: timeouts, retries, several clients on one queue, stopping under load and
/// rolling deploys (plan task 2.9: FR-EXE-04, -05, FR-ERR-01..04, FR-HST-03, NFR-REL-01, DQ-3).
/// </summary>
public abstract class ClientIntegrationTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_job_that_outlives_its_timeout_fails_with_a_timeout_error_and_is_retried()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new ScriptedWorker { TimeoutAfter = TimeSpan.FromMilliseconds(200), RetryIn = TimeSpan.FromMinutes(10) };
        var id = await InsertAsync(driver, "hang");

        await using (await StartedAsync(driver, worker))
        {
            var job = await WaitForAsync(driver, id, j => j.State == JobState.Retryable);

            Assert.Equal(1, job.Attempt);
            Assert.Contains("did not finish within its timeout of 00:00:00.2", Assert.Single(job.Errors).Error, StringComparison.Ordinal);
            Assert.True(worker.SawCancellation);
        }
    }

    /// <summary>It must not stay running, because it would only be rescued after its timeout (#202).</summary>
    [Fact]
    public async Task A_job_whose_timeout_is_too_long_for_a_timer_fails_with_an_error_and_is_retried()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new ScriptedWorker { TimeoutAfter = TimeSpan.FromDays(60), RetryIn = TimeSpan.FromMinutes(10) };
        var id = await InsertAsync(driver, "ok");

        await using (await StartedAsync(driver, worker))
        {
            var job = await WaitForAsync(driver, id, j => j.State == JobState.Retryable);

            Assert.Equal(1, job.Attempt);
            Assert.StartsWith("The job's timeout of 60.00:00:00 is too long", Assert.Single(job.Errors).Error, StringComparison.Ordinal);
            Assert.Empty(worker.Ran);
        }
    }

    /// <summary>
    /// Only a leader's scheduler makes a scheduled job available. The second client can only become leader in time if the
    /// first one resigned, because the first one's lease lasts 74 days (#202).
    /// </summary>
    [Fact]
    public async Task Clients_with_every_time_at_its_limit_lead_work_jobs_and_resign_when_they_stop()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;

        // A past leader's expired lease. On PostgreSQL, an empty lease table isn't won until the server has been up for a
        // whole lease (design §5.5), and no test server has been up for 74 days.
        await schema.SetLeaderAsync("past-leader", TimeSpan.FromSeconds(-1), Ct);
        for (var i = 1; i <= 2; i++)
        {
            var inserted = await driver.GetExecutor().JobInsertManyAsync([DueScheduledJob()], Ct);
            var client = new KopiClient(driver, new KopiClientOptions
            {
                Queues = new Dictionary<string, QueueOptions> { ["it"] = new() { MaxWorkers = 5 } },
                Workers = new WorkerRegistry().Add(new ScriptedWorker()),
                ClientId = $"longest-{i}",
                FetchPollInterval = TimeSpan.FromMilliseconds(100),
                JobTimeout = KopiClient.MaxTimerWait,
                SoftStopTimeout = KopiClient.MaxTimerWait,
                HardStopGrace = KopiClient.MaxTimerWait,
                SchedulerInterval = KopiClient.MaxSchedulerInterval,
                ElectInterval = KopiClient.MaxElectInterval,
                LeaderTtl = KopiClient.MaxLeaderTtl,
            });
            await client.StartAsync(Ct);
            await using (new StoppingClient(client))
            {
                var job = await WaitForAsync(driver, inserted[0].Job.Id, j => j.State == JobState.Completed);

                Assert.Equal([$"longest-{i}"], job.AttemptedBy);
            }
        }
    }

    [Fact]
    public async Task A_failing_job_is_retried_until_it_succeeds_with_each_error_recorded()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var id = await InsertAsync(driver, "fail-twice");

        await using (await StartedAsync(driver, new ScriptedWorker { RetryIn = TimeSpan.FromMilliseconds(100) }))
        {
            var job = await WaitForAsync(driver, id, j => j.State == JobState.Completed);

            Assert.Equal(3, job.Attempt);
            Assert.Equal([(1, "attempt 1 failed"), (2, "attempt 2 failed")], job.Errors.Select(e => (e.Attempt, e.Error)));
            Assert.Equal(["test-client", "test-client", "test-client"], job.AttemptedBy);
        }
    }

    [Fact]
    public async Task A_job_that_keeps_failing_is_discarded_after_its_last_attempt()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var id = await InsertAsync(driver, "fail", maxAttempts: 3);

        await using (await StartedAsync(driver, new ScriptedWorker { RetryIn = TimeSpan.FromMilliseconds(100) }))
        {
            var job = await WaitForAsync(driver, id, j => j.State == JobState.Discarded);

            Assert.Equal((3, 3), (job.Attempt, job.Errors.Count));
            Assert.NotNull(job.FinalizedAt);
        }
    }

    [Fact]
    public async Task A_short_snooze_runs_the_job_again_without_using_an_attempt()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var id = await InsertAsync(driver, "snooze-once");

        await using (await StartedAsync(driver, new ScriptedWorker()))
        {
            var job = await WaitForAsync(driver, id, j => j.State == JobState.Completed);

            Assert.Equal(1, job.Attempt); // the snoozed attempt was given back
            Assert.Empty(job.Errors);
            using var metadata = System.Text.Json.JsonDocument.Parse(job.MetadataJson);
            Assert.Equal(1, metadata.RootElement.GetProperty("snoozes").GetInt32());
        }
    }

    [Fact]
    public async Task Several_clients_share_a_queue_run_each_job_once_and_respect_their_concurrency()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        const int Jobs = 300;
        var workers = Enumerable.Range(0, 3).Select(_ => new ScriptedWorker { WorkFor = (2, 6) }).ToArray();
        var clients = new List<KopiClient>();
        foreach (var (worker, i) in workers.Select((w, i) => (w, i)))
        {
            clients.Add(await StartedClientAsync(driver, worker, clientId: $"client-{i}", maxWorkers: 4));
        }

        try
        {
            await driver.GetExecutor().JobInsertFastAsync(
                [.. Enumerable.Range(0, Jobs).Select(_ => Params("ok"))],
                Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, Jobs, TimeSpan.FromSeconds(60), Ct);
        }
        finally
        {
            foreach (var client in clients)
            {
                await client.StopAsync(Ct);
            }
        }

        var ran = workers.SelectMany(w => w.Ran).ToArray();
        Assert.Equal(Jobs, ran.Length);
        Assert.Equal(Jobs, ran.Distinct().Count());
        Assert.All(workers, w => Assert.InRange(w.Peak, 0, 4));
        Assert.True(workers.Count(w => !w.Ran.IsEmpty) > 1, "One client ran every job.");
        Assert.Equal(Jobs, await schema.CountAsync(j => j.State == JobState.Completed && j.Attempt == 1 && j.AttemptedBy.Count == 1, Ct));
    }

    [Fact]
    public async Task Stopping_under_load_loses_no_job_and_leaves_none_running()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        const int Jobs = 200;
        await driver.GetExecutor().JobInsertFastAsync([.. Enumerable.Range(0, Jobs).Select(_ => Params("ok"))], Ct);
        const int Finishing = 30;
        var worker = new ScriptedWorker { WorkFor = (5, 20), HangAfter = Finishing }; // later jobs run until cancelled
        var client = await StartedClientAsync(driver, worker, maxWorkers: 10);

        await schema.WaitForCountAsync(j => j.State == JobState.Completed, Finishing, TimeSpan.FromSeconds(30), Ct);
        using var shutdown = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await client.StopAsync(shutdown.Token).WaitAsync(TimeSpan.FromSeconds(30), Ct);

        Assert.Equal(Finishing, await schema.CountAsync(j => j.State == JobState.Completed && j.Attempt == 1, Ct));
        Assert.Equal(0, await schema.CountAsync(j => j.State == JobState.Running, Ct));
        Assert.Equal(Jobs - Finishing, await schema.CountAsync(j => j.State == JobState.Available && j.Attempt == 0 && j.Errors.Count == 0, Ct));
        Assert.Equal(worker.Ran.Count - Finishing, worker.Interrupted); // the hard stop interrupted every job still running
        Assert.InRange(worker.Interrupted, 1, 10);
    }

    /// <summary>Such a callback once left the job running and the client leading, because the stop ended there (#202).</summary>
    [Fact]
    public async Task A_stop_during_which_a_cancellation_callback_fails_still_stores_the_outcome_and_resigns_and_then_throws()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new ScriptedWorker();
        var id = await InsertAsync(driver, "hang-with-failing-callback");
        var client = await StartedClientAsync(driver, worker);
        await schema.WaitForLeaderAsync(l => l == "test-client", TimeSpan.FromSeconds(10), Ct);
        await worker.CallbackRegistered.WaitAsync(TimeSpan.FromSeconds(20), Ct);

        var error = await Assert.ThrowsAsync<AggregateException>(() => client.StopAsync(new CancellationToken(canceled: true)));
        var job = await driver.GetExecutor().JobGetByIdAsync(id, Ct);
        var leader = await schema.LeaderAsync(Ct);
        var again = await Assert.ThrowsAsync<AggregateException>(() => client.StopAsync(Ct));

        Assert.Equal("The callback failed.", Assert.Single(error.Flatten().InnerExceptions).Message);
        Assert.Equal((JobState.Available, 0, 0), (job!.State, job.Attempt, job.Errors.Count));
        Assert.Null(leader);
        Assert.Same(error, again);
    }

    [Fact]
    public async Task During_a_rolling_deploy_a_job_of_an_unknown_kind_is_retried_until_a_client_with_its_worker_takes_it()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var id = (await new KopiClient(driver).InsertAsync(new NewKindArgs(), new InsertOptions { Queue = "it" }, Ct)).Job.Id;

        // The old version has no worker for the new kind: it fetches the job once (poll-only, long poll) and fails it. Its
        // second slot matters: one job would fill a single slot, so the client would fetch again at once, and if that
        // fetch were slow the retry could be due by then.
        var old = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["it"] = new() { MaxWorkers = 2 } },
            Workers = new WorkerRegistry().Add(new ScriptedWorker()),
            NotificationMode = NotificationMode.PollOnly,
            FetchPollInterval = TimeSpan.FromMinutes(5),
            ClientId = "old",
        });
        await old.StartAsync(Ct);
        var failed = await WaitForAsync(driver, id, j => j.Errors.Count == 1);
        await old.StopAsync(Ct);

        // The new version has the worker and takes the job once its retry is due, about a second later.
        var upgraded = new NewKindWorker();
        var current = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["it"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(upgraded),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            ClientId = "new",
        });
        await current.StartAsync(Ct);
        try
        {
            var job = await WaitForAsync(driver, id, j => j.State == JobState.Completed);

            Assert.Equal(JobState.Available, failed.State); // the first retry is due within 5 s
            Assert.Equal("No worker is registered for kind 'it_new_kind' on this client.", failed.Errors[0].Error);
            Assert.Equal(2, job.Attempt);
            Assert.Equal(["old", "new"], job.AttemptedBy);
            Assert.True(upgraded.Ran);
        }
        finally
        {
            await current.StopAsync(Ct);
        }
    }

    /// <summary>A queue polls at its own interval, whether that's shorter or longer than the client's (FR-QUE-06).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Each_queue_polls_at_its_own_interval(bool clientPollsRarely)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var (often, rarely) = (TimeSpan.FromMilliseconds(100), TimeSpan.FromMinutes(5));
        var inserter = new KopiClient(driver); // another client, so its inserts don't wake the polling one

        long[] first = [await InsertToAsync(inserter, "fast"), await InsertToAsync(inserter, "slow")];
        var client = new KopiClient(driver, new KopiClientOptions
        {
            // Only one queue has its own interval; the other uses the client's. Two slots each, so one job doesn't fill
            // them, which would make the queue fetch again without waiting for its poll.
            Queues = new Dictionary<string, QueueOptions>
            {
                ["fast"] = new() { MaxWorkers = 2, FetchPollInterval = clientPollsRarely ? often : null },
                ["slow"] = new() { MaxWorkers = 2, FetchPollInterval = clientPollsRarely ? null : rarely },
            },
            Workers = new WorkerRegistry().Add(new ScriptedWorker()),
            NotificationMode = NotificationMode.PollOnly,
            FetchPollInterval = clientPollsRarely ? rarely : often,
        });
        await client.StartAsync(Ct);
        try
        {
            foreach (var id in first)
            {
                await WaitForAsync(driver, id, j => j.State == JobState.Completed); // each queue's first fetch is over
            }

            var slow = await InsertToAsync(inserter, "slow");
            for (var i = 0; i < 3; i++)
            {
                await WaitForAsync(driver, await InsertToAsync(inserter, "fast"), j => j.State == JobState.Completed);
            }

            await Task.Delay(often * 10, Ct); // long enough for several polls at the short interval
            var waiting = await driver.GetExecutor().JobGetByIdAsync(slow, Ct);
            Assert.Equal((JobState.Available, 0), (waiting!.State, waiting.Attempt));
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    /// <summary>A queue waits out its own cooldown after a fetch, even when something wakes it (FR-QUE-06).</summary>
    [Fact]
    public async Task Each_queue_waits_out_its_own_cooldown()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var client = new KopiClient(driver, new KopiClientOptions
        {
            // Two slots each, so one job doesn't fill them (see above).
            Queues = new Dictionary<string, QueueOptions>
            {
                ["fast"] = new() { MaxWorkers = 2 },
                ["slow"] = new() { MaxWorkers = 2, FetchCooldown = TimeSpan.FromMinutes(5) },
            },
            Workers = new WorkerRegistry().Add(new ScriptedWorker()),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
        });
        long[] first = [await InsertToAsync(client, "fast"), await InsertToAsync(client, "slow")];
        await client.StartAsync(Ct);
        try
        {
            foreach (var id in first)
            {
                await WaitForAsync(driver, id, j => j.State == JobState.Completed); // each queue's first fetch is over
            }

            var slow = await InsertToAsync(client, "slow"); // the client's own insert wakes its queue
            for (var i = 0; i < 3; i++)
            {
                await WaitForAsync(driver, await InsertToAsync(client, "fast"), j => j.State == JobState.Completed);
            }

            await Task.Delay(TimeSpan.FromSeconds(1), Ct); // long enough for several of the client's polls and cooldowns
            var waiting = await driver.GetExecutor().JobGetByIdAsync(slow, Ct);
            Assert.Equal((JobState.Available, 0), (waiting!.State, waiting.Attempt));
        }
        finally
        {
            await client.StopAsync(Ct).WaitAsync(TimeSpan.FromSeconds(30), Ct); // stopping doesn't wait for the cooldown
        }
    }

    private static async Task<long> InsertToAsync(KopiClient client, string queue) =>
        (await client.InsertAsync(new ScriptArgs("ok"), new InsertOptions { Queue = queue }, Ct)).Job.Id;

    private static async Task<long> InsertAsync(IKopiDriver driver, string script, int maxAttempts = 25) =>
        (await new KopiClient(driver).InsertAsync(new ScriptArgs(script), new InsertOptions { Queue = "it", MaxAttempts = maxAttempts }, Ct)).Job.Id;

    private static JobInsertParams Params(string script) => new()
    {
        Kind = "it_script", ArgsJson = $$"""{"script":"{{script}}"}""", Queue = "it", State = JobState.Available, Priority = 1, MaxAttempts = 25,
    };

    private static JobInsertParams DueScheduledJob() => new()
    {
        Kind = "it_script", ArgsJson = """{"script":"ok"}""", Queue = "it", State = JobState.Scheduled, Priority = 1, MaxAttempts = 25,
        ScheduledAt = DateTimeOffset.UtcNow.AddMinutes(-1),
    };

    private static async Task<StoppingClient> StartedAsync(IKopiDriver driver, ScriptedWorker worker) =>
        new(await StartedClientAsync(driver, worker));

    private static async Task<KopiClient> StartedClientAsync(IKopiDriver driver, ScriptedWorker worker, string clientId = "test-client", int maxWorkers = 5)
    {
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["it"] = new() { MaxWorkers = maxWorkers } },
            Workers = new WorkerRegistry().Add(worker),
            ClientId = clientId,
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
        });
        await client.StartAsync(Ct);
        return client;
    }

    private static async Task<JobRow> WaitForAsync(IKopiDriver driver, long id, Func<JobRow, bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (true)
        {
            var job = await driver.GetExecutor().JobGetByIdAsync(id, Ct) ?? throw new InvalidOperationException($"Job {id} is missing.");
            if (condition(job))
            {
                return job;
            }

            Assert.True(DateTime.UtcNow < deadline, $"Job {id} is {job.State} at attempt {job.Attempt} with {job.Errors.Count} errors after 20 s.");
            await Task.Delay(20, Ct);
        }
    }

    private sealed class StoppingClient(KopiClient client) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => new(client.StopAsync(Ct));
    }

    [JobKind("it_script")]
    public sealed record ScriptArgs(string Script) : IJobArgs;

    [JobKind("it_new_kind")]
    public sealed record NewKindArgs : IJobArgs;

    private sealed class NewKindWorker : Worker<NewKindArgs>
    {
        public bool Ran { get; private set; }

        public override Task WorkAsync(Job<NewKindArgs> job, CancellationToken cancellationToken)
        {
            Ran = true;
            return Task.CompletedTask;
        }
    }

    /// <summary>Does what each job's script says, and records what ran.</summary>
    private sealed class ScriptedWorker : Worker<ScriptArgs>
    {
        private int _running;
        private int _peak;
        private int _interrupted;
        private int _started;
        private readonly TaskCompletionSource _callbackRegistered = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Completes when a "hang-with-failing-callback" job has registered its callback.</summary>
        public Task CallbackRegistered => _callbackRegistered.Task;

        public TimeSpan? TimeoutAfter { get; init; }

        public TimeSpan? RetryIn { get; init; }

        public (int Min, int Max) WorkFor { get; init; }

        /// <summary>Jobs started after this many run until they are cancelled.</summary>
        public int? HangAfter { get; init; }

        public ConcurrentBag<long> Ran { get; } = [];

        public int Peak => Volatile.Read(ref _peak);

        public int Interrupted => Volatile.Read(ref _interrupted);

        public bool SawCancellation { get; private set; }

        public override TimeSpan? Timeout(Job<ScriptArgs> job) => TimeoutAfter;

        public override TimeSpan? NextRetry(Job<ScriptArgs> job) => RetryIn;

        public override async Task WorkAsync(Job<ScriptArgs> job, CancellationToken cancellationToken)
        {
            var now = Interlocked.Increment(ref _running);
            for (var peak = Volatile.Read(ref _peak); now > peak && Interlocked.CompareExchange(ref _peak, now, peak) != peak; peak = Volatile.Read(ref _peak))
            {
            }

            try
            {
                Ran.Add(job.Id);
                var order = Interlocked.Increment(ref _started);
                switch (job.Args.Script)
                {
                    case "hang":
                        try
                        {
                            await Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
                        }
                        catch (OperationCanceledException)
                        {
                            SawCancellation = true;
                            throw;
                        }

                        break;
                    case "hang-with-failing-callback":
                        {
                            // The wait first: callbacks run last registered first, so the wait's, which ends the job, runs
                            // after this one. The other way round, the job could unregister this one before it ran (#210).
                            var waiting = Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
                            using (cancellationToken.Register(() => throw new InvalidOperationException("The callback failed.")))
                            {
                                _callbackRegistered.TrySetResult();
                                await waiting;
                            }
                        }

                        break;
                    case "fail":
                    case "fail-twice" when job.Attempt <= 2:
                        throw new InvalidOperationException($"attempt {job.Attempt} failed");
                    case "snooze-once" when !job.Row.MetadataJson.Contains("snoozes", StringComparison.Ordinal):
                        throw JobControl.Snooze(TimeSpan.FromMilliseconds(200));
                    default:
                        if (WorkFor.Max > 0)
                        {
                            try
                            {
                                var hang = order > HangAfter;
                                await Task.Delay(hang ? System.Threading.Timeout.Infinite : Random.Shared.Next(WorkFor.Min, WorkFor.Max), cancellationToken);
                            }
                            catch (OperationCanceledException)
                            {
                                Interlocked.Increment(ref _interrupted);
                                throw;
                            }
                        }

                        break;
                }
            }
            finally
            {
                Interlocked.Decrement(ref _running);
            }
        }
    }
}

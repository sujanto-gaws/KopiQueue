using System.Collections.Concurrent;
using System.Diagnostics;
using KopiQueue.Drivers;
using Microsoft.Extensions.Logging;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// External cancel on a real database (plan task 3.7: FR-ERR-06, FR-ADM-05, FR-DB-05; design §5.8): a cancel reaches a
/// job running on another client through the notification or, without notifications, within the poll interval; the
/// transactional variant waits for commit; and the worker's outcome decides how the job ends.
/// </summary>
public abstract class CancelTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private const string Queue = "cancel_work";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_cancel_reaches_a_job_running_on_another_client_through_the_notification_and_cancels_it()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        Assert.SkipUnless(db.HasNotifications, "The driver has no notifications: the poll-only test covers it.");
        var driver = schema.Driver;
        var worker = new CancelWorker();
        var working = await StartedAsync(driver, worker, NotificationMode.Auto, TimeSpan.FromSeconds(5)); // polls far too rarely to matter
        try
        {
            var admin = new KopiClient(driver);
            await Task.Delay(TimeSpan.FromMilliseconds(500), Ct); // past the first fetch: only the insert notification starts the job
            var job = (await admin.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue }, Ct)).Job;
            await worker.Started(job.Id).WaitAsync(TimeSpan.FromSeconds(3), Ct);

            var clock = Stopwatch.StartNew();
            var marked = await admin.JobCancelAsync(job.Id, Ct);
            var done = await WaitForStateAsync(driver, job.Id, JobState.Cancelled);
            clock.Stop();

            Assert.Equal(JobState.Running, marked.State);
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(2), $"took {clock.Elapsed}");
            Assert.Equal(1, done.Attempt);
            var error = Assert.Single(done.Errors);
            Assert.Contains(nameof(TaskCanceledException), error.Trace, StringComparison.Ordinal); // the worker's own exception
            Assert.NotNull(done.FinalizedAt);
        }
        finally
        {
            await working.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task Without_notifications_a_cancel_reaches_a_job_on_another_client_within_the_poll_interval()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new CancelWorker();
        var working = await StartedAsync(driver, worker, NotificationMode.PollOnly, TimeSpan.FromSeconds(1));
        try
        {
            var admin = new KopiClient(driver);
            var job = (await admin.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue }, Ct)).Job;
            await worker.Started(job.Id).WaitAsync(TimeSpan.FromSeconds(5), Ct);

            var clock = Stopwatch.StartNew();
            await admin.JobCancelAsync(job.Id, Ct);
            await WaitForStateAsync(driver, job.Id, JobState.Cancelled);

            // Within a few 1 s polls, where without the poll it would never arrive; a loaded CI runner needs the slack.
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(5), $"took {clock.Elapsed}");
        }
        finally
        {
            await working.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task A_client_cancelling_a_job_it_runs_itself_cancels_it_at_once_even_without_notifications()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new CancelWorker();
        var working = await StartedAsync(driver, worker, NotificationMode.PollOnly, TimeSpan.FromSeconds(10));
        try
        {
            var job = (await working.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue }, Ct)).Job;
            await worker.Started(job.Id).WaitAsync(TimeSpan.FromSeconds(5), Ct);

            var clock = Stopwatch.StartNew();
            await working.JobCancelAsync(job.Id, Ct);
            await WaitForStateAsync(driver, job.Id, JobState.Cancelled);

            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(2), $"took {clock.Elapsed}");
        }
        finally
        {
            await working.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task A_cancel_in_a_transaction_has_no_effect_until_it_commits_and_none_after_a_rollback()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new CancelWorker();
        var working = await StartedAsync(driver, worker, NotificationMode.Auto, TimeSpan.FromSeconds(1));
        try
        {
            var admin = new KopiClient(driver);
            var running = (await admin.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue }, Ct)).Job;
            var later = (await admin.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue, ScheduledAt = DateTimeOffset.UtcNow.AddHours(1) }, Ct)).Job;
            await worker.Started(running.Id).WaitAsync(TimeSpan.FromSeconds(5), Ct);

            await using (var caller = await schema.BeginTransactionAsync(Ct))
            {
                var rolledBack = caller.Transaction;
                Assert.Equal(JobState.Running, (await admin.JobCancelAsync(running.Id, rolledBack, Ct)).State);
                Assert.Equal(JobState.Cancelled, (await admin.JobCancelAsync(later.Id, rolledBack, Ct)).State);
                await Task.Delay(TimeSpan.FromSeconds(1.5), Ct); // a notification and a poll would both have arrived by now
                Assert.False(worker.TokenCancelled(running.Id));
                Assert.Equal(JobState.Scheduled, (await driver.GetExecutor().JobGetByIdAsync(later.Id, Ct))!.State);
                await rolledBack.RollbackAsync(Ct);
            }

            await Task.Delay(TimeSpan.FromSeconds(1.5), Ct);
            Assert.False(worker.TokenCancelled(running.Id));
            Assert.Equal(JobState.Scheduled, (await driver.GetExecutor().JobGetByIdAsync(later.Id, Ct))!.State);

            await using (var caller = await schema.BeginTransactionAsync(Ct))
            {
                await admin.JobCancelAsync(running.Id, caller.Transaction, Ct);
                await caller.Transaction.CommitAsync(Ct);
            }

            await WaitForStateAsync(driver, running.Id, JobState.Cancelled);
            Assert.True(worker.TokenCancelled(running.Id));
        }
        finally
        {
            await working.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task A_worker_that_ignores_the_cancel_and_succeeds_completes_its_job()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new CancelWorker();
        var working = await StartedAsync(driver, worker, NotificationMode.Auto, TimeSpan.FromSeconds(1));
        try
        {
            var admin = new KopiClient(driver);
            var job = (await admin.InsertAsync(new CancelArgs("ignore"), new InsertOptions { Queue = Queue }, Ct)).Job;
            await worker.Started(job.Id).WaitAsync(TimeSpan.FromSeconds(5), Ct);

            await admin.JobCancelAsync(job.Id, Ct);
            await WaitUntilAsync(() => worker.TokenCancelled(job.Id));
            worker.Release(job.Id);

            var done = await WaitForStateAsync(driver, job.Id, JobState.Completed);
            Assert.Empty(done.Errors);
            Assert.Contains("cancel_attempted_at", done.MetadataJson, StringComparison.Ordinal);
        }
        finally
        {
            await working.StopAsync(Ct);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_cancel_that_arrives_before_the_client_gets_the_fetched_job_still_cancels_its_token(bool bySameClient)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        Assert.SkipUnless(bySameClient || db.HasNotifications, "The driver has no notifications: the poll finds the cancel.");
        var driver = schema.Driver;
        var held = new HeldFetchDriver(driver);
        var worker = new CancelWorker();

        // The poll is too rare to find the cancel before the test fails. The insert wakes the producer.
        var working = await StartedAsync(held.Driver, worker, bySameClient ? NotificationMode.PollOnly : NotificationMode.Auto, TimeSpan.FromMinutes(1));
        try
        {
            if (!bySameClient)
            {
                await WaitUntilAsync(() => working.GetHealth().Notifier is { IsConnected: true });
            }

            await Task.Delay(TimeSpan.FromSeconds(1), Ct); // past the first fetch, and the read after the notifier connects
            var admin = bySameClient ? working : new KopiClient(driver);
            var job = (await admin.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue }, Ct)).Job;
            var taken = Assert.Single(await held.Taken.WaitAsync(TimeSpan.FromSeconds(10), Ct));
            Assert.Equal((job.Id, JobState.Running), (taken.Id, taken.State));

            var marked = await admin.JobCancelAsync(job.Id, Ct);
            Assert.Equal(JobState.Running, marked.State);
            await Task.Delay(TimeSpan.FromSeconds(1), Ct); // the notification arrives while the fetch is held
            held.Release();
            await worker.Started(job.Id).WaitAsync(TimeSpan.FromSeconds(5), Ct);

            var done = await WaitForStateAsync(driver, job.Id, JobState.Cancelled);
            Assert.True(worker.TokenCancelled(job.Id));
            Assert.Equal(1, done.Attempt);
        }
        finally
        {
            held.Release();
            await working.StopAsync(new CancellationToken(canceled: true)); // a hard stop: a missed cancel leaves the worker waiting
        }
    }

    /// <summary>
    /// The cancel worked, so a worker's callback that throws is only logged (#210). Before, JobCancelAsync threw it on the
    /// client that ran the job, and the poll logged it as a failed read.
    /// </summary>
    [Theory]
    [InlineData("by the client running it")]
    [InlineData("through the notification")]
    [InlineData("through the poll")]
    public async Task A_cancel_whose_callback_throws_still_cancels_the_job_and_logs_that(string path)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        Assert.SkipUnless(path != "through the notification" || db.HasNotifications, "The driver has no notifications.");
        var driver = schema.Driver;
        var (worker, log) = (new CancelWorker(), new EventLog());
        var (mode, poll) = path switch
        {
            "through the notification" => (NotificationMode.Auto, TimeSpan.FromMinutes(1)),
            "through the poll" => (NotificationMode.PollOnly, TimeSpan.FromSeconds(1)),
            _ => (NotificationMode.PollOnly, TimeSpan.FromMinutes(1)),
        };
        var working = await StartedAsync(driver, worker, mode, poll, log);
        try
        {
            if (mode == NotificationMode.Auto)
            {
                await WaitUntilAsync(() => working.GetHealth().Notifier is { IsConnected: true });
            }

            var admin = path == "by the client running it" ? working : new KopiClient(driver);
            var job = (await admin.InsertAsync(new CancelArgs("throw"), new InsertOptions { Queue = Queue }, Ct)).Job;
            await worker.Started(job.Id).WaitAsync(TimeSpan.FromSeconds(5), Ct);

            var marked = await admin.JobCancelAsync(job.Id, Ct);
            await WaitForStateAsync(driver, job.Id, JobState.Cancelled);

            Assert.Equal(JobState.Running, marked.State);
            Assert.Equal((1, 0), (log.Count(2010), log.Count(2500)));
        }
        finally
        {
            await working.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task Cancelling_jobs_that_have_not_started_finished_or_do_not_exist()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var admin = new KopiClient(driver);
        var waiting = (await admin.InsertAsync(new CancelArgs("wait"), new InsertOptions { Queue = Queue }, Ct)).Job;

        var cancelled = await admin.JobCancelAsync(waiting.Id, Ct);
        var again = await admin.JobCancelAsync(waiting.Id, Ct);

        Assert.Equal(JobState.Cancelled, cancelled.State);
        Assert.Equal((JobState.Cancelled, cancelled.FinalizedAt), (again.State, again.FinalizedAt)); // finalised: left as it is
        await Assert.ThrowsAsync<KopiNotFoundException>(() => admin.JobCancelAsync(long.MaxValue, Ct));
    }

    private static async Task<KopiClient> StartedAsync(
        IKopiDriver driver, CancelWorker worker, NotificationMode mode, TimeSpan pollInterval, ILoggerFactory? log = null)
    {
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [Queue] = new() { MaxWorkers = 4 } },
            Workers = new WorkerRegistry().Add(worker),
            ClientId = "worker-client",
            NotificationMode = mode,
            FetchPollInterval = pollInterval,
            LoggerFactory = log,
        });
        await client.StartAsync(Ct);
        return client;
    }

    private static async Task<JobRow> WaitForStateAsync(IKopiDriver driver, long id, JobState state)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            var row = (await driver.GetExecutor().JobGetByIdAsync(id, Ct))!;
            if (row.State == state)
            {
                return row;
            }

            Assert.True(DateTime.UtcNow < deadline, $"Job {id} is {row.State}, not {state}, after 15 s.");
            await Task.Delay(20, Ct);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The condition was not met within 15 s.");
            await Task.Delay(20, Ct);
        }
    }

    /// <summary>
    /// "wait": runs until its token is cancelled, then lets the cancellation escape. "throw": the same, but a callback on its
    /// token throws. "ignore": runs until released.
    /// </summary>
    [JobKind("cancel_job")]
    public sealed record CancelArgs(string Mode) : IJobArgs;

    private sealed class CancelWorker : Worker<CancelArgs>
    {
        private readonly ConcurrentDictionary<long, TaskCompletionSource> _started = new();
        private readonly ConcurrentDictionary<long, TaskCompletionSource> _released = new();
        private readonly ConcurrentDictionary<long, CancellationToken> _tokens = new();

        public Task Started(long id) => Gate(_started, id).Task;

        public void Release(long id) => Gate(_released, id).TrySetResult();

        public bool TokenCancelled(long id) => _tokens.TryGetValue(id, out var token) && token.IsCancellationRequested;

        public override async Task WorkAsync(Job<CancelArgs> job, CancellationToken cancellationToken)
        {
            _tokens[job.Id] = cancellationToken;
            if (job.Args.Mode == "ignore")
            {
                Gate(_started, job.Id).TrySetResult();
                await Gate(_released, job.Id).Task;
                return;
            }

            var waiting = Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);

            // After the wait, because callbacks run last registered first: the wait's would end the job, which could then
            // unregister this one before it runs. Before the job counts as started, or a cancel could come first, and this
            // would run here instead.
            using var throws = job.Args.Mode == "throw"
                ? cancellationToken.Register(() => throw new InvalidOperationException("The callback failed."))
                : default;
            Gate(_started, job.Id).TrySetResult();
            await waiting;
        }

        private static TaskCompletionSource Gate(ConcurrentDictionary<long, TaskCompletionSource> gates, long id) =>
            gates.GetOrAdd(id, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    /// <summary>Records the ID of every event the client logs.</summary>
    private sealed class EventLog : ILoggerFactory, ILogger
    {
        private readonly ConcurrentQueue<int> _ids = new();

        public int Count(int id) => _ids.Count(i => i == id);

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public void Dispose()
        {
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            _ids.Enqueue(eventId.Id);
    }
}

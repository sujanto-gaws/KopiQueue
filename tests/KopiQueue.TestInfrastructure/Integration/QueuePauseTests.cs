using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// Queues on a real database (plan task 3.6: FR-QUE-02..04, FR-ADM-04): clients create their queues' rows, a pause
/// reaches listening and polling clients alike while running jobs finish, a queue paused before a client starts is never
/// fetched, a local pause stops only its client, and the queue admin API reads, lists and updates queues.
/// </summary>
public abstract class QueuePauseTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private const string Queue = "pausable";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_queue_api_reads_lists_and_updates_the_queues_clients_create()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new PauseWorker();
        var client = await StartedAsync(driver, worker, "lister", NotificationMode.Auto, queues: ["q_a", "q_b", "q_c"]);
        try
        {
            var admin = new KopiClient(driver);
            var a = await admin.QueueGetAsync("q_a", Ct);
            Assert.NotNull(a);
            Assert.Null(a.PausedAt);
            Assert.Null(await admin.QueueGetAsync("q_missing", Ct));

            var all = await admin.QueueListAsync(cancellationToken: Ct);
            Assert.Equal(["q_a", "q_b", "q_c"], all.Queues.Select(q => q.Name));
            Assert.Null(all.NextCursor);
            var page = await admin.QueueListAsync(new QueueListParams { Limit = 2 }, Ct);
            Assert.Equal(["q_a", "q_b"], page.Queues.Select(q => q.Name));
            var last = await admin.QueueListAsync(new QueueListParams { Limit = 2, After = page.NextCursor }, Ct);
            Assert.Equal(["q_c"], last.Queues.Select(q => q.Name));
            Assert.Null(last.NextCursor);
            Assert.Equal(3, (await admin.QueueListAsync(new QueueListParams { Limit = 10_000 }, Ct)).Queues.Count); // the largest page
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.QueueListAsync(new QueueListParams { Limit = 0 }, Ct));

            var updated = await admin.QueueUpdateAsync("q_b", new JsonObject { ["owner"] = "billing" }, Ct);
            Assert.Equal("billing", JsonNode.Parse(updated.MetadataJson)!["owner"]!.GetValue<string>());

            await Assert.ThrowsAsync<KopiNotFoundException>(() => admin.QueuePauseAsync("q_missing", cancellationToken: Ct));
            await Assert.ThrowsAsync<KopiNotFoundException>(() => admin.QueueResumeAsync("q_missing", cancellationToken: Ct));
            await Assert.ThrowsAsync<KopiNotFoundException>(() => admin.QueueUpdateAsync("q_missing", [], Ct));
            await Assert.ThrowsAsync<KopiNotFoundException>(
                () => admin.QueuePauseAsync("q_a", new QueuePauseOptions { LocalOnly = true }, Ct)); // works no queues
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    [Theory]
    [InlineData(NotificationMode.Auto)]
    [InlineData(NotificationMode.PollOnly)]
    public async Task A_pause_reaches_every_client_and_running_jobs_finish(NotificationMode mode)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new PauseWorker();
        var one = await StartedAsync(driver, worker, "one", mode);
        var two = await StartedAsync(driver, worker, "two", mode);
        try
        {
            var admin = new KopiClient(driver);
            var slow = await admin.InsertAsync(new PauseArgs("block"), new InsertOptions { Queue = Queue }, Ct);
            await worker.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);

            await admin.QueuePauseAsync(Queue, cancellationToken: Ct);
            await ClientWaits.UntilPausedAndNotFetchingAsync(Ct, one, two);
            for (var i = 0; i < 4; i++)
            {
                await admin.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
            }

            await Task.Delay(TimeSpan.FromSeconds(2.5), Ct);
            Assert.Equal(4, await schema.CountAsync(j => j.State == JobState.Available, Ct));

            worker.Release.SetResult(); // the job running when the queue paused still finishes
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 1, TimeSpan.FromSeconds(15), Ct);
            Assert.Equal(JobState.Completed, (await driver.GetExecutor().JobGetByIdAsync(slow.Job.Id, Ct))!.State);
            Assert.Equal(4, await schema.CountAsync(j => j.State == JobState.Available, Ct));

            await admin.QueueResumeAsync(Queue, cancellationToken: Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 5, TimeSpan.FromSeconds(15), Ct);
        }
        finally
        {
            worker.Release.TrySetResult();
            await one.StopAsync(Ct);
            await two.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task A_queue_paused_before_a_client_starts_is_never_fetched()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        await schema.InsertQueueAsync(Queue, TimeSpan.Zero, paused: true, Ct);

        var admin = new KopiClient(driver);
        await admin.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
        var client = await StartedAsync(driver, new PauseWorker(), "late", NotificationMode.PollOnly);
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(2.5), Ct);
            Assert.Equal(1, await schema.CountAsync(j => j.State == JobState.Available, Ct));

            await admin.QueueResumeAsync(Queue, cancellationToken: Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 1, TimeSpan.FromSeconds(15), Ct);
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task A_local_pause_stops_only_its_own_client()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new PauseWorker();
        var one = await StartedAsync(driver, worker, "one", NotificationMode.Auto);
        KopiClient? two = null;
        try
        {
            // A pause stops new fetches only, and a fetch already called still completes. The startup fetch can wait seconds
            // for its first connection while other tests open theirs, then take jobs inserted after the pause (#158). So
            // client one works a job of its own first: its startup fetch has returned and its pool is warm.
            var warmUp = await one.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 1, TimeSpan.FromSeconds(15), Ct);
            two = await StartedAsync(driver, worker, "two", NotificationMode.Auto);

            var local = new QueuePauseOptions { LocalOnly = true };
            await one.QueuePauseAsync(Queue, local, Ct);
            await ClientWaits.UntilPausedAndNotFetchingAsync(Ct, one); // a later fetch than its first can be slow too
            for (var i = 0; i < 6; i++)
            {
                await one.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
            }

            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 7, TimeSpan.FromSeconds(15), Ct);
            Assert.Equal(["two"], await AttemptedByAsync(schema, except: warmUp.Job.Id));
            Assert.Null((await one.QueueGetAsync(Queue, Ct))!.PausedAt); // nothing stored

            await two.QueuePauseAsync(Queue, local, Ct);
            await ClientWaits.UntilPausedAndNotFetchingAsync(Ct, two);
            await one.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
            await Task.Delay(TimeSpan.FromSeconds(2.5), Ct);
            Assert.Equal(1, await schema.CountAsync(j => j.State == JobState.Available, Ct));

            await one.QueueResumeAsync(Queue, local, Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 8, TimeSpan.FromSeconds(15), Ct);
            Assert.Equal(["one", "two"], await AttemptedByAsync(schema));
            await Assert.ThrowsAsync<KopiNotFoundException>(() => one.QueuePauseAsync("elsewhere", local, Ct));
        }
        finally
        {
            await one.StopAsync(Ct);
            if (two is not null)
            {
                await two.StopAsync(Ct);
            }
        }
    }

    /// <summary>
    /// Pauses, resumes and cancels are polled at the client's interval, even for a queue that rarely polls for jobs
    /// (FR-QUE-04, FR-QUE-06, FR-DB-05).
    /// </summary>
    [Fact]
    public async Task By_polling_pauses_and_cancels_reach_a_queue_that_rarely_polls_at_the_clients_interval()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var worker = new PauseWorker();
        var admin = new KopiClient(driver); // another client: only polling can tell the working one
        var blocked = await admin.InsertAsync(new PauseArgs("block"), new InsertOptions { Queue = Queue }, Ct);
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [Queue] = new() { MaxWorkers = 2, FetchPollInterval = TimeSpan.FromMinutes(5) } },
            Workers = new WorkerRegistry().Add(worker),
            NotificationMode = NotificationMode.PollOnly,
            FetchPollInterval = TimeSpan.FromMilliseconds(200),
        });
        using var events = client.Subscribe(KopiEventKind.QueuePaused, KopiEventKind.QueueResumed);
        await client.StartAsync(Ct);
        try
        {
            await worker.Started.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            await admin.JobCancelAsync(blocked.Job.Id, Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Cancelled, 1, TimeSpan.FromSeconds(30), Ct);

            await admin.QueuePauseAsync(Queue, cancellationToken: Ct);
            Assert.Equal(KopiEventKind.QueuePaused, (await NextAsync()).Kind);
            await ClientWaits.UntilPausedAndNotFetchingAsync(Ct, client);
            await admin.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);

            // A resume makes the queue fetch at once, so it doesn't wait for its own poll either.
            await admin.QueueResumeAsync(Queue, cancellationToken: Ct);
            Assert.Equal(KopiEventKind.QueueResumed, (await NextAsync()).Kind);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 1, TimeSpan.FromSeconds(30), Ct);
        }
        finally
        {
            worker.Release.TrySetResult();
            await client.StopAsync(Ct);
        }

        async Task<KopiEvent> NextAsync() => await events.Reader.ReadAsync(Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Ct);
    }

    private static async Task<KopiClient> StartedAsync(IKopiDriver driver, PauseWorker worker, string id, NotificationMode mode, string[]? queues = null)
    {
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = (queues ?? [Queue]).ToDictionary(q => q, _ => new QueueOptions { MaxWorkers = 2 }),
            Workers = new WorkerRegistry().Add(worker),
            ClientId = id,
            NotificationMode = mode,
            FetchPollInterval = TimeSpan.FromSeconds(1),
        });
        await client.StartAsync(Ct);
        return client;
    }

    private static async Task<List<string>> AttemptedByAsync(IntegrationSchema schema, long? except = null) =>
        [.. (await schema.JobsAsync(Ct)).Where(j => j.Id != except).SelectMany(j => j.AttemptedBy).Distinct().Order(StringComparer.Ordinal)];

    [JobKind("pause_job")]
    public sealed record PauseArgs(string What) : IJobArgs;

    /// <summary>Completes <c>ok</c> jobs at once; a <c>block</c> job waits for <see cref="Release"/>.</summary>
    private sealed class PauseWorker : Worker<PauseArgs>
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task WorkAsync(Job<PauseArgs> job, CancellationToken cancellationToken)
        {
            if (job.Args.What == "block")
            {
                Started.TrySetResult();
                await Release.Task.WaitAsync(cancellationToken);
            }
        }
    }
}

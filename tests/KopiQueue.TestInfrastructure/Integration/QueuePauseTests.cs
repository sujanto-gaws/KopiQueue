using System.Diagnostics;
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

            Assert.Equal(["q_a", "q_b", "q_c"], (await admin.QueueListAsync(cancellationToken: Ct)).Select(q => q.Name));
            var page = await admin.QueueListAsync(new QueueListParams { Limit = 2 }, Ct);
            Assert.Equal(["q_a", "q_b"], page.Select(q => q.Name));
            Assert.Equal(["q_c"], (await admin.QueueListAsync(new QueueListParams { Limit = 2, After = page[^1].Name }, Ct)).Select(q => q.Name));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.QueueListAsync(new QueueListParams { Limit = 0 }, Ct));

            var updated = await admin.QueueUpdateAsync("q_b", new JsonObject { ["owner"] = "billing" }, Ct);
            Assert.Equal("billing", JsonNode.Parse(updated.MetadataJson)!["owner"]!.GetValue<string>());

            await Assert.ThrowsAsync<KopiQueueNotFoundException>(() => admin.QueuePauseAsync("q_missing", cancellationToken: Ct));
            await Assert.ThrowsAsync<KopiQueueNotFoundException>(() => admin.QueueResumeAsync("q_missing", cancellationToken: Ct));
            await Assert.ThrowsAsync<KopiQueueNotFoundException>(() => admin.QueueUpdateAsync("q_missing", [], Ct));
            await Assert.ThrowsAsync<KopiQueueNotFoundException>(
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
            await WaitUntilPausedAndNotFetchingAsync(one, two);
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
            await Task.Delay(200, Ct); // a poll that fired just now may still complete
            for (var i = 0; i < 6; i++)
            {
                await one.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
            }

            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 7, TimeSpan.FromSeconds(15), Ct);
            Assert.Equal(["two"], await AttemptedByAsync(schema, except: warmUp.Job.Id));
            Assert.Null((await one.QueueGetAsync(Queue, Ct))!.PausedAt); // nothing stored

            await two.QueuePauseAsync(Queue, local, Ct);
            await Task.Delay(200, Ct);
            await one.InsertAsync(new PauseArgs("ok"), new InsertOptions { Queue = Queue }, Ct);
            await Task.Delay(TimeSpan.FromSeconds(2.5), Ct);
            Assert.Equal(1, await schema.CountAsync(j => j.State == JobState.Available, Ct));

            await one.QueueResumeAsync(Queue, local, Ct);
            await schema.WaitForCountAsync(j => j.State == JobState.Completed, 8, TimeSpan.FromSeconds(15), Ct);
            Assert.Equal(["one", "two"], await AttemptedByAsync(schema));
            await Assert.ThrowsAsync<KopiQueueNotFoundException>(() => one.QueuePauseAsync("elsewhere", local, Ct));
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

    /// <summary>
    /// Waits until every client has seen the pause and no fetch is in progress, so none can take a job inserted after it.
    /// </summary>
    /// <remarks>
    /// A pause stops new fetches only. On SQL Server 2025, one sent before its client saw the pause took 0.9 s and took
    /// jobs inserted after it. <c>QueueMaintainerTests</c> checks the poll interval itself with a fake clock. The limit for
    /// the pause allows for slow reads, but is far below the one-minute refresh, which also reads the pause.
    /// </remarks>
    private static async Task WaitUntilPausedAndNotFetchingAsync(params KopiClient[] clients)
    {
        await WaitForProducersAsync(clients, p => p.IsPaused, TimeSpan.FromSeconds(5), "had not seen the pause");

        // A fetch loop that checked for a pause just before it arrived may be about to fetch: let that fetch start. Only then
        // look for fetches, as one reading of the health can be from before such a fetch and after the pause.
        await Task.Delay(200, Ct);
        await WaitForProducersAsync(clients, p => p.FetchingFor is null, TimeSpan.FromSeconds(15), "was still fetching");
    }

    private static async Task WaitForProducersAsync(
        KopiClient[] clients, Func<ProducerHealth, bool> condition, TimeSpan limit, string problem)
    {
        var started = Stopwatch.GetTimestamp();
        foreach (var client in clients)
        {
            while (!condition(Assert.Single(client.GetHealth().Producers)))
            {
                Assert.True(Stopwatch.GetElapsedTime(started) < limit, $"Client {client.ClientId} {problem} after {limit.TotalSeconds} s.");
                await Task.Delay(20, Ct);
            }
        }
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

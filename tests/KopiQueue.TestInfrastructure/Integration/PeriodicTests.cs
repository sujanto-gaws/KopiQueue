using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// Periodic jobs on a real database (plan task 4.3: FR-PER-02, FR-PER-03, FR-PER-04; UC-3): a cluster inserts each tick
/// once, whichever client leads, and a change of leader neither repeats a tick nor skips more than one. Jobs added to the
/// leader while it runs take effect at once, and removed ones stop.
/// </summary>
public abstract class PeriodicTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_cluster_inserts_each_tick_once_across_a_change_of_leader()
    {
        // Every second, so the test is short. How many ticks a change of leader skips depends on how long leadership is
        // vacant, which a loaded machine can stretch past a second, so this test checks what holds under any load: no
        // tick twice, and ticks from both leaders. The catch-up of a skipped tick is checked by the next test and the
        // enqueuer's unit tests.
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;
        var started = DateTimeOffset.UtcNow;

        var a = await StartedAsync(driver, "node-a");
        var b = await StartedAsync(driver, "node-b");
        var stopped = false;
        var beforeSwitch = new HashSet<long>();
        try
        {
            var leader = await schema.WaitForLeaderAsync(l => l is not null, TimeSpan.FromSeconds(20), Ct);
            await WaitForAsync(schema, 2);
            var (first, second, next) = leader == "node-a" ? (a, b, "node-b") : (b, a, "node-a");

            // The jobs after the switch are told apart by id, not by created_at: SQL Server 2025's clock can stand still
            // for tens of milliseconds under load (#158), so a job inserted before the switch can have the same created_at
            // as a clock reading taken after it, and would be counted on both sides (#225).
            beforeSwitch.UnionWith((await PeriodicJobsAsync(schema)).Select(j => j.Id));
            await first.StopAsync(Ct); // resigns; the other client takes over
            Assert.Equal(next, await schema.WaitForLeaderAsync(l => l == next, TimeSpan.FromSeconds(20), Ct));
            await WaitForAsync(schema, 2, except: beforeSwitch);
            await second.StopAsync(Ct);
            stopped = true;
        }
        finally
        {
            if (!stopped)
            {
                await a.StopAsync(Ct);
                await b.StopAsync(Ct);
            }
        }

        var elapsed = DateTimeOffset.UtcNow - started;
        var jobs = await PeriodicJobsAsync(schema);
        var keys = new List<string>();
        foreach (var job in jobs)
        {
            keys.Add(Convert.ToHexString((await schema.UniqueAsync(job.Id, Ct)).Key ?? []));
        }

        var timeline = string.Join(
            Environment.NewLine,
            jobs.Select((j, i) => $"  id {j.Id}, created {j.CreatedAt:HH:mm:ss.ffffff}, key {keys[i]}, {(beforeSwitch.Contains(j.Id) ? "before" : "after")} the switch"));
        var maxJobs = (int)Math.Ceiling(elapsed.TotalSeconds) + 1;
        Assert.True(keys.Distinct().Count() == jobs.Count, $"A tick was inserted twice (FR-PER-04):{Environment.NewLine}{timeline}");
        Assert.All(jobs, j => Assert.True(IsPeriodic(j)));
        Assert.True(
            jobs.Count >= 4 && jobs.Count <= maxJobs, // never more jobs than ticks
            $"{jobs.Count} jobs in {elapsed.TotalSeconds:0.00} s, not between 4 and {maxJobs}:{Environment.NewLine}{timeline}");
    }

    [Fact]
    public async Task A_new_leader_skips_a_tick_the_previous_leader_inserted()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var driver = schema.Driver;

        // Every 10 minutes, with a catch-up window (the lease plus the election interval) over 10 minutes: the latest
        // tick is always recent enough to catch up, so each new leader inserts it, and only the first insert stays.
        var schedule = PeriodicSchedule.Every(TimeSpan.FromMinutes(10));
        var job = PeriodicJob.Create(schedule, () => new EverySecondArgs());
        var start = DateTimeOffset.UtcNow;

        // A past leader's expired lease: on PostgreSQL, an empty lease table isn't won until the server has been up for a
        // whole lease (design §5.5), which a test server may not have been.
        await schema.SetLeaderAsync("past-leader", TimeSpan.FromSeconds(-1), Ct);
        var first = await StartedAsync(driver, "node-a", job, leaderTtl: TimeSpan.FromMinutes(10));
        await WaitForAsync(schema, 1);
        await first.StopAsync(Ct);

        var second = await StartedAsync(driver, "node-b", job, leaderTtl: TimeSpan.FromMinutes(10));
        try
        {
            Assert.Equal("node-b", await schema.WaitForLeaderAsync(l => l == "node-b", TimeSpan.FromSeconds(20), Ct));
            await Task.Delay(TimeSpan.FromSeconds(1), Ct);
        }
        finally
        {
            await second.StopAsync(Ct);
        }

        // One job for the tick both leaders caught up, plus one for each tick that came due during the test (rarely any).
        var expected = 1;
        for (var tick = schedule.NextAfter(start)!.Value; tick <= DateTimeOffset.UtcNow; tick = schedule.NextAfter(tick)!.Value)
        {
            expected++;
        }

        Assert.Equal(expected, await schema.CountAsync(j => j.Kind == "every_second", Ct));
    }

    [Fact]
    public async Task A_leader_runs_periodic_jobs_added_while_it_runs_and_stops_those_removed()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        await schema.SetLeaderAsync("past-leader", TimeSpan.FromSeconds(-1), Ct); // see the test above
        // A long lease: a client that loses its lease and wins it back starts a new leadership, which inserts every
        // RunOnStart job again, as documented. With a 1 s lease, a late renewal on a loaded server could do that (#158).
        var client = await StartedAsync(
            schema.Driver, "node-a", PeriodicJob.Create(PeriodicSchedule.Every(TimeSpan.FromHours(1)), () => new IdleArgs()), leaderTtl: TimeSpan.FromMinutes(1));
        try
        {
            Assert.Equal("node-a", await schema.WaitForLeaderAsync(l => l == "node-a", TimeSpan.FromSeconds(20), Ct));

            // Added at runtime: one that runs on start, with an hourly schedule so only that insert happens, and one every second.
            client.PeriodicJobs.Add(new PeriodicJob(PeriodicSchedule.Every(TimeSpan.FromHours(1)), () => new InsertRequest(new AddedArgs())) { RunOnStart = true });
            client.PeriodicJobs.Add(new PeriodicJob(PeriodicSchedule.Cron("* * * * * *"), () => new InsertRequest(new EverySecondArgs())) { Id = "every-second" });
            await schema.WaitForCountAsync(j => j.Kind == "periodic_added", 1, TimeSpan.FromSeconds(10), Ct);
            await WaitForAsync(schema, 2);

            Assert.True(client.PeriodicJobs.RemoveById("every-second"));
            var atRemoval = await schema.CountAsync(j => j.Kind == "every_second", Ct);
            await Task.Delay(TimeSpan.FromSeconds(2.5), Ct);

            // A tick the enqueuer had already taken when the job was removed can still land, but no later one.
            Assert.InRange(await schema.CountAsync(j => j.Kind == "every_second", Ct), atRemoval, atRemoval + 1);
            // One insert for RunOnStart, which has no unique key. If the client became leader after the jobs were added,
            // that new leadership also caught up the hourly job's latest tick, at the top of the hour, when it fell
            // within the catch-up window (the lease plus the election interval). That job is unique for its tick.
            var added = (await schema.JobsAsync(Ct)).Where(j => j.Kind == "periodic_added").ToList();
            var withoutKey = 0;
            foreach (var job in added)
            {
                withoutKey += (await schema.UniqueAsync(job.Id, Ct)).Key is null ? 1 : 0;
            }

            Assert.True(withoutKey == 1 && added.Count <= 2, $"{added.Count} jobs, {withoutKey} of them without a tick key");
        }
        finally
        {
            await client.StopAsync(Ct);
        }
    }

    private static async Task<KopiClient> StartedAsync(IKopiDriver driver, string clientId, PeriodicJob? job = null, TimeSpan? leaderTtl = null)
    {
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["periodic_work"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(new IdleWorker()),
            ClientId = clientId,
            ElectInterval = TimeSpan.FromMilliseconds(200),
            LeaderTtl = leaderTtl ?? TimeSpan.FromSeconds(1),
            PeriodicJobs = [job ?? PeriodicJob.Create(PeriodicSchedule.Cron("* * * * * *"), () => new EverySecondArgs())],
        });
        await client.StartAsync(Ct);
        return client;
    }

    /// <summary>Waits until at least <paramref name="jobs"/> periodic jobs exist, other than those in <paramref name="except"/> if given.</summary>
    private static Task WaitForAsync(IntegrationSchema schema, int jobs, HashSet<long>? except = null) => schema.WaitForCountAsync(
        j => j.Kind == "every_second" && (except is null || !except.Contains(j.Id)), jobs, TimeSpan.FromSeconds(20), Ct);

    /// <summary>The periodic jobs, in id order.</summary>
    private static async Task<List<JobRow>> PeriodicJobsAsync(IntegrationSchema schema) =>
        [.. (await schema.JobsAsync(Ct)).Where(j => j.Kind == "every_second").OrderBy(j => j.Id)];

    private static bool IsPeriodic(JobRow job)
    {
        using var metadata = System.Text.Json.JsonDocument.Parse(job.MetadataJson);
        return metadata.RootElement.TryGetProperty("periodic", out var periodic) && periodic.ValueKind == System.Text.Json.JsonValueKind.True;
    }

    /// <summary>Inserted into the default queue, which no client works, so every inserted job stays to be counted.</summary>
    [JobKind("every_second")]
    public sealed record EverySecondArgs : IJobArgs;

    /// <summary>Inserted by a periodic job added at runtime, into the default queue.</summary>
    [JobKind("periodic_added")]
    public sealed record AddedArgs : IJobArgs;

    [JobKind("periodic_idle")]
    public sealed record IdleArgs : IJobArgs;

    private sealed class IdleWorker : Worker<IdleArgs>
    {
        public override Task WorkAsync(Job<IdleArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

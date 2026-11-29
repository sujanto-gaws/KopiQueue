using System.Text.Json.Nodes;
using KopiQueue.Execution;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>Insert middleware around the periodic enqueuer's batches (DQ-9: FR-INS-10, FR-PER-04).</summary>
public sealed partial class PeriodicJobTests
{
    [Fact]
    public async Task Insert_middleware_wraps_a_batch_of_periodic_jobs_and_its_changes_are_inserted()
    {
        InsertContext? seen = null;
        var (driver, enqueuer, bundle, time) = Create((context, next, ct) =>
        {
            seen = context;
            Assert.Null(context.Results);
            foreach (var job in context.Jobs)
            {
                Assert.True(job.Metadata["periodic"]!.GetValue<bool>());
                job.Metadata.Remove("periodic"); // it is put back
                job.Metadata["tenant"] = "acme";
                job.Priority = 3;
            }

            return next(ct);
        });
        bundle.Add(Job(Every(60), "a"));
        bundle.Add(Job(Every(60), "b"));
        await enqueuer.RunBatchAsync(Ct);
        Assert.Null(seen); // nothing was due, so there was no batch

        time.Advance(TimeSpan.FromSeconds(60));
        Assert.Equal(2, await enqueuer.RunBatchAsync(Ct));

        Assert.NotNull(seen);
        Assert.Equal((true, false, 2, 2), (seen.IsPeriodic, seen.IsFast, seen.Jobs.Count, seen.Results!.Count));
        Assert.Null(seen.Transaction);
        Assert.Equal(1, driver.Calls);
        Assert.All(driver.Inserts, insert =>
        {
            var metadata = JsonNode.Parse(insert.MetadataJson)!;
            Assert.Equal((true, "acme", 3), (metadata["periodic"]!.GetValue<bool>(), metadata["tenant"]!.GetValue<string>(), insert.Priority));
        });
    }

    [Fact]
    public async Task A_ticks_key_does_not_depend_on_the_middleware()
    {
        // Two leaders, for example during a deploy, must agree on the key or they would insert the same tick twice.
        var plain = await InsertOneTickAsync(null);
        var moved = await InsertOneTickAsync((context, next, ct) =>
        {
            context.Jobs[0].Queue = "elsewhere";
            return next(ct);
        });

        Assert.Equal(("default", "elsewhere"), (plain.Queue, moved.Queue));
        Assert.NotNull(plain.UniqueKey);
        Assert.Equal(plain.UniqueKey, moved.UniqueKey);
        Assert.Equal(((byte?)0b1111_1111, (byte?)0b1111_1111), (plain.UniqueStates, moved.UniqueStates));
    }

    [Fact]
    public async Task Uniqueness_set_by_middleware_replaces_the_ticks()
    {
        var tick = await InsertOneTickAsync(null);
        var replaced = await InsertOneTickAsync((context, next, ct) =>
        {
            context.Jobs[0].Unique = new UniqueOptions { ByArgs = true };
            return next(ct);
        });

        Assert.NotNull(replaced.UniqueKey);
        Assert.NotEqual(tick.UniqueKey, replaced.UniqueKey);
        Assert.NotEqual(tick.UniqueStates, replaced.UniqueStates);
    }

    [Theory]
    [InlineData("throws")]
    [InlineData("does not call next")]
    [InlineData("makes a job invalid")]
    public async Task A_middleware_failure_before_the_insert_loses_no_tick(string failure)
    {
        var failing = true;
        var (driver, enqueuer, bundle, time) = Create((context, next, ct) =>
        {
            switch (failing ? failure : "")
            {
                case "throws":
                    throw new TimeoutException("no tenant service");
                case "does not call next":
                    return Task.CompletedTask;
                case "makes a job invalid":
                    context.Jobs[0].Queue = "Not A Queue";
                    break;
            }

            return next(ct);
        });
        bundle.Add(Job(Every(60), runOnStart: true));

        await Assert.ThrowsAnyAsync<Exception>(() => enqueuer.RunBatchAsync(Ct));
        Assert.Empty(driver.Inserts);
        time.Advance(TimeSpan.FromSeconds(5)); // the retry, with the tick now due as well
        await Assert.ThrowsAnyAsync<Exception>(() => enqueuer.RunBatchAsync(Ct));
        Assert.Equal(0, driver.Calls);

        failing = false;
        Assert.Equal(2, await enqueuer.RunBatchAsync(Ct));

        Assert.Equal([false, true], driver.Inserts.Select(i => i.UniqueKey is not null)); // the start insert, then the tick
        Assert.Equal(0, await enqueuer.RunBatchAsync(Ct));
    }

    [Fact]
    public async Task A_middleware_failure_after_the_insert_does_not_insert_the_batch_again()
    {
        var calls = 0;
        var (driver, enqueuer, bundle, _) = Create(async (_, next, ct) =>
        {
            calls++;
            await next(ct);
            throw new InvalidOperationException("after the insert");
        });
        bundle.Add(Job(Every(3600), runOnStart: true)); // not unique: only not trying again keeps it from repeating

        Assert.Equal(1, await enqueuer.RunBatchAsync(Ct));
        Assert.Equal(0, await enqueuer.RunBatchAsync(Ct));

        Assert.Equal(1, calls);
        Assert.Null(Assert.Single(driver.Inserts).UniqueKey);
    }

    [Fact]
    public async Task Inserts_by_a_caller_are_not_periodic()
    {
        var periodic = new List<bool>();
        var client = new KopiClient(new KopiClientTests.RecordingDriver(), new KopiClientOptions
        {
            ArgsSerializer = Json,
            InsertMiddleware = [new PeriodicLambdaMiddleware((context, next, ct) =>
            {
                periodic.Add(context.IsPeriodic);
                return next(ct);
            })],
        });

        await client.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);
        await client.InsertManyAsync([new(new RebuildIndexArgs("a"))], cancellationToken: Ct);
        await client.InsertManyFastAsync([new(new RebuildIndexArgs("a"))], cancellationToken: Ct);

        Assert.Equal([false, false, false], periodic);
    }

    private static async Task<KopiQueue.Drivers.JobInsertParams> InsertOneTickAsync(
        Func<InsertContext, Func<CancellationToken, Task>, CancellationToken, Task>? middleware)
    {
        var (driver, enqueuer, bundle, time) = Create(middleware);
        bundle.Add(Job(Every(60)));
        await enqueuer.RunBatchAsync(Ct);
        time.Advance(TimeSpan.FromSeconds(60));
        await enqueuer.RunBatchAsync(Ct);
        return Assert.Single(driver.Inserts);
    }

    /// <summary>An enqueuer wired to its client's insert middleware, as the client wires it.</summary>
    private static (KopiClientTests.RecordingDriver Driver, PeriodicEnqueuer Enqueuer, PeriodicJobBundle Bundle, FakeTimeProvider Time) Create(
        Func<InsertContext, Func<CancellationToken, Task>, CancellationToken, Task>? middleware)
    {
        var driver = new KopiClientTests.RecordingDriver();
        var time = new FakeTimeProvider(Start);
        var client = new KopiClient(driver, new KopiClientOptions
        {
            ArgsSerializer = Json,
            TimeProvider = time,
            InsertMiddleware = middleware is null ? null : [new PeriodicLambdaMiddleware(middleware)],
        });
        var enqueuer = new PeriodicEnqueuer(
            driver, client.PeriodicJobs, client.Prepare, new PeriodicEnqueuerOptions { CatchUpWindow = TimeSpan.FromSeconds(1) },
            timeProvider: time, pipeline: client.PeriodicPipeline);
        return (driver, enqueuer, client.PeriodicJobs, time);
    }

    private sealed class PeriodicLambdaMiddleware(Func<InsertContext, Func<CancellationToken, Task>, CancellationToken, Task> invoke) : IJobInsertMiddleware
    {
        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken) =>
            invoke(context, next, cancellationToken);
    }
}

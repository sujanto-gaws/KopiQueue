using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// Insert and worker middleware on a real database, registered through <c>AddKopiQueue</c> (plan task 6.1: FR-INS-10,
/// FR-EXE-09).
/// </summary>
public abstract class MiddlewareTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Insert_middleware_stamps_jobs_in_and_out_of_a_transaction_and_worker_middleware_sees_them_in_the_jobs_scope()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        var seen = new SeenByMiddleware();
        builder.Services.AddSingleton(new Tenant("acme"));
        builder.Services.AddSingleton(seen);
        builder.Services.AddScoped<PerJob>();
        builder.Services.AddKopiQueue(kq => schema.UseIn(kq)
            .AddQueue("stamped", 2)
            .AddWorker<StampedArgs, StampedWorker>()
            .AddInsertMiddleware<TenantInsertMiddleware>()
            .AddWorkerMiddleware(new TenantWorkerMiddleware(seen)));
        using var host = builder.Build();
        await host.StartAsync(Ct);
        var client = host.Services.GetRequiredService<IKopiClient>();

        var pooled = (await client.InsertAsync(new StampedArgs(1), cancellationToken: Ct)).Job;
        long inTransaction;
        await using (var tx = await schema.BeginTransactionAsync(Ct))
        {
            inTransaction = (await client.InsertAsync(new StampedArgs(2), tx.Transaction, cancellationToken: Ct)).Job.Id;
            await tx.Transaction.CommitAsync(Ct);
        }

        foreach (var id in new[] { pooled.Id, inTransaction })
        {
            var done = await schema.WaitForStateAsync(id, JobState.Completed, Ct);
            Assert.Equal("stamped", done.Queue);
            Assert.Equal("acme", JsonNode.Parse(done.MetadataJson)!["tenant"]!.GetValue<string>());
            Assert.Contains("tenant-acme", done.Tags);
        }

        await host.StopAsync(Ct);

        Assert.Equal(new[] { pooled.Id, inTransaction }.Order(), seen.Tenants.Keys.Order());
        Assert.All(seen.Tenants.Values, tenant => Assert.Equal("acme", tenant));
        Assert.Equal(2, seen.Scopes.Count);
        Assert.All(seen.Scopes, pair => Assert.Equal(pair.Key, pair.Value)); // the middleware's PerJob is the worker's
    }

    [Fact]
    public async Task Insert_middleware_changes_reach_the_database_for_bulk_and_fast_inserts()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver, new KopiClientOptions { InsertMiddleware = [new PriorityInsertMiddleware()] });

        await client.InsertManyAsync([new(new StampedArgs(1)), new(new StampedArgs(2))], cancellationToken: Ct);
        Assert.Equal(2, await client.InsertManyFastAsync([new(new StampedArgs(3)), new(new StampedArgs(4))], cancellationToken: Ct));

        var jobs = await schema.JobsAsync(Ct);
        Assert.Equal(4, jobs.Count);
        Assert.All(jobs, job => Assert.Equal(("bulk", 4, 3), (job.Queue, job.Priority, job.MaxAttempts)));
        Assert.All(jobs, job => Assert.Equal(job.Tags.Count == 1 ? "fast" : null, job.Tags.SingleOrDefault()));
        Assert.Equal(2, jobs.Count(job => job.Tags.Count == 1));
    }

    [Fact]
    public async Task Insert_middleware_runs_for_the_periodic_jobs_a_leader_inserts()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var middleware = new PeriodicStampMiddleware();
        var client = new KopiClient(schema.Driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["unused"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(new IdleWorker()),
            ElectInterval = TimeSpan.FromMilliseconds(500),
            InsertMiddleware = [middleware],
            PeriodicJobs = [new PeriodicJob(PeriodicSchedule.Every(TimeSpan.FromSeconds(1)), () => new InsertRequest(new StampedArgs(1))) { RunOnStart = true }],
        });
        await client.StartAsync(Ct);
        try
        {
            await schema.WaitForCountAsync(j => j.Kind == "stamped", 3, TimeSpan.FromSeconds(30), Ct);
        }
        finally
        {
            await client.StopAsync(Ct);
        }

        var jobs = (await schema.JobsAsync(Ct)).Where(j => j.Kind == "stamped").ToList();
        Assert.All(jobs, job =>
        {
            var metadata = JsonNode.Parse(job.MetadataJson)!;
            Assert.Equal(("moved", true, "acme"), (job.Queue, metadata["periodic"]!.GetValue<bool>(), metadata["tenant"]!.GetValue<string>()));
        });
        Assert.NotEmpty(middleware.Periodic);
        Assert.All(middleware.Periodic, Assert.True);
    }

    [JobKind("stamped")]
    public sealed record StampedArgs(int N) : IJobArgs;

    private sealed record Tenant(string Name);

    /// <summary>A scoped dependency: one per job.</summary>
    private sealed class PerJob
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    private sealed class SeenByMiddleware
    {
        /// <summary>The tenant worker middleware read from each job's metadata, by job id.</summary>
        public ConcurrentDictionary<long, string> Tenants { get; } = new();

        /// <summary>The <see cref="PerJob"/> the middleware resolved, and the one the worker got.</summary>
        public ConcurrentDictionary<Guid, Guid> Scopes { get; } = new();

        public ConcurrentDictionary<long, Guid> MiddlewareScopes { get; } = new();
    }

    /// <summary>Created from the application's services: it needs the <see cref="Tenant"/>.</summary>
    private sealed class TenantInsertMiddleware(Tenant tenant) : IJobInsertMiddleware
    {
        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            foreach (var job in context.Jobs)
            {
                job.Queue = "stamped";
                job.Metadata["tenant"] = tenant.Name;
                job.Tags.Add("tenant-" + tenant.Name);
            }

            return next(cancellationToken);
        }
    }

    private sealed class TenantWorkerMiddleware(SeenByMiddleware seen) : IWorkerMiddleware
    {
        public Task InvokeAsync(JobContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            seen.Tenants[context.Job.Id] = JsonNode.Parse(context.Job.MetadataJson)!["tenant"]!.GetValue<string>();
            seen.MiddlewareScopes[context.Job.Id] = context.Services.GetRequiredService<PerJob>().Id;
            return next(cancellationToken);
        }
    }

    private sealed class StampedWorker(PerJob perJob, SeenByMiddleware seen) : Worker<StampedArgs>
    {
        public override Task WorkAsync(Job<StampedArgs> job, CancellationToken cancellationToken)
        {
            seen.Scopes[seen.MiddlewareScopes[job.Id]] = perJob.Id;
            return Task.CompletedTask;
        }
    }

    private sealed class PeriodicStampMiddleware : IJobInsertMiddleware
    {
        public ConcurrentQueue<bool> Periodic { get; } = new();

        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            Periodic.Enqueue(context.IsPeriodic);
            foreach (var job in context.Jobs)
            {
                job.Queue = "moved";
                job.Metadata["tenant"] = "acme";
            }

            return next(cancellationToken);
        }
    }

    private sealed class IdleWorker : Worker<StampedArgs>
    {
        public override Task WorkAsync(Job<StampedArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class PriorityInsertMiddleware : IJobInsertMiddleware
    {
        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            foreach (var job in context.Jobs)
            {
                job.Queue = "bulk";
                job.Priority = 4;
                job.MaxAttempts = 3;
                if (context.IsFast)
                {
                    job.Tags.Add("fast");
                }
            }

            return next(cancellationToken);
        }
    }
}

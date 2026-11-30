using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// A client hosted with <c>AddKopiQueue</c> works jobs on a real database, configured from appsettings-style
/// configuration and registered with the driver's <c>Use…</c> method (plan tasks 2.8 and 5.8: FR-HST-01, -02, -04,
/// FR-DB-03; M2 exit criterion, including <c>PollOnly</c>).
/// </summary>
public abstract class HostingTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    /// <summary>The driver's fixture.</summary>
    protected TFixture Fixture => db;

    /// <summary>The current test's cancellation token.</summary>
    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("Auto", "00:05:00")] // only a notification can pick the job up in time
    [InlineData("PollOnly", "00:00:00.200")]
    public async Task A_hosted_client_works_jobs_inserted_elsewhere_with_dependencies_from_a_scope_per_job(string mode, string poll)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        Assert.SkipWhen(mode == "Auto" && !db.HasNotifications, "The driver has no notifications: the PollOnly case covers it.");
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["KopiQueue:Queues:hosted:MaxWorkers"] = "4",
            ["KopiQueue:NotificationMode"] = mode,
            ["KopiQueue:FetchPollInterval"] = poll,
            ["KopiQueue:FetchCooldown"] = "00:00:00.005",
        });
        var seen = new Seen();
        builder.Services.AddSingleton(seen);
        builder.Services.AddScoped<PerJob>();
        builder.Services
            .AddKopiQueue(kq => schema.UseIn(kq).AddWorker<HostedArgs, HostedWorker>())
            .BindConfiguration("KopiQueue");
        using var host = builder.Build();
        await host.StartAsync(Ct);
        await Task.Delay(300, Ct); // the initial fetch has run and, with Auto, the listener is up

        var elsewhere = new KopiClient(schema.Driver);
        var ids = new List<long>();
        for (var i = 0; i < 3; i++)
        {
            ids.Add((await elsewhere.InsertAsync(new HostedArgs(i), new InsertOptions { Queue = "hosted" }, Ct)).Job.Id);
        }

        foreach (var id in ids)
        {
            await schema.WaitForStateAsync(id, JobState.Completed, Ct);
        }

        await host.StopAsync(Ct);

        Assert.Equal(3, seen.Scopes.Distinct().Count()); // a new scope, and so a new PerJob, for each job
        Assert.False(host.Services.GetRequiredService<KopiClient>().IsWorking);
    }

    [Fact]
    public async Task A_hosted_client_works_the_jobs_it_inserts_at_once_whatever_its_poll_interval()
    {
        // The hosted client's own inserts wake its producers in-process, with or without notifications (FR-DB-04).
        await using var schema = await db.CreateSchemaAsync(Ct);
        using var host = Hosted(services => services.AddKopiQueue(kq => schema.UseIn(kq)
            .AddQueue("hosted", 1)
            .AddWorker<HostedArgs, HostedWorker>()
            .Configure(o => o.FetchPollInterval = TimeSpan.FromMinutes(5))));
        await host.StartAsync(Ct);
        await Task.Delay(300, Ct); // past the initial fetch

        var id = (await host.Services.GetRequiredService<IKopiClient>().InsertAsync(new HostedArgs(1), new InsertOptions { Queue = "hosted" }, Ct)).Job.Id;
        await schema.WaitForStateAsync(id, JobState.Completed, Ct);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_worker_gets_its_job_and_the_client_that_works_it()
    {
        // FR-EXE-07: the job is a parameter, and the client is injected like any other service.
        await using var schema = await db.CreateSchemaAsync(Ct);
        using var host = Hosted(services => services.AddKopiQueue(kq => schema.UseIn(kq)
            .AddQueue("hosted", 1)
            .AddWorker<ParentArgs, ParentWorker>()
            .AddWorker<HostedArgs, HostedWorker>()
            .Configure(o => o.FetchPollInterval = TimeSpan.FromMinutes(5))));
        await host.StartAsync(Ct);
        var client = host.Services.GetRequiredService<IKopiClient>();

        var parent = (await client.InsertAsync(
            new ParentArgs(7), new InsertOptions { Queue = "hosted", Metadata = new JsonObject { ["tenant"] = "acme" } }, Ct)).Job.Id;
        await schema.WaitForStateAsync(parent, JobState.Completed, Ct);

        var child = Assert.Single((await client.JobListAsync(new JobListParams { Kinds = ["hosted"] }, Ct)).Jobs);
        Assert.Equal(7, JsonNode.Parse(child.ArgsJson)!["n"]!.GetValue<int>());
        Assert.Equal([$"parent-{parent}", "attempt-1", "tenant-acme"], child.Tags);
        await schema.WaitForStateAsync(child.Id, JobState.Completed, Ct); // woken in-process, so it was this client
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_working_client_is_healthy()
    {
        // Plan task 6.5 (FR-OBS-05): with notifications, healthy means that the notifier has connected.
        await using var schema = await db.CreateSchemaAsync(Ct);
        using var host = Hosted(services =>
        {
            services.AddKopiQueue(kq => schema.UseIn(kq).AddQueue("hosted", 1).AddWorker<HostedArgs, HostedWorker>());
            services.AddHealthChecks().AddKopiQueue();
        });
        await host.StartAsync(Ct);

        var report = await HealthAsync(host, r => r.Status == HealthStatus.Healthy);

        Assert.Equal(3, report.Entries.Count);
        Assert.Equal(db.HasNotifications, report.Entries["kopiqueue-notifier"].Data.ContainsKey("connected"));
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task The_database_is_unhealthy_while_the_tables_are_missing()
    {
        // Insert-only: nothing else uses the tables while they are dropped and created.
        await using var schema = await db.CreateSchemaAsync(Ct);
        using var host = Hosted(services =>
        {
            services.AddKopiQueue(kq => schema.UseIn(kq));
            services.AddHealthChecks().AddKopiQueue();
        });
        var migrator = schema.Driver.CreateMigrator();

        await migrator.MigrateAsync(MigrationDirection.Down, new MigrateOptions { TargetVersion = 0 }, Ct);
        var missing = await HealthAsync(host, _ => true);
        await migrator.MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        var back = await HealthAsync(host, _ => true);

        Assert.Equal((HealthStatus.Unhealthy, HealthStatus.Healthy), (missing.Entries["kopiqueue-database"].Status, back.Status));
        Assert.IsAssignableFrom<System.Data.Common.DbException>(missing.Entries["kopiqueue-database"].Exception);
    }

    [Fact]
    public async Task Hosts_that_migrate_on_startup_can_start_together_on_an_empty_schema()
    {
        // Plan task 6.7 (FR-MIG-07). CreateSchemaAsync migrates, so go back to an empty schema first.
        await using var schema = await db.CreateSchemaAsync(Ct);
        var migrator = schema.Driver.CreateMigrator();
        await migrator.MigrateAsync(MigrationDirection.Down, new MigrateOptions { TargetVersion = 0 }, Ct);
        using var first = Hosted(services => services.AddKopiQueue(kq => schema.UseIn(kq).Configure(o => o.MigrateOnStartup = true)));
        using var second = Hosted(services => services.AddKopiQueue(kq => schema.UseIn(kq).Configure(o => o.MigrateOnStartup = true)));

        await Task.WhenAll(first.StartAsync(Ct), second.StartAsync(Ct));

        Assert.True((await migrator.ValidateAsync(Ct)).IsCurrent);
        var inserted = await first.Services.GetRequiredService<IKopiClient>().InsertAsync(new HostedArgs(1), cancellationToken: Ct);
        Assert.Equal(JobState.Available, inserted.Job.State);
        await Task.WhenAll(first.StopAsync(Ct), second.StopAsync(Ct));
    }

    /// <summary>The host's first health report that meets <paramref name="condition"/>, within 15 s.</summary>
    protected static async Task<HealthReport> HealthAsync(IHost host, Func<HealthReport, bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            var report = await host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(Ct);
            if (condition(report))
            {
                return report;
            }

            Assert.True(DateTime.UtcNow < limit, "Not reported within 15 s: " + string.Join("; ", report.Entries.Select(e => $"{e.Key}: {e.Value.Status}")));
            await Task.Delay(20, Ct);
        }
    }

    /// <summary>A host with the services <see cref="HostedWorker"/> needs, plus <paramref name="configure"/>'s.</summary>
    protected static IHost Hosted(Action<IServiceCollection> configure)
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton(new Seen());
        builder.Services.AddScoped<PerJob>();
        configure(builder.Services);
        return builder.Build();
    }

    [JobKind("hosted")]
    public sealed record HostedArgs(int N) : IJobArgs;

    [JobKind("hosted_parent")]
    public sealed record ParentArgs(int N) : IJobArgs;

    /// <summary>Inserts a job from inside a job, tagged with what the job says about itself.</summary>
    protected sealed class ParentWorker(IKopiClient client) : Worker<ParentArgs>
    {
        public override Task WorkAsync(Job<ParentArgs> job, CancellationToken cancellationToken) =>
            client.InsertAsync(
                new HostedArgs(job.Args.N),
                new InsertOptions { Queue = "hosted", Tags = [$"parent-{job.Id}", $"attempt-{job.Attempt}", $"tenant-{job.Metadata["tenant"]}"] },
                cancellationToken);
    }

    /// <summary>The scopes jobs ran in.</summary>
    protected sealed class Seen
    {
        public ConcurrentBag<Guid> Scopes { get; } = [];
    }

    /// <summary>A scoped dependency: one per job.</summary>
    protected sealed class PerJob
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    /// <summary>Records the scope each job ran in.</summary>
    protected sealed class HostedWorker(PerJob perJob, Seen seen) : Worker<HostedArgs>
    {
        public override Task WorkAsync(Job<HostedArgs> job, CancellationToken cancellationToken)
        {
            seen.Scopes.Add(perJob.Id);
            return Task.CompletedTask;
        }
    }
}

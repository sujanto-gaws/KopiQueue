using KopiQueue.Migrations;
using KopiQueue.Tests.Migrations;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace KopiQueue.Tests;

/// <summary><c>AddKopiQueue</c>: registration, configuration binding and validation, and the hosted service (plan task 2.8: FR-HST-01, -02).</summary>
public sealed class HostingTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void The_client_is_registered_once_as_itself_and_as_IKopiClient_with_a_hosted_service()
    {
        using var host = Host(kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()));

        var client = host.Services.GetRequiredService<KopiClient>();

        Assert.Same(client, host.Services.GetRequiredService<IKopiClient>());
        Assert.Same(client, host.Services.GetRequiredService<KopiClient>());
        Assert.Single(host.Services.GetServices<IHostedService>(), s => s.GetType().Name == "KopiQueueHostedService");
    }

    [Fact]
    public void Configuration_is_bound_and_overrides_what_code_set()
    {
        using var host = Host(
            kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 50).AddQueue("email", 10)
                .AddWorker(new KopiClientLifecycleTests.NoopWorker()).UseArgsSerializer(KopiClientLifecycleTests.Json),
            new()
            {
                ["KopiQueue:Queues:default:MaxWorkers"] = "5",
                ["KopiQueue:Queues:reports:MaxWorkers"] = "2",
                ["KopiQueue:ClientId"] = "worker-1",
                ["KopiQueue:JobTimeout"] = "00:05:00",
                ["KopiQueue:SoftStopTimeout"] = "00:00:10",
                ["KopiQueue:NotificationMode"] = "PollOnly",
                ["KopiQueue:CompleterMode"] = "Inline",
                ["KopiQueue:FetchBatchMax"] = "200",
            });

        var options = host.Services.GetRequiredService<IOptions<KopiQueueOptions>>().Value;

        Assert.Equal(
            [("default", 5), ("email", 10), ("reports", 2)],
            options.Queues.OrderBy(q => q.Key, StringComparer.Ordinal).Select(q => (q.Key, q.Value.MaxWorkers)));
        Assert.Equal(
            ("worker-1", TimeSpan.FromMinutes(5), (TimeSpan?)TimeSpan.FromSeconds(10), NotificationMode.PollOnly, CompleterMode.Inline, 200),
            (options.ClientId, options.JobTimeout, options.SoftStopTimeout, options.NotificationMode, options.CompleterMode, options.FetchBatchMax));
        Assert.Equal("worker-1", host.Services.GetRequiredService<KopiClient>().ClientId);
    }

    [Fact]
    public void A_queues_fetch_settings_come_from_code_and_configuration_which_keeps_what_it_does_not_set()
    {
        using var host = Host(
            kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 50).AddQueue("email", 10)
                .Configure(o => o.Queues["email"].FetchPollInterval = TimeSpan.FromSeconds(30))
                .AddWorker(new KopiClientLifecycleTests.NoopWorker()).UseArgsSerializer(KopiClientLifecycleTests.Json),
            new()
            {
                ["KopiQueue:Queues:email:FetchCooldown"] = "00:00:02",
                ["KopiQueue:Queues:reports:MaxWorkers"] = "2",
                ["KopiQueue:Queues:reports:FetchPollInterval"] = "00:01:00",
            });

        var options = host.Services.GetRequiredService<IOptions<KopiQueueOptions>>().Value;
        var client = Hosting.KopiQueueClientFactory.ToClientOptions(options, new KopiQueueBuilder(new ServiceCollection()), services: null);

        Assert.Equal(
            [
                ("default", 50, null, null),
                ("email", 10, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(2)),
                ("reports", 2, (TimeSpan?)TimeSpan.FromMinutes(1), (TimeSpan?)null),
            ],
            client.Queues!.OrderBy(q => q.Key, StringComparer.Ordinal)
                .Select(q => (q.Key, q.Value.MaxWorkers, q.Value.FetchPollInterval, q.Value.FetchCooldown)));
    }

    [Fact]
    public async Task An_invalid_queue_fetch_setting_fails_host_startup()
    {
        using var host = Host(
            kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 1)
                .AddWorker(new KopiClientLifecycleTests.NoopWorker()).UseArgsSerializer(KopiClientLifecycleTests.Json),
            new() { ["KopiQueue:Queues:default:FetchPollInterval"] = "50.00:00:00" });

        var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));

        Assert.Contains("Queue 'default': FetchPollInterval", Assert.Single(error.Failures), StringComparison.Ordinal);
    }

    /// <summary>The times are checked when the host starts, even if it only inserts jobs.</summary>
    [Theory]
    [MemberData(nameof(KopiClientLifecycleTests.TooLongTimes), MemberType = typeof(KopiClientLifecycleTests))]
    public async Task A_time_over_its_limit_fails_the_startup_of_an_insert_only_host(string setting, TimeSpan tooLong, string expected)
    {
        using var host = Host(
            kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()),
            new() { [$"KopiQueue:{setting}"] = tooLong.ToString() });

        var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));

        Assert.Equal(expected, Assert.Single(error.Failures));
    }

    [Fact]
    public async Task A_host_that_works_jobs_starts_and_stops_with_every_time_at_its_limit()
    {
        using var host = Host(
            kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 1)
                .AddWorker(new KopiClientLifecycleTests.NoopWorker()).UseArgsSerializer(KopiClientLifecycleTests.Json),
            new()
            {
                ["KopiQueue:JobTimeout"] = "49.00:00:00",
                ["KopiQueue:SoftStopTimeout"] = "49.00:00:00",
                ["KopiQueue:HardStopGrace"] = "49.00:00:00",
                ["KopiQueue:SchedulerInterval"] = "45.00:00:00",
                ["KopiQueue:ElectInterval"] = "37.00:00:00",
                ["KopiQueue:LeaderTtl"] = "74.00:00:00",
            });

        await host.StartAsync(Ct);
        Assert.True(host.Services.GetRequiredService<KopiClient>().IsWorking);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task An_invalid_configuration_fails_host_startup_listing_every_problem()
    {
        using var host = Host(
            kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 0),
            new() { ["KopiQueue:FetchPollInterval"] = "00:00:00" });

        var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));

        Assert.Equal(3, error.Failures.Count());
        Assert.Contains(error.Failures, f => f.Contains("MaxWorkers", StringComparison.Ordinal));
        Assert.Contains(error.Failures, f => f.Contains("FetchPollInterval", StringComparison.Ordinal));
        Assert.Contains(error.Failures, f => f.Contains("no workers", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_workers_args_type_without_json_metadata_fails_host_startup()
    {
        using var host = Host(kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 1)
            .AddWorker(new KopiClientLifecycleTests.NoopWorker())
            .UseArgsSerializer(new KopiQueue.Serialization.SystemTextJsonArgsSerializer(WebJsonContext.Default)));

        var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));

        Assert.Contains("[JsonSerializable(typeof(NoopArgs))]", Assert.Single(error.Failures), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_missing_driver_fails_host_startup()
    {
        using var host = Host(_ => { });

        var error = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync(Ct));

        Assert.Contains("UseNpgsql", Assert.Single(error.Failures), StringComparison.Ordinal);
    }

    [Fact]
    public async Task An_insert_only_host_starts_and_stops_without_touching_the_database()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        using var host = Host(kq => kq.UseDriver(_ => driver));

        await host.StartAsync(Ct);
        await Task.Delay(100, Ct);
        await host.StopAsync(Ct);

        Assert.Equal((0, 0), (driver.Fetches, driver.ListenerRequests));
    }

    [Fact]
    public async Task The_host_starts_and_stops_a_working_client()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        using var host = Host(
            kq => kq.UseDriver(_ => driver).AddQueue("default", 2).AddWorker(new KopiClientLifecycleTests.NoopWorker())
                .UseArgsSerializer(KopiClientLifecycleTests.Json),
            new() { ["KopiQueue:FetchPollInterval"] = "00:00:00.020" });
        var client = host.Services.GetRequiredService<KopiClient>();

        await host.StartAsync(Ct);
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (driver.Fetches == 0)
        {
            Assert.True(DateTime.UtcNow < limit, "The client did not fetch.");
            await Task.Delay(10, Ct);
        }

        var working = client.IsWorking;
        await host.StopAsync(Ct);

        Assert.True(working);
        Assert.False(client.IsWorking);
    }

    /// <summary>Registered first, the other service stops after the client (#202).</summary>
    [Fact]
    public async Task When_the_client_fails_to_stop_the_host_still_stops_its_other_services_and_then_throws()
    {
        var (clock, other) = (new FailingClock(), new OtherService());
        using var host = Host(
            kq =>
            {
                kq.Services.Insert(0, ServiceDescriptor.Singleton<IHostedService>(other));
                kq.Services.AddSingleton<TimeProvider>(clock);
                kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver()).AddQueue("default", 1)
                    .AddWorker(new KopiClientLifecycleTests.NoopWorker()).UseArgsSerializer(KopiClientLifecycleTests.Json);
            });
        await host.StartAsync(Ct);

        clock.TimersFail = true;
        var error = await Assert.ThrowsAsync<AggregateException>(() => host.StopAsync(Ct));

        Assert.All(error.Flatten().InnerExceptions, e => Assert.Equal("The timer could not be started.", e.Message));
        Assert.True(other.Stopped);
        Assert.Equal(ClientState.Stopped, host.Services.GetRequiredService<KopiClient>().GetHealth().State);
    }

    private sealed class OtherService : IHostedService
    {
        public bool Stopped { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken)
        {
            Stopped = true;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Migrate_on_startup_migrates_before_any_hosted_service_starts()
    {
        var database = new FakeDriver();
        var builder = Microsoft.Extensions.Hosting.Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["KopiQueue:MigrateOnStartup"] = "true" });
        builder.Services.AddSingleton<IHostedService>(new OnStart(() => database.Log.Add("app started"))); // before KopiQueue's
        builder.Services.AddKopiQueue(kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver { Migrator = Migrator(database) }))
            .BindConfiguration("KopiQueue");
        using var host = builder.Build();

        await host.StartAsync(Ct);
        await host.StopAsync(Ct);

        Assert.Equal([1, 2], database.Applied);
        Assert.Equal("app started", database.Log[^1]);
    }

    [Fact]
    public async Task Migrate_on_startup_leaves_a_newer_database_alone_and_starts()
    {
        var database = new FakeDriver { Applied = [1, 2, 3] };
        using var host = Host(kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver { Migrator = Migrator(database) })
            .Configure(o => o.MigrateOnStartup = true));

        await host.StartAsync(Ct);
        await host.StopAsync(Ct);

        Assert.Equal([1, 2, 3], database.Applied);
        Assert.DoesNotContain(database.Log, entry => entry.StartsWith("exec", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_failed_migration_on_startup_fails_host_startup_before_the_client_starts()
    {
        var database = new FakeDriver { FailOn = 2 };
        var driver = new KopiClientLifecycleTests.IdleDriver { Migrator = Migrator(database) };
        using var host = Host(kq => kq.UseDriver(_ => driver).AddQueue("default", 1).AddWorker(new KopiClientLifecycleTests.NoopWorker())
            .UseArgsSerializer(KopiClientLifecycleTests.Json).Configure(o => o.MigrateOnStartup = true));

        await Assert.ThrowsAsync<KopiQueueMigrationException>(() => host.StartAsync(Ct));

        Assert.False(host.Services.GetRequiredService<KopiClient>().IsWorking);
        Assert.Equal(0, driver.Fetches);
    }

    [Fact]
    public async Task By_default_startup_does_not_migrate()
    {
        var database = new FakeDriver();
        using var host = Host(kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver { Migrator = Migrator(database) }));

        await host.StartAsync(Ct);
        await host.StopAsync(Ct);

        Assert.Empty(database.Log);
    }

    private static KopiMigrator Migrator(FakeDriver database) => new(
        database, "main",
        [.. Enumerable.Range(1, 2).Select(v => new Migration("main", v, $"v{v}", new MigrationScript("UP", true), new MigrationScript("DOWN", true)))]);

    private sealed class OnStart(Action start) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            start();
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    [Fact]
    public void Adding_KopiQueue_twice_is_refused()
    {
        var services = new ServiceCollection();
        services.AddKopiQueue(_ => { });

        Assert.Throws<InvalidOperationException>(() => services.AddKopiQueue(_ => { }));
    }

    private static IHost Host(Action<KopiQueueBuilder> configure, Dictionary<string, string?>? settings = null)
    {
        var builder = Microsoft.Extensions.Hosting.Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Configuration.AddInMemoryCollection(settings ?? []);
        builder.Services.AddKopiQueue(configure).BindConfiguration("KopiQueue");
        return builder.Build();
    }
}

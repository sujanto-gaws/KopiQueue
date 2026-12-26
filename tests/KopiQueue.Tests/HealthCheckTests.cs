using KopiQueue.Drivers;
using KopiQueue.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace KopiQueue.Tests;

/// <summary>The health checks, through a host and its health check service (plan task 6.5: FR-OBS-05, NFR-REL-04, -04a).</summary>
public sealed class HealthCheckTests
{
    private const string Completer = "kopiqueue-completer";
    private const string Database = "kopiqueue-database";
    private const string Producers = "kopiqueue-producers";
    private const string Notifier = "kopiqueue-notifier";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_working_client_that_only_polls_is_healthy()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        using var host = Working(driver);
        await host.StartAsync(Ct);

        var report = await CheckAsync(host);

        Assert.Equal([Completer, Database, Notifier, Producers], report.Entries.Keys.Order(StringComparer.Ordinal));
        Assert.All(report.Entries.Values, e => Assert.Equal(HealthStatus.Healthy, e.Status));
        Assert.Equal(
            [("failedWrites", 0), ("oldestPendingSeconds", 0d), ("pending", 0)],
            report.Entries[Completer].Data.OrderBy(d => d.Key, StringComparer.Ordinal).Select(d => (d.Key, d.Value)));
        Assert.Equal("*", driver.LastQueueGet); // a name no queue can have, so never a locked row
        Assert.Equal(
            [("jobs.failedFetches", 0), ("jobs.maxWorkers", 3), ("jobs.paused", false), ("jobs.running", 0)],
            report.Entries[Producers].Data.OrderBy(d => d.Key, StringComparer.Ordinal).Select(d => (d.Key, d.Value)));
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task An_insert_only_client_is_healthy_while_its_database_is()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        using var host = Host(kq => kq.UseDriver(_ => driver));
        await host.StartAsync(Ct);

        var up = await CheckAsync(host);
        driver.Failure = new InvalidOperationException("down");
        var down = await CheckAsync(host);

        Assert.Equal(HealthStatus.Healthy, up.Status);
        Assert.Equal(
            (HealthStatus.Unhealthy, HealthStatus.Healthy, HealthStatus.Healthy),
            (down.Entries[Database].Status, down.Entries[Producers].Status, down.Entries[Notifier].Status));
    }

    [Fact]
    public async Task An_outage_makes_the_database_and_the_producers_unhealthy_until_it_ends()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        using var host = Working(driver);
        await host.StartAsync(Ct);

        driver.Failure = new InvalidOperationException("server db-1 refused");
        var down = await CheckUntilAsync(host, r => r.Entries[Producers].Status == HealthStatus.Unhealthy);
        driver.Failure = null;
        var up = await CheckUntilAsync(host, r => r.Status == HealthStatus.Healthy);

        Assert.Equal(HealthStatus.Unhealthy, down.Entries[Database].Status);
        Assert.All([down.Entries[Database], down.Entries[Producers]], e =>
        {
            Assert.Equal("server db-1 refused", e.Exception?.Message);
            Assert.DoesNotContain("db-1", e.Description, StringComparison.Ordinal);
        });
        Assert.Contains("'jobs'", down.Entries[Producers].Description, StringComparison.Ordinal);
        Assert.True((int)down.Entries[Producers].Data["jobs.failedFetches"] > 0);
        Assert.Equal(0, up.Entries[Producers].Data["jobs.failedFetches"]);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task The_producers_follow_the_clients_start_and_stop()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver();
        using var host = Working(driver);

        var before = await CheckAsync(host);
        var hold = driver.HoldFetches();
        await host.StartAsync(Ct);
        await hold.Entered.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        var stop = host.StopAsync(Ct);
        var stopping = await CheckUntilAsync(host, r => r.Entries[Producers].Status != HealthStatus.Healthy);
        Assert.False(stop.IsCompleted);
        hold.Release();
        await stop;
        var stopped = await CheckAsync(host);

        Assert.Equal(
            (HealthStatus.Unhealthy, HealthStatus.Degraded, HealthStatus.Unhealthy),
            (before.Entries[Producers].Status, stopping.Entries[Producers].Status, stopped.Entries[Producers].Status));
        Assert.Contains("not started", before.Entries[Producers].Description, StringComparison.Ordinal);
        Assert.Contains("is stopping", stopping.Entries[Producers].Description, StringComparison.Ordinal);
        Assert.Contains("has stopped", stopped.Entries[Producers].Description, StringComparison.Ordinal);
        Assert.All([before, stopping, stopped], r => Assert.Equal(HealthStatus.Healthy, r.Entries[Notifier].Status));
    }

    [Fact]
    public async Task The_notifier_is_degraded_while_it_is_not_connected()
    {
        var listener = new NotifierTests.FakeListener();
        var first = listener.Script(new NotifierTests.FakeConnection());
        using var host = Working(new KopiClientLifecycleTests.IdleDriver { Listener = listener });
        await host.StartAsync(Ct);

        var connected = await CheckUntilAsync(host, r => r.Entries[Notifier].Status == HealthStatus.Healthy);
        first.Fail(new InvalidOperationException("lost")); // the next connect waits: nothing more is scripted
        var lost = await CheckUntilAsync(host, r => r.Entries[Notifier].Status != HealthStatus.Healthy);

        Assert.Equal(
            [("connected", true), ("reconnects", 0)],
            connected.Entries[Notifier].Data.OrderBy(d => d.Key, StringComparer.Ordinal).Select(d => (d.Key, d.Value)));
        Assert.Equal((HealthStatus.Degraded, false), (lost.Entries[Notifier].Status, lost.Entries[Notifier].Data["connected"]));
        Assert.Equal(HealthStatus.Degraded, lost.Status); // the rest is healthy: the client still polls
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task The_notifier_reports_its_last_reconnect()
    {
        var listener = new NotifierTests.FakeListener();
        var first = listener.Script(new NotifierTests.FakeConnection());
        listener.Script(new NotifierTests.FakeConnection());
        using var host = Working(new KopiClientLifecycleTests.IdleDriver { Listener = listener });
        await host.StartAsync(Ct);
        await CheckUntilAsync(host, r => r.Entries[Notifier].Status == HealthStatus.Healthy);
        var before = DateTimeOffset.UtcNow;

        first.Fail(new InvalidOperationException("lost"));
        var report = await CheckUntilAsync(host, r => r.Entries[Notifier].Data["reconnects"] is 1);

        var notifier = report.Entries[Notifier];
        Assert.Equal((HealthStatus.Healthy, true), (notifier.Status, notifier.Data["connected"]));
        Assert.InRange((DateTimeOffset)notifier.Data["lastReconnectAt"], before, DateTimeOffset.UtcNow);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_notifier_disabled_by_a_configuration_error_is_degraded_and_says_so()
    {
        var listener = new NotifierTests.FakeListener();
        listener.Script(new KopiQueueConfigurationException("pooled"));
        using var host = Working(new KopiClientLifecycleTests.IdleDriver { Listener = listener });
        await host.StartAsync(Ct);

        var report = await CheckUntilAsync(
            host, r => r.Entries[Notifier].Description!.Contains("configuration error", StringComparison.Ordinal));

        Assert.Equal(HealthStatus.Degraded, report.Entries[Notifier].Status);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_database_check_that_times_out_is_unhealthy_even_if_the_provider_reports_the_cancel_as_an_error()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver { QueueGetHangs = true };
        using var host = Host(kq => kq.UseDriver(_ => driver), timeout: TimeSpan.FromMilliseconds(50));

        var report = await CheckAsync(host);

        Assert.Equal(HealthStatus.Unhealthy, report.Entries[Database].Status);
        Assert.IsType<OperationCanceledException>(report.Entries[Database].Exception, exactMatch: false);
    }

    [Fact]
    public async Task Cancelling_the_check_is_not_reported_as_an_outage()
    {
        using var host = Host(kq => kq.UseDriver(_ => new KopiClientLifecycleTests.IdleDriver { QueueGetHangs = true }));
        using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(cancel.Token));
    }

    [Fact]
    public async Task The_registrations_have_the_tags_and_timeout_and_their_failure_status_can_be_changed()
    {
        var driver = new KopiClientLifecycleTests.IdleDriver { Failure = new InvalidOperationException("down") };
        using var host = Host(
            kq => kq.UseDriver(_ => driver),
            TimeSpan.FromSeconds(5),
            services => services.Configure<HealthCheckServiceOptions>(
                o => o.Registrations.Single(r => r.Name == Database).FailureStatus = HealthStatus.Degraded));

        var registrations = host.Services.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations;
        var report = await CheckAsync(host);

        Assert.Equal(4, registrations.Count);
        Assert.All(registrations, r => Assert.Equal((TimeSpan.FromSeconds(5), "ready"), (r.Timeout, Assert.Single(r.Tags))));
        Assert.Equal(HealthStatus.Degraded, report.Entries[Database].Status);
        Assert.Throws<ArgumentNullException>(() => KopiQueueHealthChecksBuilderExtensions.AddKopiQueue(null!));
    }

    [Theory]
    [InlineData(false, false, 0, null, true)]
    [InlineData(false, false, 1, null, false)]
    [InlineData(false, true, 1, null, true)] // paused: nothing is fetched, so the failure is old
    [InlineData(true, false, 0, null, false)]
    [InlineData(true, true, 0, null, false)]
    [InlineData(false, false, 0, 60, true)]
    [InlineData(false, false, 0, 61, false)]
    [InlineData(false, true, 0, 61, false)]
    public void A_producer_is_unhealthy_when_it_ended_or_its_fetches_fail_or_hang(bool ended, bool paused, int failed, int? fetchingFor, bool healthy)
    {
        ProducerHealth Producer(string queue) => new(queue, Running: 1, MaxWorkers: 2, IsPaused: false, HasEnded: false, FailedFetches: 0, LastError: null, FetchingFor: null);
        var error = new InvalidOperationException("down");
        var tested = Producer("b") with
        {
            HasEnded = ended,
            IsPaused = paused,
            FailedFetches = failed,
            LastError = failed > 0 ? error : null,
            FetchingFor = fetchingFor is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
        };

        var result = KopiQueueProducersHealthCheck.Check(new ClientHealth(ClientState.Working, [Producer("a"), tested], null), HealthStatus.Unhealthy);

        Assert.Equal(healthy ? HealthStatus.Healthy : HealthStatus.Unhealthy, result.Status);
        Assert.Equal(!healthy, result.Description!.Contains("'b'", StringComparison.Ordinal));
        Assert.DoesNotContain("'a'", result.Description, StringComparison.Ordinal);
        Assert.Equal(8, result.Data.Count);
        Assert.Same(!healthy && failed > 0 ? error : null, result.Exception);
    }

    [Theory]
    [InlineData(0, 0, true)]
    [InlineData(500, 60, true)] // a backlog that moves
    [InlineData(1, 61, false)]
    public void The_completer_is_unhealthy_once_an_outcome_has_waited_for_more_than_a_minute(int pending, int oldestSeconds, bool healthy)
    {
        var error = new InvalidOperationException("read-only");
        var completer = new CompleterHealth(pending, TimeSpan.FromSeconds(oldestSeconds), FailedWrites: 7, error);

        var result = KopiQueueCompleterHealthCheck.Check(new ClientHealth(ClientState.Working, [], null, completer), HealthStatus.Unhealthy);

        Assert.Equal(healthy ? HealthStatus.Healthy : HealthStatus.Unhealthy, result.Status);
        Assert.Same(healthy ? null : error, result.Exception);
        Assert.Equal((pending, (double)oldestSeconds, 7), (result.Data["pending"], result.Data["oldestPendingSeconds"], result.Data["failedWrites"]));
    }

    [Fact]
    public void A_client_that_is_not_working_has_no_outcomes_to_store()
    {
        var result = KopiQueueCompleterHealthCheck.Check(new ClientHealth(ClientState.Stopped, [], null), HealthStatus.Unhealthy);

        Assert.Equal(HealthStatus.Healthy, result.Status);
    }

    private static IHost Working(IKopiDriver driver) => Host(kq => kq.UseDriver(_ => driver).AddQueue("jobs", 3)
        .AddWorker(new KopiClientLifecycleTests.NoopWorker())
        .UseArgsSerializer(KopiClientLifecycleTests.Json)
        .Configure(o =>
        {
            o.FetchPollInterval = TimeSpan.FromMilliseconds(20);
            o.FetchCooldown = TimeSpan.Zero;
        }));

    private static IHost Host(Action<KopiQueueBuilder> configure, TimeSpan? timeout = null, Action<IServiceCollection>? services = null)
    {
        var builder = Microsoft.Extensions.Hosting.Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddKopiQueue(configure);
        builder.Services.AddHealthChecks().AddKopiQueue(["ready"], timeout);
        services?.Invoke(builder.Services);
        return builder.Build();
    }

    private static Task<HealthReport> CheckAsync(IHost host) =>
        host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(Ct);

    private static async Task<HealthReport> CheckUntilAsync(IHost host, Func<HealthReport, bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (true)
        {
            var report = await CheckAsync(host);
            if (condition(report))
            {
                return report;
            }

            Assert.True(DateTime.UtcNow < limit, "The health checks did not report what was expected within 10 s.");
            await Task.Delay(10, Ct);
        }
    }
}

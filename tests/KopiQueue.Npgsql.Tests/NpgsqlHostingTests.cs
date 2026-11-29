using KopiQueue.TestInfrastructure.Integration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace KopiQueue.Npgsql.Tests;

/// <summary>The shared hosting suite on PostgreSQL, and <c>UseKeyedNpgsql</c> (plan task 2.8: FR-HST-04).</summary>
public sealed class NpgsqlHostingTests(NpgsqlIntegrationFixture db)
    : HostingTests<NpgsqlIntegrationFixture>(db), IClassFixture<NpgsqlIntegrationFixture>
{
    [Fact]
    public async Task UseKeyedNpgsql_takes_the_data_source_registered_under_its_key()
    {
        await using var schema = await Fixture.CreateSchemaAsync(Ct);
        using var host = Hosted(services => services
            .AddKeyedSingleton("jobs", Fixture.DataSource)
            .AddKopiQueue(kq => kq
                .UseKeyedNpgsql("jobs", new NpgsqlDriverOptions { Schema = schema.Name })
                .AddQueue("hosted", 1)
                .AddWorker<HostedArgs, HostedWorker>()
                .Configure(o => o.FetchPollInterval = TimeSpan.FromMilliseconds(100))));
        await host.StartAsync(Ct);

        var id = (await host.Services.GetRequiredService<IKopiClient>().InsertAsync(new HostedArgs(1), new InsertOptions { Queue = "hosted" }, Ct)).Job.Id;
        await schema.WaitForStateAsync(id, JobState.Completed, Ct);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task The_notifiers_health_reports_the_reconnect_after_the_server_closes_its_connection()
    {
        // Plan task 6.5 (NFR-REL-04a).
        await using var schema = await Fixture.CreateSchemaAsync(Ct);
        using var host = Hosted(services =>
        {
            services.AddKopiQueue(kq => schema.UseIn(kq).AddQueue("hosted", 1).AddWorker<HostedArgs, HostedWorker>());
            services.AddHealthChecks().AddKopiQueue();
        });
        await host.StartAsync(Ct);
        var first = await HealthAsync(host, r => r.Status == HealthStatus.Healthy);
        var before = DateTimeOffset.UtcNow;

        await using (var kill = Fixture.DataSource.CreateCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND query LIKE $1"))
        {
            kill.Parameters.Add(new NpgsqlParameter { Value = $"%LISTEN \"{schema.Name}.%" });
            Assert.Equal(true, await kill.ExecuteScalarAsync(Ct));
        }

        var again = await HealthAsync(host, r => r.Entries["kopiqueue-notifier"] is { Status: HealthStatus.Healthy, Data: var data } && data["reconnects"] is > 0);

        Assert.Equal(0, first.Entries["kopiqueue-notifier"].Data["reconnects"]);
        Assert.InRange((DateTimeOffset)again.Entries["kopiqueue-notifier"].Data["lastReconnectAt"], before, DateTimeOffset.UtcNow);
        await host.StopAsync(Ct);
    }
}

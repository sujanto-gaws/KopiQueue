using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>The error handler on a real database, registered through <c>AddKopiQueue</c> (plan task 6.2: FR-ERR-05).</summary>
public abstract class ErrorHandlerTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_error_handler_from_the_applications_services_cancels_permanent_failures_and_leaves_others_to_retry()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        var seen = new SeenErrors();
        builder.Services.AddSingleton(seen);
        builder.Services.AddKopiQueue(kq => schema.UseIn(kq)
            .AddQueue("failing", 2)
            .AddWorker(new FailingWorker())
            .UseErrorHandler<PermanentFailureHandler>());
        using var host = builder.Build();
        await host.StartAsync(Ct);
        var client = host.Services.GetRequiredService<IKopiClient>();

        var permanent = (await client.InsertAsync(new FailingArgs(Permanent: true), new InsertOptions { Queue = "failing" }, Ct)).Job.Id;
        var transient = (await client.InsertAsync(new FailingArgs(Permanent: false), new InsertOptions { Queue = "failing" }, Ct)).Job.Id;

        var cancelled = await schema.WaitForStateAsync(permanent, JobState.Cancelled, Ct);
        var retrying = await schema.WaitForStateAsync(transient, JobState.Retryable, Ct);
        await host.StopAsync(Ct);

        Assert.NotNull(cancelled.FinalizedAt);
        Assert.Equal((1, "the input is wrong"), (Assert.Single(cancelled.Errors).Attempt, cancelled.Errors[0].Error));
        Assert.Null(retrying.FinalizedAt);
        Assert.Equal("try again later", Assert.Single(retrying.Errors).Error);
        Assert.Equal(
            [(permanent, JobErrorSource.Worker), (transient, JobErrorSource.Worker)],
            seen.Jobs.OrderBy(j => j.Id).ToArray());
    }

    [JobKind("failing")]
    public sealed record FailingArgs(bool Permanent) : IJobArgs;

    private sealed class SeenErrors
    {
        public ConcurrentQueue<(long Id, JobErrorSource Source)> Jobs { get; } = new();
    }

    private sealed class FailingWorker : Worker<FailingArgs>
    {
        public override Task WorkAsync(Job<FailingArgs> job, CancellationToken cancellationToken) =>
            throw (job.Args.Permanent ? new ArgumentException("the input is wrong") : new InvalidOperationException("try again later"));

        public override TimeSpan? NextRetry(Job<FailingArgs> job) => TimeSpan.FromMinutes(10); // retryable, not available at once
    }

    /// <summary>Created from the application's services: it needs <see cref="SeenErrors"/>.</summary>
    private sealed class PermanentFailureHandler(SeenErrors seen) : IJobErrorHandler
    {
        public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
        {
            seen.Jobs.Enqueue((context.Job.Id, context.Source));
            return ValueTask.FromResult(context.Exception is ArgumentException ? new JobErrorResult { Cancel = true } : null);
        }
    }
}

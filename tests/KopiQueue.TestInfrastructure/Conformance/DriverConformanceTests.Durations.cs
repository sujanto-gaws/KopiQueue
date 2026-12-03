using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Conformance;

/// <summary>
/// The longest retention and rescue time a driver states (FR-MNT-03, FR-MNT-04, FR-MNT-05, #204). The client rejects longer
/// ones at startup, so the longest must work in every statement that takes one.
/// </summary>
public abstract partial class DriverConformanceTests<TFixture>
{
    [Fact]
    public async Task Clean_up_and_rescue_work_with_the_longest_duration_the_driver_states()
    {
        var schema = await IsolatedSchemaAsync();
        Assert.SkipUnless(schema.Driver.Capabilities.MaxDuration is not null, "The driver states no limit.");
        var longest = schema.Driver.Capabilities.MaxDuration!.Value;
        var executor = schema.Driver.GetExecutor();
        var finished = await FinalizedAsync(executor, UniqueQueue(), JobState.Completed, TimeSpan.FromDays(400));

        var deleted = await executor.JobDeleteFinalizedAsync(
            new JobDeleteFinalizedParams { CompletedRetention = longest, CancelledRetention = longest, DiscardedRetention = longest, Max = 100 }, Ct);
        var stuck = await executor.JobListStuckAsync(new JobListStuckParams { StuckAfter = longest, Max = 100 }, Ct);
        var queues = await executor.QueueDeleteExpiredAsync(new QueueDeleteExpiredParams { Retention = longest, Max = 100 }, Ct);

        Assert.Empty(deleted);
        Assert.NotNull(await executor.JobGetByIdAsync(finished, Ct));
        Assert.Empty(stuck.Jobs);
        Assert.Empty(queues);
    }
}

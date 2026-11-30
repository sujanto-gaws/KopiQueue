using KopiQueue.Execution;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>Event subscriptions (plan task 6.3: FR-OBS-01).</summary>
public sealed class EventTests
{
    internal static readonly DateTimeOffset Now = new(2026, 11, 29, 12, 0, 0, TimeSpan.Zero);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<string, JobState, JobState, KopiEventKind?> Outcomes => new()
    {
        { "completed", JobState.Completed, JobState.Completed, KopiEventKind.JobCompleted },
        { "failed, to retry", JobState.Retryable, JobState.Retryable, KopiEventKind.JobFailed },
        { "failed, due again soon", JobState.Available, JobState.Available, KopiEventKind.JobFailed },
        { "failed, discarded", JobState.Discarded, JobState.Discarded, KopiEventKind.JobFailed },
        { "failed, cancelled from outside", JobState.Retryable, JobState.Cancelled, KopiEventKind.JobCancelled },
        { "cancelled", JobState.Cancelled, JobState.Cancelled, KopiEventKind.JobCancelled },
        { "snoozed", JobState.Scheduled, JobState.Scheduled, KopiEventKind.JobSnoozed },
        { "snoozed, due again soon", JobState.Available, JobState.Available, KopiEventKind.JobSnoozed },
        { "interrupted", JobState.Available, JobState.Available, null },
        { "interrupted, cancelled from outside", JobState.Available, JobState.Cancelled, KopiEventKind.JobCancelled },
        { "completed, but rescued meanwhile", JobState.Completed, JobState.Retryable, null },
        { "completed, but fetched again meanwhile", JobState.Completed, JobState.Running, null },
    };

    [Theory]
    [MemberData(nameof(Outcomes))]
    public void The_event_follows_the_outcome_and_the_row_as_stored(string outcome, JobState written, JobState stored, KopiEventKind? expected)
    {
        var completion = Completion(outcome, written);

        Assert.Equal(expected, EventHub.EventKindFor(completion, Row(stored)));
    }

    [Fact]
    public async Task A_subscription_gets_the_kinds_it_asked_for_with_the_stored_row_and_timings()
    {
        var hub = new EventHub();
        var time = new FakeTimeProvider(Now);
        using var failures = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.JobFailed] });
        using var all = hub.Subscribe(new KopiSubscriptionOptions { Kinds = Enum.GetValues<KopiEventKind>() });
        var fetched = Row(scheduledAt: Now.AddSeconds(-3), attemptedAt: Now.AddSeconds(-1));
        var handedOver = time.GetTimestamp();
        time.Advance(TimeSpan.FromMilliseconds(40));
        var done = Completion("completed", JobState.Completed, fetched) with { CompletingTimestamp = handedOver };
        var failed = Completion("failed", JobState.Retryable, fetched);

        hub.PublishCompleted([new(done, Row(JobState.Completed)), new(failed, Row(JobState.Retryable))], time);
        hub.Publish(KopiEvent.ForQueue(KopiEventKind.QueuePaused, "email"));

        var first = await all.Reader.ReadAsync(Ct);
        Assert.Equal((KopiEventKind.JobCompleted, "default", JobState.Completed), (first.Kind, first.Queue, first.Job!.State));
        Assert.Equal(
            (TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(4), TimeSpan.FromMilliseconds(40)),
            (first.Statistics!.QueueWaitDuration, first.Statistics.RunDuration, first.Statistics.CompleteDuration));
        Assert.Equal(KopiEventKind.JobFailed, (await all.Reader.ReadAsync(Ct)).Kind);
        var paused = await all.Reader.ReadAsync(Ct);
        Assert.Equal((KopiEventKind.QueuePaused, "email", (JobRow?)null, (JobStatistics?)null), (paused.Kind, paused.Queue, paused.Job, paused.Statistics));
        Assert.Equal(KopiEventKind.JobFailed, (await failures.Reader.ReadAsync(Ct)).Kind);
        Assert.False(failures.Reader.TryRead(out _));
    }

    [Fact]
    public void A_job_fetched_before_it_was_due_waited_no_time_and_a_deleted_job_has_no_event()
    {
        var hub = new EventHub();
        using var all = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.JobCompleted] });
        var early = Row(scheduledAt: Now.AddSeconds(5));

        hub.PublishCompleted([new(Completion("completed", JobState.Completed, early), Row(JobState.Completed)), new(Completion("completed", JobState.Completed), null)], new FakeTimeProvider(Now));

        Assert.True(all.Reader.TryRead(out var e));
        Assert.Equal(TimeSpan.Zero, e.Statistics!.QueueWaitDuration);
        Assert.Equal(TimeSpan.Zero, e.Statistics.CompleteDuration); // no hand-over time recorded
        Assert.False(all.Reader.TryRead(out _));
    }

    [Fact]
    public void A_full_subscription_drops_new_events_and_counts_them_without_holding_up_the_others()
    {
        var hub = new EventHub();
        using var slow = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.QueuePaused], Capacity = 2 });
        using var roomy = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.QueuePaused] });

        for (var i = 0; i < 5; i++)
        {
            hub.Publish(KopiEvent.ForQueue(KopiEventKind.QueuePaused, $"q{i}"));
        }

        Assert.Equal(3, slow.Dropped);
        Assert.Equal(["q0", "q1"], Drain(slow));
        Assert.Equal(0, roomy.Dropped);
        Assert.Equal(5, Drain(roomy).Count);
    }

    [Fact]
    public async Task Disposing_a_subscription_ends_it_and_closing_the_hub_ends_the_rest_and_any_later_one()
    {
        var hub = new EventHub();
        var disposed = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.QueuePaused] });
        using var open = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.QueuePaused] });
        hub.Publish(KopiEvent.ForQueue(KopiEventKind.QueuePaused, "before"));

        disposed.Dispose();
        hub.Publish(KopiEvent.ForQueue(KopiEventKind.QueuePaused, "after"));
        hub.Close();
        using var late = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.QueuePaused] });

        Assert.Equal(["before"], await ReadToEndAsync(disposed)); // what was buffered can still be read
        Assert.Equal(["before", "after"], await ReadToEndAsync(open));
        Assert.Empty(await ReadToEndAsync(late));
        Assert.False(hub.HasSubscribers);
    }

    [Fact]
    public void Subscribing_needs_at_least_one_defined_kind_and_a_capacity_in_range()
    {
        var hub = new EventHub();

        Assert.Throws<ArgumentException>(() => hub.Subscribe(new KopiSubscriptionOptions()));
        Assert.Throws<ArgumentOutOfRangeException>(() => hub.Subscribe(new KopiSubscriptionOptions { Kinds = [(KopiEventKind)99] }));
        Assert.Throws<ArgumentOutOfRangeException>(() => hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.JobFailed], Capacity = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.JobFailed], Capacity = KopiSubscriptionOptions.MaxCapacity + 1 }));
        using var twice = hub.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.JobFailed, KopiEventKind.JobFailed] });
        Assert.Equal([KopiEventKind.JobFailed], twice.Kinds);
    }

    [Fact]
    public void The_client_subscribes_through_its_hub()
    {
        var client = new KopiClient(new KopiClientTests.RecordingDriver());

        using var subscription = client.Subscribe(KopiEventKind.JobCompleted, KopiEventKind.QueueResumed);

        Assert.Equal([KopiEventKind.JobCompleted, KopiEventKind.QueueResumed], subscription.Kinds);
        Assert.True(client.Events.HasSubscribers);
        Assert.Throws<ArgumentException>(() => client.Subscribe());
    }

    internal static JobRow Row(JobState state = JobState.Running, DateTimeOffset? scheduledAt = null, DateTimeOffset? attemptedAt = null) => new()
    {
        Id = 7, Kind = "ping", Queue = "default", State = state, Priority = 1, ArgsJson = "{}", MetadataJson = "{}",
        Tags = [], Attempt = 1, MaxAttempts = 25, CreatedAt = Now, ScheduledAt = scheduledAt ?? Now, AttemptedAt = attemptedAt ?? Now,
        AttemptedBy = ["c"],
    };

    /// <summary>A completion as the executor makes it for <paramref name="outcome"/> (design §5.2).</summary>
    internal static JobCompletion Completion(string outcome, JobState state, JobRow? job = null)
    {
        job ??= Row();
        var error = new AttemptError { At = Now, Attempt = 1, Error = "boom" };
        var run = TimeSpan.FromSeconds(4);
        return outcome switch
        {
            _ when outcome.StartsWith("completed", StringComparison.Ordinal) => new JobCompletion(job, state, Now, null, null, run),
            _ when outcome.StartsWith("failed", StringComparison.Ordinal) => new JobCompletion(job, state, null, Now, error, run),
            "cancelled" => new JobCompletion(job, state, Now, null, error, run),
            _ when outcome.StartsWith("snoozed", StringComparison.Ordinal) => new JobCompletion(job, state, null, Now, null, run, 0, """{"snoozes":1}"""),
            _ => new JobCompletion(job, state, null, Now, null, run, 0), // interrupted
        };
    }

    private static List<string> Drain(KopiEventSubscription subscription)
    {
        var queues = new List<string>();
        while (subscription.Reader.TryRead(out var e))
        {
            queues.Add(e.Queue);
        }

        return queues;
    }

    private static async Task<List<string>> ReadToEndAsync(KopiEventSubscription subscription)
    {
        var queues = new List<string>();
        await foreach (var e in subscription.Reader.ReadAllAsync(Ct).WithCancellation(Ct))
        {
            queues.Add(e.Queue);
        }

        return queues;
    }
}

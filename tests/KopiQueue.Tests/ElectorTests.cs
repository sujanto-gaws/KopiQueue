using System.Collections.Concurrent;
using System.Data.Common;
using System.Threading.Channels;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>
/// The elector's lease rules against an in-memory lease (plan task 3.1: FR-MNT-01; design §5.5): winning, renewing,
/// stepping down before the lease can pass to another client, and resigning.
/// </summary>
/// <remarks>
/// Time is a <see cref="FakeTimeProvider"/> shared with the fake lease, with no jitter: ElectInterval 5 s, LeaderTtl 15 s,
/// so a leader that cannot renew steps down 10 s after its last renewal. The loop runs on its own thread, so tests advance
/// the clock in small steps until the expected state appears, with a real-time limit.
/// </remarks>
public sealed class ElectorTests
{
    private static readonly TimeSpan Step = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(15);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Wins_a_free_lease_at_once_and_reports_it_once()
    {
        var (lease, time) = Lease();
        var reports = new ConcurrentQueue<bool>();
        await using var elector = Elector(lease, time, reports);

        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        await Settle(time, Interval * 3);

        Assert.Equal("me", lease.Holder);
        Assert.Equal([true], reports);
    }

    [Fact]
    public async Task Waits_for_another_clients_lease_to_expire_before_winning()
    {
        var (lease, time) = Lease();
        lease.Hold("other", Ttl);
        await using var elector = Elector(lease, time);

        await elector.StartAsync(Ct);
        var waited = await AdvanceUntil(time, () => elector.IsLeader);

        // The other lease ran out at 15 s; the next attempt, every 5 s, wins it.
        Assert.InRange(waited, Ttl, Ttl + Interval + Step);
        Assert.Equal("me", lease.Holder);
    }

    [Fact]
    public async Task Renews_its_lease_every_interval_and_keeps_it()
    {
        var (lease, time) = Lease();
        await using var elector = Elector(lease, time);

        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        await Settle(time, (Interval * 4) + Step);

        Assert.InRange(lease.Renewals, 4, 5);
        Assert.True(lease.ExpiresAt > time.GetUtcNow() + Ttl - Interval - Step, "The lease is kept a full TTL ahead.");
        Assert.True(elector.IsLeader);
    }

    [Fact]
    public async Task Steps_down_at_once_when_another_client_holds_the_lease()
    {
        var (lease, time) = Lease();
        var reports = new ConcurrentQueue<bool>();
        await using var elector = Elector(lease, time, reports);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);

        lease.Hold("other", Ttl);
        var noticed = await AdvanceUntil(time, () => !elector.IsLeader);

        Assert.InRange(noticed, TimeSpan.Zero, Interval + Step);
        Assert.Equal([true, false], reports);
    }

    [Fact]
    public async Task Steps_down_before_its_lease_expires_when_renewals_fail()
    {
        var (lease, time) = Lease();
        var reports = new ConcurrentQueue<(bool Leader, DateTimeOffset At)>();
        await using var elector = new Elector(
            lease, Options(), onLeadershipChanged: (leader, _) => Report(reports, (leader, time.GetUtcNow())), timeProvider: time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        var lastRenewal = time.GetUtcNow();

        lease.DatabaseDown = true;
        await AdvanceUntil(time, () => !elector.IsLeader);

        // Stepped down at TTL − TTL/3 after the last renewal: 5 s before the lease could pass to another client.
        var steppedDown = reports.Last();
        Assert.False(steppedDown.Leader);
        Assert.InRange(steppedDown.At - lastRenewal, (Ttl * 2 / 3) - Step, (Ttl * 2 / 3) + Step);
        Assert.True(steppedDown.At < lease.ExpiresAt, "Maintenance stopped while the lease was still this client's.");
    }

    [Fact]
    public async Task Steps_down_in_time_when_a_renewal_hangs()
    {
        var (lease, time) = Lease();
        await using var elector = Elector(lease, time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        var lastRenewal = time.GetUtcNow();

        lease.RenewalsHang = true;
        var held = await AdvanceUntil(time, () => !elector.IsLeader);

        Assert.InRange(held, (Ttl * 2 / 3) - Step, (Ttl * 2 / 3) + Step);
        Assert.True(lastRenewal + held < lease.ExpiresAt);
    }

    /// <summary>
    /// A renewal that honours its cancellation late, or never. Npgsql, for one, waits up to its CancellationTimeout (2 s by
    /// default) for the server to confirm a cancellation, and a server that died mid-statement never does. Waiting for it
    /// would keep a leader leading past its step-down time, into the safety margin and beyond.
    /// </summary>
    [Theory]
    [InlineData(3)]
    [InlineData(-1)]
    public async Task Steps_down_in_time_when_a_hung_renewal_ignores_its_cancellation(int seconds)
    {
        var (lease, time) = Lease();
        var reports = new ConcurrentQueue<(bool Leader, DateTimeOffset At)>();
        await using var elector = new Elector(
            lease, Options(), onLeadershipChanged: (leader, _) => Report(reports, (leader, time.GetUtcNow())), timeProvider: time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        var lastRenewal = time.GetUtcNow();

        lease.CancellationIgnoredFor = seconds < 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(seconds);
        lease.RenewalsHang = true;
        var held = await AdvanceUntil(time, () => !elector.IsLeader);

        Assert.InRange(held, (Ttl * 2 / 3) - Step, (Ttl * 2 / 3) + Step);
        Assert.True(reports.Last() is { Leader: false } down && down.At < lease.ExpiresAt, "Maintenance stopped after the lease could pass on.");

        // The renewal it gave up on ends later, and changes nothing: the client follows, and wins again once renewals work.
        lease.RenewalsHang = false;
        lease.ReleaseIgnoredCancellations();
        await AdvanceUntil(time, () => elector.IsLeader);
        Assert.Equal(2, reports.Count(r => r.Leader));
    }

    [Fact]
    public async Task Does_not_lead_on_an_election_that_answered_after_its_lease_was_over()
    {
        var (lease, time) = Lease();
        var reports = new ConcurrentQueue<bool>();
        await using var elector = Elector(lease, time, reports);
        var answered = new TaskCompletionSource();
        lease.BeforeElecting = async () =>
        {
            // The first election answers 12 s late: past TTL − TTL/3 (10 s), so the lease it won is no longer safe to use.
            lease.BeforeElecting = null;
            await Task.Delay(TimeSpan.FromSeconds(12), time);
            answered.SetResult();
        };
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => answered.Task.IsCompleted);
        await Settle(time, TimeSpan.FromMilliseconds(500));

        Assert.Empty(reports);

        // Its next try wins, and it leads then.
        await AdvanceUntil(time, () => elector.IsLeader);
        Assert.Equal([true], reports);
    }

    [Fact]
    public async Task Wins_again_after_stepping_down_once_the_database_is_back()
    {
        var (lease, time) = Lease();
        var reports = new ConcurrentQueue<bool>();
        await using var elector = Elector(lease, time, reports);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        lease.DatabaseDown = true;
        await AdvanceUntil(time, () => !elector.IsLeader);

        lease.DatabaseDown = false;
        await AdvanceUntil(time, () => elector.IsLeader);

        Assert.Equal([true, false, true], reports);
    }

    [Fact]
    public async Task Stopping_a_leader_steps_down_and_then_resigns()
    {
        var (lease, time) = Lease();
        var events = new ConcurrentQueue<string>();
        lease.OnResign = () => events.Enqueue("resigned");
        await using var elector = new Elector(
            lease, Options(), onLeadershipChanged: (leader, _) => Report(events, leader ? "elected" : "stepped down"), timeProvider: time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);

        await elector.StopAsync(Ct);

        Assert.Equal(["elected", "stepped down", "resigned"], events);
        Assert.Null(lease.Holder);
        Assert.False(elector.IsLeader);
    }

    [Fact]
    public async Task Stopping_during_a_renewal_whose_cancellation_fails_as_a_provider_error_still_resigns()
    {
        // SqlClient can report a command cancelled by the stop as a SqlException, not an OperationCanceledException.
        var (lease, time) = Lease();
        await using var elector = Elector(lease, time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        (lease.RenewalsHang, lease.CancelsAsProviderErrors) = (true, true);
        var renewals = lease.Renewals;
        await Settle(time, Interval + Step); // the next renewal is now in flight

        await elector.StopAsync(Ct).WaitAsync(TimeSpan.FromSeconds(10), Ct);

        Assert.Equal(renewals, lease.Renewals); // the hanging renewal never finished
        Assert.Null(lease.Holder);
        Assert.False(elector.IsLeader);
    }

    [Fact]
    public async Task Stopping_a_follower_resigns_nothing()
    {
        var (lease, time) = Lease();
        lease.Hold("other", Ttl);
        await using var elector = Elector(lease, time);
        await elector.StartAsync(Ct);
        await Settle(time, Interval);

        await elector.StopAsync(Ct);

        Assert.Equal(0, lease.Resignations);
        Assert.Equal("other", lease.Holder);
    }

    [Fact]
    public async Task Disposing_without_stopping_leaves_the_lease_to_expire()
    {
        var (lease, time) = Lease();
        var elector = Elector(lease, time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);

        await elector.DisposeAsync();

        Assert.Equal(0, lease.Resignations);
        Assert.Equal("me", lease.Holder);
    }

    [Fact]
    public async Task A_resignation_announced_by_another_client_wakes_a_follower_at_once()
    {
        var (lease, time) = Lease();
        lease.Hold("other", TimeSpan.FromHours(1));
        var connection = new FakeConnection();
        await using var notifier = new Notifier(new FakeListener(connection), timeProvider: time);
        await notifier.StartAndResyncAsync(Ct);
        await using var elector = new Elector(lease, Options(), notifier, timeProvider: time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => lease.Attempts == 1);

        // The clock must not move while the notification is on its way, or the next interval could come first. Subscribers
        // are called in order, and the elector subscribed first: it has been woken once this one hears.
        var heard = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscription = notifier.Subscribe(NotificationTopic.Leadership, _ => heard.TrySetResult(), onResync: () => { });
        lease.Release();
        connection.Send(NotificationTopic.Leadership, """{"leader_id" : "other", "action" : "resigned"}""");
        await heard.Task.WaitAsync(TimeSpan.FromSeconds(20), Ct);
        var waited = await AdvanceUntil(time, () => elector.IsLeader);

        Assert.True(waited < Interval, $"Won {waited} after the resignation, not at the next interval.");
    }

    /// <summary>This renewal has the longest timer, so it sets the limit on the lease. Fake timers accept any time, so these are real.</summary>
    [Fact]
    public async Task A_leader_woken_while_it_was_being_elected_renews_at_once_with_the_longest_lease()
    {
        var lease = new FakeLease(TimeProvider.System);
        var connection = new FakeConnection();
        await using var notifier = new Notifier(new FakeListener(connection));
        await notifier.StartAndResyncAsync(Ct);
        lease.BeforeElecting = async () =>
        {
            // Subscribers are called in order, and the elector subscribed first: it has been woken once this one hears.
            var heard = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var subscription = notifier.Subscribe(NotificationTopic.Leadership, _ => heard.TrySetResult(), onResync: () => { });
            connection.Send(NotificationTopic.Leadership, """{"leader_id" : "other", "action" : "resigned"}""");
            await heard.Task.WaitAsync(TimeSpan.FromSeconds(20), Ct);
        };
        await using var elector = new Elector(
            lease,
            new ElectorOptions { ClientId = "me", ElectInterval = KopiClient.MaxElectInterval, LeaderTtl = KopiClient.MaxLeaderTtl },
            notifier);

        await elector.StartAsync(Ct);
        var limit = DateTime.UtcNow.AddSeconds(20);
        while (lease.Renewals == 0 && DateTime.UtcNow < limit)
        {
            await Task.Delay(10, Ct);
        }

        await elector.StopAsync(Ct); // throws if the election loop ended with an error
        Assert.Equal((1, 1, 1), (lease.Attempts, lease.Renewals, lease.Resignations));
    }

    [Fact]
    public async Task Its_own_resignation_and_unknown_messages_do_not_wake_a_follower()
    {
        var (lease, time) = Lease();
        lease.Hold("other", TimeSpan.FromHours(1));
        var connection = new FakeConnection();
        await using var notifier = new Notifier(new FakeListener(connection), timeProvider: time);
        await notifier.StartAndResyncAsync(Ct);
        await using var elector = new Elector(lease, Options(), notifier, timeProvider: time);
        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => lease.Attempts == 1);

        connection.Send(NotificationTopic.Leadership, """{"leader_id" : "me", "action" : "resigned"}""");
        connection.Send(NotificationTopic.Leadership, """{"leader_id" : "other", "action" : "elected"}""");
        connection.Send(NotificationTopic.Leadership, "not json");
        await Settle(time, Interval - Step - Step);

        Assert.Equal(1, lease.Attempts);
    }

    [Fact]
    public async Task A_failing_callback_does_not_stop_it_leading()
    {
        var (lease, time) = Lease();
        await using var elector = new Elector(
            lease, Options(), onLeadershipChanged: (_, _) => throw new InvalidOperationException("boom"), timeProvider: time);

        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => elector.IsLeader);
        await Settle(time, Interval * 2);

        Assert.True(elector.IsLeader);
        Assert.True(lease.Renewals >= 1);
    }

    [Fact]
    public async Task Maintenance_runs_only_while_leading_and_stops_before_the_lease_can_pass_on()
    {
        var (lease, time) = Lease();
        var service = new MaintenanceHostTests.FakeService(time, "cleaner");
        await using var maintenance = new MaintenanceHost([service], new MaintenanceHostOptions { Jitter = 0 }, time);
        await using var elector = new Elector(lease, Options(), onLeadershipChanged: maintenance.OnLeadershipChangedAsync, timeProvider: time);

        await elector.StartAsync(Ct);
        await AdvanceUntil(time, () => service.Batches >= 1);
        Assert.True(maintenance.IsRunning);

        lease.DatabaseDown = true;
        await AdvanceUntil(time, () => !elector.IsLeader);

        Assert.False(maintenance.IsRunning);
        Assert.True(time.GetUtcNow() < lease.ExpiresAt, "Maintenance stopped while no other client could lead.");
        var batches = service.Batches;
        await Settle(time, Interval * 2);
        Assert.Equal(batches, service.Batches);
    }

    [Fact]
    public void A_lease_shorter_than_two_intervals_is_refused()
    {
        var (lease, time) = Lease();

        Assert.Throws<ArgumentOutOfRangeException>(() => new Elector(
            lease, new ElectorOptions { ClientId = "me", ElectInterval = Interval, LeaderTtl = Interval * 1.5 }, timeProvider: time));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(60 * 24)]
    public async Task Steps_down_in_time_when_the_clock_moved_back_and_renewals_fail(int hours)
    {
        var clock = new MovableClock();
        var lease = new FakeLease(clock);
        await using var elector = Elector(lease, clock);
        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => elector.IsLeader);

        clock.Back = TimeSpan.FromHours(hours);
        lease.DatabaseDown = true;
        var held = await AdvanceUntil(clock, () => !elector.IsLeader);

        Assert.InRange(held, (Ttl * 2 / 3) - Step, (Ttl * 2 / 3) + Step);
    }

    /// <summary>The time left by the clock is then too long for a timer (#202).</summary>
    [Fact]
    public async Task Keeps_renewing_when_the_clock_moves_back_further_than_a_timer_can_wait()
    {
        var clock = new MovableClock();
        var (lease, log, reports) = (new FakeLease(clock), new TestLog(), new ConcurrentQueue<bool>());
        await using var elector = Logged(lease, clock, log, reports);
        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => elector.IsLeader);

        clock.Back = TimeSpan.FromDays(60);
        await AdvanceUntil(clock, () => lease.Renewals >= 3);

        Assert.Equal([true], reports);
        Assert.Equal((0, 0), (log.Count(2304), log.Count(2307)));
    }

    [Fact]
    public async Task Steps_down_at_its_next_renewal_when_the_clock_moves_forward_past_its_lease()
    {
        var clock = new MovableClock();
        var (lease, reports) = (new FakeLease(clock), new ConcurrentQueue<bool>());
        await using var elector = Elector(lease, clock, reports);
        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => elector.IsLeader);

        clock.Back = -TimeSpan.FromHours(1);
        var held = await AdvanceUntil(clock, () => reports.Contains(false));

        Assert.InRange(held, TimeSpan.Zero, Interval + Step);
    }

    [Fact]
    public async Task A_follower_logs_an_unexpected_error_and_tries_again_within_a_minute()
    {
        var clock = new MovableClock { FailingTimers = [1] }; // its first wait
        var (lease, log) = (new FakeLease(clock), new TestLog());
        lease.Hold("other", TimeSpan.FromDays(1));
        await using var elector = new Elector(
            lease,
            new ElectorOptions { ClientId = "me", ElectInterval = TimeSpan.FromHours(1), LeaderTtl = TimeSpan.FromHours(3), Jitter = 0 },
            timeProvider: clock,
            logger: log.For<Elector>());

        await elector.StartAsync(Ct);
        await Until(() => clock.Timers == 2); // the wait before it tries again
        clock.Advance(TimeSpan.FromSeconds(59));
        await Task.Delay(50, Ct);
        var early = lease.Attempts;
        clock.Advance(TimeSpan.FromSeconds(1));
        await Until(() => lease.Attempts == 2);

        Assert.Equal(1, early);
        var error = Assert.Single(log.Events, e => e.Id == 2307);
        Assert.Equal("The timer could not be started.", error.Error?.Message);
    }

    [Fact]
    public async Task A_leader_keeps_leading_after_an_unexpected_error()
    {
        var clock = new MovableClock { FailingTimers = [1] }; // its first wait
        var (lease, log, reports) = (new FakeLease(clock), new TestLog(), new ConcurrentQueue<bool>());
        await using var elector = Logged(lease, clock, log, reports);

        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => lease.Renewals == 2);

        Assert.True(elector.IsLeader);
        Assert.Equal([true], reports);
        Assert.Equal(1, log.Count(2307));
    }

    [Fact]
    public async Task A_renewal_timer_that_cannot_be_started_counts_as_a_failed_renewal()
    {
        var clock = new MovableClock { FailingTimers = [2] }; // its first wait, and then the first renewal
        var (lease, log, reports) = (new FakeLease(clock), new TestLog(), new ConcurrentQueue<bool>());
        await using var elector = Logged(lease, clock, log, reports);

        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => lease.Renewals == 1 || reports.Contains(false));

        Assert.Equal([true], reports.Take(1));
        Assert.Equal((1, 0), (log.Count(2304), log.Count(2307)));
    }

    /// <summary>In real time: no timer of the client's clock can be started, so it waits on the system's.</summary>
    [Fact]
    public async Task A_leader_that_keeps_failing_steps_down_in_time_and_does_not_retry_in_a_tight_loop()
    {
        var clock = new FailingClock { TimersFail = true };
        var (lease, log, reports) = (new FakeLease(TimeProvider.System), new TestLog(), new ConcurrentQueue<(bool Leader, DateTimeOffset At)>());
        await using var elector = new Elector(
            lease,
            new ElectorOptions { ClientId = "me", ElectInterval = TimeSpan.FromSeconds(1), LeaderTtl = TimeSpan.FromSeconds(12), Jitter = 0 }, // it steps down after 8 s
            onLeadershipChanged: (leader, _) => Report(reports, (leader, DateTimeOffset.UtcNow)),
            timeProvider: clock,
            logger: log.For<Elector>());

        await elector.StartAsync(Ct);
        await Until(() => reports.Count >= 2);
        var changes = reports.ToArray();

        Assert.Equal([true, false], changes.Take(2).Select(c => c.Leader));
        Assert.True(changes[1].At < changes[0].At + TimeSpan.FromSeconds(12), "It stepped down before its lease expired.");
        Assert.InRange(log.Count(2307), 1, 20);
        Assert.Equal(0, lease.Renewals);
    }

    [Fact]
    public async Task A_leader_whose_clock_cannot_be_read_tries_again_after_a_second_and_can_still_resign()
    {
        var clock = new FailingClock();
        var (lease, log, reports) = (new FakeLease(TimeProvider.System), new TestLog(), new ConcurrentQueue<bool>());
        var elector = new Elector(
            lease,
            new ElectorOptions { ClientId = "me", ElectInterval = TimeSpan.FromMinutes(10), LeaderTtl = TimeSpan.FromHours(1), Jitter = 0 },
            onLeadershipChanged: (leader, _) =>
            {
                clock.ReadsFail = true;
                return Report(reports, leader);
            },
            timeProvider: clock,
            logger: log.For<Elector>());

        await elector.StartAsync(Ct);
        await Until(() => log.Count(2307) >= 2);
        await elector.StopAsync(Ct);

        // The time between them, because a slow computer can only make it longer.
        var errors = log.Events.Where(e => e.Id == 2307).ToList();
        Assert.True(TimeProvider.System.GetElapsedTime(errors[0].At, errors[1].At) > TimeSpan.FromMilliseconds(900));
        Assert.Equal([true, false], reports);
        Assert.Null(lease.Holder);
    }

    /// <summary>The usual wait after the error would end at 10 s, when the lease expires.</summary>
    [Fact]
    public async Task After_an_unexpected_error_a_leader_does_not_wait_past_its_step_down_time()
    {
        var clock = new MovableClock { FailingTimers = [3] }; // after its first wait and renewal: its second wait
        var (lease, log, reports) = (new FakeLease(clock), new TestLog(), new ConcurrentQueue<bool>());
        await using var elector = new Elector(
            lease,
            new ElectorOptions { ClientId = "me", ElectInterval = Interval, LeaderTtl = Interval * 2, Jitter = 0 },
            onLeadershipChanged: (leader, _) => Report(reports, leader),
            timeProvider: clock,
            logger: log.For<Elector>());
        await elector.StartAsync(Ct);
        await Until(() => clock.Timers == 1);

        lease.DatabaseDown = true;
        var held = await AdvanceUntil(clock, () => reports.Contains(false));

        Assert.Equal(1, log.Count(2307));
        Assert.InRange(held, (Interval * 4 / 3) - Step, (Interval * 4 / 3) + (3 * Step));
    }

    /// <summary>The loop survives its errors unless they can't even be logged.</summary>
    [Fact]
    public async Task Stopping_a_leader_whose_loop_ended_still_steps_down_and_resigns_and_then_throws_its_error()
    {
        var clock = new MovableClock { FailingTimers = [1] };
        var (lease, log, reports) = (new FakeLease(clock), new TestLog { FailsOn = [2307] }, new ConcurrentQueue<bool>());
        var elector = Logged(lease, clock, log, reports);
        await elector.StartAsync(Ct);
        await Until(() => log.Count(2307) == 1); // not only the failed timer: a stop before the error is caught ends the loop normally

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => elector.StopAsync(Ct));

        Assert.Equal("The log is full.", error.Message);
        Assert.Equal([true, false], reports);
        Assert.Null(lease.Holder);
        Assert.False(elector.IsLeader);
    }

    [Fact]
    public async Task A_failing_log_does_not_keep_maintenance_from_starting_or_stopping()
    {
        var clock = new MovableClock();
        var (lease, reports) = (new FakeLease(clock), new ConcurrentQueue<bool>());
        await using var elector = Logged(lease, clock, new TestLog { FailsOn = [2300, 2301] }, reports);

        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => elector.IsLeader && !reports.IsEmpty);
        lease.DatabaseDown = true;
        await AdvanceUntil(clock, () => !elector.IsLeader);

        Assert.Equal([true, false], reports);
    }

    [Fact]
    public async Task A_leader_steps_down_once_when_its_callback_fails_and_that_cannot_be_logged()
    {
        var clock = new MovableClock();
        var (lease, log, calls) = (new FakeLease(clock), new TestLog { FailsOn = [2306] }, 0);
        await using var elector = new Elector(
            lease,
            Options(),
            onLeadershipChanged: (_, _) =>
            {
                Interlocked.Increment(ref calls);
                throw new InvalidOperationException("The callback failed.");
            },
            timeProvider: clock,
            logger: log.For<Elector>());

        await elector.StartAsync(Ct);
        await AdvanceUntil(clock, () => elector.IsLeader && Volatile.Read(ref calls) == 1);
        lease.DatabaseDown = true;
        await AdvanceUntil(clock, () => !elector.IsLeader);

        Assert.Equal(2, calls);
        Assert.Equal((2, 0), (log.Count(2306), log.Count(2307)));
    }

    private static Elector Logged(FakeLease lease, TimeProvider time, TestLog log, ConcurrentQueue<bool> reports) =>
        new(lease, Options(), onLeadershipChanged: (leader, _) => Report(reports, leader), timeProvider: time, logger: log.For<Elector>());

    /// <summary>Waits in real time, without advancing the fake clock, until <paramref name="condition"/> holds.</summary>
    private static async Task Until(Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(20);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 20 s.");
            await Task.Delay(5, Ct);
        }
    }

    private static (FakeLease Lease, FakeTimeProvider Time) Lease()
    {
        var time = new FakeTimeProvider();
        return (new FakeLease(time), time);
    }

    private static ElectorOptions Options() => new() { ClientId = "me", ElectInterval = Interval, LeaderTtl = Ttl, Jitter = 0 };

    private static Elector Elector(FakeLease lease, FakeTimeProvider time, ConcurrentQueue<bool>? reports = null) =>
        new(lease, Options(), onLeadershipChanged: reports is null ? null : (leader, _) => Report(reports, leader), timeProvider: time);

    private static Task Report<T>(ConcurrentQueue<T> reports, T value)
    {
        reports.Enqueue(value);
        return Task.CompletedTask;
    }

    /// <summary>Advances fake time in steps until <paramref name="condition"/> holds, and returns how much passed.</summary>
    private static async Task<TimeSpan> AdvanceUntil(FakeTimeProvider time, Func<bool> condition)
    {
        var start = time.GetUtcNow();
        var limit = DateTime.UtcNow.AddSeconds(20);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, $"The condition was not met within 20 s; fake time advanced {time.GetUtcNow() - start}.");

            // Let the loop reach its next timer before moving the clock, so a step is never skipped over.
            await Task.Delay(5, Ct);
            if (!condition())
            {
                // The loop can run inside Advance, which never returns if the loop never waits. The test must fail then, not hang.
                await Task.Run(() => time.Advance(Step), Ct).WaitAsync(TimeSpan.FromSeconds(20), Ct);
            }
        }

        return time.GetUtcNow() - start;
    }

    /// <summary>Advances fake time by <paramref name="duration"/> in steps, letting the loop run in between.</summary>
    private static async Task Settle(FakeTimeProvider time, TimeSpan duration)
    {
        for (var passed = TimeSpan.Zero; passed < duration; passed += Step)
        {
            await Task.Delay(5, Ct);
            time.Advance(Step);
        }

        await Task.Delay(20, Ct);
    }

    /// <summary>One lease, on the fake clock, with the driver contract's rules (<see cref="IKopiExecutor.LeaderAttemptElectAsync"/>).</summary>
    private sealed class FakeLease(TimeProvider time) : IKopiDriver, IKopiExecutor
    {
        private readonly Lock _lock = new();
        private int _attempts;
        private int _renewals;
        private int _resignations;

        public string? Holder { get; private set; }

        public DateTimeOffset ExpiresAt { get; private set; }

        public int Attempts => Volatile.Read(ref _attempts);

        public int Renewals => Volatile.Read(ref _renewals);

        public int Resignations => Volatile.Read(ref _resignations);

        /// <summary>Every election and renewal fails, as when the database is unreachable.</summary>
        public volatile bool DatabaseDown;

        public volatile bool RenewalsHang;

        /// <summary>A hanging renewal that is cancelled fails with a provider error, as SqlClient's can, not a cancellation.</summary>
        public volatile bool CancelsAsProviderErrors;

        /// <summary>How long a cancelled renewal goes on before it ends, on the fake clock; infinite: until <see cref="ReleaseIgnoredCancellations"/>.</summary>
        public TimeSpan CancellationIgnoredFor { get; set; }

        private readonly TaskCompletionSource _ignoredCancellations = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void ReleaseIgnoredCancellations() => _ignoredCancellations.TrySetResult();

        public Action? OnResign { get; set; }

        public Func<Task>? BeforeElecting { get; set; }

        public DriverCapabilities Capabilities { get; } = new() { ListenNotify = true, BulkCopy = false };

        public void Hold(string holder, TimeSpan ttl)
        {
            lock (_lock)
            {
                (Holder, ExpiresAt) = (holder, time.GetUtcNow() + ttl);
            }
        }

        public void Release()
        {
            lock (_lock)
            {
                Holder = null;
            }
        }

        public async Task<bool> LeaderAttemptElectAsync(LeaderElectParams parameters, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _attempts);
            if (BeforeElecting is { } before)
            {
                await before();
            }

            if (DatabaseDown)
            {
                throw new DbExceptionStub("The database is unreachable.");
            }

            lock (_lock)
            {
                var now = time.GetUtcNow();
                if (Holder is null || ExpiresAt < now || Holder == parameters.LeaderId)
                {
                    (Holder, ExpiresAt) = (parameters.LeaderId, now + parameters.Ttl);
                    return true;
                }

                return false;
            }
        }

        public async Task<bool> LeaderAttemptReelectAsync(LeaderElectParams parameters, CancellationToken cancellationToken)
        {
            if (RenewalsHang)
            {
                try
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }
                catch (OperationCanceledException) when (CancelsAsProviderErrors)
                {
                    throw new DbExceptionStub("A severe error occurred on the current command.");
                }
                catch (OperationCanceledException) when (CancellationIgnoredFor != TimeSpan.Zero)
                {
                    try
                    {
                        await _ignoredCancellations.Task.WaitAsync(CancellationIgnoredFor, time, CancellationToken.None);
                    }
                    catch (TimeoutException)
                    {
                    }

                    throw;
                }
            }

            if (DatabaseDown)
            {
                throw new DbExceptionStub("The database is unreachable.");
            }

            Interlocked.Increment(ref _renewals);
            lock (_lock)
            {
                if (Holder != parameters.LeaderId)
                {
                    return false;
                }

                ExpiresAt = time.GetUtcNow() + parameters.Ttl;
                return true;
            }
        }

        public Task<bool> LeaderResignAsync(string leaderId, CancellationToken cancellationToken)
        {
            lock (_lock)
            {
                if (Holder != leaderId)
                {
                    return Task.FromResult(false);
                }

                Holder = null;
            }

            Interlocked.Increment(ref _resignations);
            OnResign?.Invoke();
            return Task.FromResult(true);
        }

        public IKopiExecutor GetExecutor() => this;

        public IKopiExecutor GetExecutor(DbTransaction transaction) => throw new NotSupportedException();

        public KopiQueue.Migrations.KopiMigrator CreateMigrator(Microsoft.Extensions.Logging.ILoggerFactory? loggerFactory = null) =>
            throw new NotSupportedException();

        public IKopiListener? CreateListener() => null;

        public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<QueueRow>> QueueCreateOrSetUpdatedAtManyAsync(IReadOnlyList<string> names, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<QueueRow>>([]);

        public Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken) => Task.FromResult<QueueRow?>(null);

        public Task<IReadOnlyList<QueueRow>> QueueListAsync(QueueListQuery query, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<QueueRow>>([]);

        public Task<bool> QueuePauseAsync(string name, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<bool> QueueResumeAsync(string name, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<QueueRow?> QueueUpdateAsync(QueueUpdateParams parameters, CancellationToken cancellationToken) => Task.FromResult<QueueRow?>(null);

        public Task<IReadOnlyList<string>> QueueDeleteExpiredAsync(QueueDeleteExpiredParams parameters, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public Task<IReadOnlyList<JobScheduleResult>> JobScheduleAsync(JobScheduleParams parameters, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<JobScheduleResult>>([]);

        public Task<JobListStuckResult> JobListStuckAsync(JobListStuckParams parameters, CancellationToken cancellationToken) =>
            Task.FromResult(new JobListStuckResult(DateTimeOffset.UtcNow, []));

        public Task<IReadOnlyList<JobRow>> JobRescueManyAsync(IReadOnlyList<JobRescueParams> jobs, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<JobRow>>([]);

        public Task<IReadOnlyList<long>> JobDeleteFinalizedAsync(JobDeleteFinalizedParams parameters, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<long>>([]);

        public Task<IReadOnlyList<JobRow>> JobListAsync(JobListQuery query, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobDeleteResult?> JobDeleteAsync(long id, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyQuery query, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobStartAsync(JobStartParams parameters, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobRetryAsync(long id, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobCancelAsync(long id, CancellationToken cancellationToken) =>
            Task.FromResult<JobRow?>(null);

        public Task<IReadOnlyList<long>> JobListCancelAttemptedAsync(IReadOnlyList<long> ids, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<long>>([]);

        public Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }

    private sealed class DbExceptionStub(string message) : DbException(message);

    private sealed class FakeListener(FakeConnection connection) : IKopiListener
    {
        private int _connects;

        public async Task<IKopiListenerConnection> ConnectAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _connects) > 1)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            return connection;
        }
    }

    private sealed class FakeConnection : IKopiListenerConnection
    {
        private readonly Channel<KopiNotification> _items = Channel.CreateUnbounded<KopiNotification>();

        public void Send(NotificationTopic topic, string payload) => _items.Writer.TryWrite(new KopiNotification(topic, payload));

        public async Task<KopiNotification> WaitForNotificationAsync(CancellationToken cancellationToken) =>
            await _items.Reader.ReadAsync(cancellationToken);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

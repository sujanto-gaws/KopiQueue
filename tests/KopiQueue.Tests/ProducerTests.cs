using System.Collections.Concurrent;
using System.Data.Common;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>
/// The producer's fetch loop against an in-memory queue (plan task 2.3: design §5.1, FR-EXE-03, FR-EXE-04).
/// </summary>
/// <remarks>
/// Time is a <see cref="FakeTimeProvider"/>. The loop runs on its own thread, so tests advance the clock in small steps
/// until the expected state appears, with a real-time limit.
/// </remarks>
public sealed class ProducerTests
{
    private static readonly TimeSpan Step = TimeSpan.FromMilliseconds(10);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Fetches_at_once_on_start_then_polls_at_the_poll_interval()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        await using var producer = Create(driver, time, options => options);

        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => driver.Fetches.Count == 1);
        var firstPoll = await AdvanceUntil(time, () => driver.Fetches.Count == 2);
        var secondPoll = await AdvanceUntil(time, () => driver.Fetches.Count == 3);

        Assert.InRange(firstPoll, TimeSpan.FromSeconds(1) - Step, TimeSpan.FromSeconds(1) + (3 * Step));
        Assert.InRange(secondPoll, TimeSpan.FromSeconds(1) - Step, TimeSpan.FromSeconds(1) + (3 * Step));
        Assert.All(driver.Fetches, f => Assert.Equal(("q", "client-1", 10), (f.Queue, f.ClientId, f.Max)));
    }

    [Fact]
    public async Task A_wake_fetches_after_the_cooldown_and_a_burst_of_wakes_fetches_once()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        await using var producer = Create(driver, time, options => options);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => driver.Fetches.Count == 1);

        for (var i = 0; i < 20; i++)
        {
            producer.Wake();
        }

        var woken = await AdvanceUntil(time, () => driver.Fetches.Count == 2);
        await Settle(time, TimeSpan.FromMilliseconds(500));

        Assert.InRange(woken, TimeSpan.FromMilliseconds(100) - Step, TimeSpan.FromMilliseconds(100) + (3 * Step));
        Assert.Equal(2, driver.Fetches.Count);
    }

    [Fact]
    public async Task A_stop_during_the_cooldown_fetches_nothing_more()
    {
        var (driver, time) = (new FakeDriver(), new MovableClock());
        await using var producer = Create(driver, time, options => options);
        await producer.StartAsync(Ct);
        await WaitFor(() => driver.Fetches.Count == 1 && time.Timers == 1); // fetched on start, then waits to poll

        producer.Wake();
        await WaitFor(() => time.Timers == 2); // the cooldown's, since the clock hasn't moved
        await producer.StopAsync(Ct);

        Assert.Single(driver.Fetches);
    }

    [Fact]
    public async Task Never_runs_more_than_max_workers_and_fetches_again_when_a_slot_frees()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 10);
        var gates = new ConcurrentDictionary<long, TaskCompletionSource>();
        var peak = 0;
        var running = 0;
        await using var producer = Create(driver, time, options => options with { MaxWorkers = 3 }, async (job, _) =>
        {
            var now = Interlocked.Increment(ref running);
            InterlockedMax(ref peak, now);
            await gates.GetOrAdd(job.Id, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            Interlocked.Decrement(ref running);
        });

        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.RunningCount == 3);
        await Settle(time, TimeSpan.FromSeconds(3));
        var fetchesWhileFull = driver.Fetches.Count;
        gates.GetOrAdd(1, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).SetResult();
        var refill = await AdvanceUntil(time, () => producer.RunningJobIds.Contains(4));

        Assert.Equal([3], driver.Fetches.Take(1).Select(f => f.Max));
        Assert.Equal(3, producer.RunningCount);
        Assert.Equal(3, peak);
        Assert.Equal(1, fetchesWhileFull); // a full batch with no free slot waits for a slot instead of polling
        Assert.Equal(1, driver.Fetches[^1].Max);
        Assert.True(refill < TimeSpan.FromMilliseconds(200), $"Refilled after {refill}, not at once.");

        for (long id = 1; id <= 10; id++)
        {
            gates.GetOrAdd(id, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
        }
    }

    [Fact]
    public async Task A_full_batch_fetches_again_after_the_cooldown_instead_of_waiting_to_poll()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 5);
        await using var producer = Create(driver, time, options => options with { MaxWorkers = 100, FetchBatchMax = 2 });

        await producer.StartAsync(Ct);
        var elapsed = await AdvanceUntil(time, () => driver.Fetches.Count == 3);
        await Settle(time, TimeSpan.FromMilliseconds(500));

        Assert.Equal([2, 2, 2], driver.Fetches.Select(f => f.Max));
        Assert.Equal([2, 2, 1], driver.Fetches.Select(f => f.Returned));
        Assert.InRange(elapsed, TimeSpan.FromMilliseconds(200) - Step, TimeSpan.FromMilliseconds(200) + (5 * Step));
        Assert.Equal(3, driver.Fetches.Count); // the last batch was short, so no immediate refetch
        Assert.Equal(5, driver.Started.Count);
    }

    [Fact]
    public async Task The_drivers_row_limit_caps_the_batch()
    {
        var (driver, time) = (new FakeDriver { MaxRowsPerStatement = 4 }, new FakeTimeProvider());
        await using var producer = Create(driver, time, options => options with { MaxWorkers = 50 });

        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => driver.Fetches.Count == 1);

        Assert.Equal(4, driver.Fetches[0].Max);
    }

    [Fact]
    public async Task Insert_notifications_for_its_queue_wake_it_and_others_are_ignored()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        await using var producer = Create(driver, time, options => options);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => driver.Fetches.Count == 1);

        producer.OnInsertNotification("""{"queue": "other"}""");
        producer.OnInsertNotification("not json");
        producer.OnInsertNotification("""["q"]""");
        producer.OnInsertNotification("""{"queue": 5}""");
        await Settle(time, TimeSpan.FromMilliseconds(500));
        var ignored = driver.Fetches.Count;
        producer.OnInsertNotification("""{"queue": "q"}""");
        await AdvanceUntil(time, () => driver.Fetches.Count == 2);

        Assert.Equal(1, ignored);
    }

    [Fact]
    public async Task The_local_waker_wakes_it_for_its_queue_until_it_stops()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        var waker = new LocalWaker();
        await using var producer = Create(driver, time, options => options, localWaker: waker);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => driver.Fetches.Count == 1);

        waker.Wake(["other"]);
        await Settle(time, TimeSpan.FromMilliseconds(500));
        var ignored = driver.Fetches.Count;
        waker.Wake(["q"]);
        await AdvanceUntil(time, () => driver.Fetches.Count == 2);
        await producer.StopAsync(Ct);
        waker.Wake(["q"]);
        await Settle(time, TimeSpan.FromSeconds(3));

        Assert.Equal(1, ignored);
        Assert.Equal(2, driver.Fetches.Count);
    }

    [Fact]
    public async Task A_failed_fetch_is_retried_at_the_next_poll()
    {
        var (driver, time) = (new FakeDriver { FailNext = 2 }, new FakeTimeProvider());
        driver.Add("q", 1);
        await using var producer = Create(driver, time, options => options);

        await producer.StartAsync(Ct);
        var elapsed = await AdvanceUntil(time, () => driver.Started.Count == 1);

        Assert.Equal(3, driver.Fetches.Count);
        Assert.InRange(elapsed, TimeSpan.FromSeconds(2) - Step, TimeSpan.FromSeconds(2) + (5 * Step));
    }

    [Fact]
    public async Task Health_counts_the_failed_fetches_until_one_succeeds()
    {
        var (driver, time) = (new FakeDriver { FailNext = 2 }, new FakeTimeProvider());
        await using var producer = Create(driver, time, options => options);

        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.GetHealth().FailedFetches == 2);
        var failing = producer.GetHealth();
        await AdvanceUntil(time, () => producer.GetHealth().FailedFetches == 0);

        Assert.Equal(("q", 0, 10, false, false), (failing.Queue, failing.Running, failing.MaxWorkers, failing.IsPaused, failing.HasEnded));
        Assert.Equal(("database down", null), (failing.LastError?.Message, failing.FetchingFor));
        Assert.Equal(3, driver.Fetches.Count);
        Assert.Null(producer.GetHealth().LastError);
    }

    [Fact]
    public async Task Health_tells_how_long_a_fetch_has_been_running_and_keeps_the_earlier_failure()
    {
        var (driver, time) = (new FakeDriver { FailNext = 1 }, new FakeTimeProvider());
        await using var producer = Create(driver, time, options => options);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.GetHealth().FailedFetches == 1);
        var hold = driver.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await AdvanceUntil(time, () => producer.GetHealth().FetchingFor is not null);
        var before = producer.GetHealth();
        time.Advance(TimeSpan.FromSeconds(90));
        var after = producer.GetHealth();
        hold.SetResult();
        await AdvanceUntil(time, () => producer.GetHealth() is { FetchingFor: null, FailedFetches: 0 });

        Assert.Equal(TimeSpan.FromSeconds(90), after.FetchingFor - before.FetchingFor);
        Assert.Equal(1, after.FailedFetches);
    }

    [Fact]
    public async Task Health_tells_when_the_fetch_loop_has_ended()
    {
        // Not disposed: its stop would rethrow what ended the loop.
        var producer = new Producer(
            new FakeDriver { FailNext = 1 },
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1 },
            (_, _) => Task.CompletedTask,
            logger: new ThrowingLogger());
        Assert.False(producer.GetHealth().HasEnded);

        await producer.StartAsync(Ct);

        var limit = DateTime.UtcNow.AddSeconds(10);
        while (!producer.GetHealth().HasEnded)
        {
            Assert.True(DateTime.UtcNow < limit, "The loop did not end within 10 s.");
            await Task.Delay(5, Ct);
        }
    }

    [Fact]
    public async Task A_run_function_that_throws_frees_its_slot()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 3);
        var runs = 0;
        await using var producer = Create(driver, time, options => options with { MaxWorkers = 1 }, (_, _) =>
        {
            Interlocked.Increment(ref runs);
            throw new InvalidOperationException("escaped the executor");
        });

        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => Volatile.Read(ref runs) == 3 && producer.RunningCount == 0);
    }

    [Fact]
    public async Task Stop_stops_fetching_and_waits_for_running_jobs()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 1);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = false;
        await using var producer = Create(driver, time, options => options, async (_, ct) =>
        {
            await release.Task;
            cancelled = ct.IsCancellationRequested;
        });
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.RunningCount == 1);

        var stop = producer.StopAsync(Ct);
        await Settle(time, TimeSpan.FromSeconds(3));
        var stoppedEarly = stop.IsCompleted;
        var fetches = driver.Fetches.Count;
        release.SetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        Assert.False(stoppedEarly);
        Assert.False(cancelled);
        Assert.Equal(1, fetches);
        Assert.Equal(0, producer.RunningCount);
    }

    [Fact]
    public async Task A_cancelled_stop_cancels_running_jobs_and_abandons_those_that_ignore_it_after_the_grace_period()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 2);
        var stubborn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cooperativeCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var producer = Create(driver, time, options => options with { HardStopGrace = TimeSpan.FromSeconds(5) }, async (job, ct) =>
        {
            if (job.Id == 1)
            {
                await Task.Delay(Timeout.Infinite, ct).ContinueWith(_ => cooperativeCancelled.SetResult(), TaskScheduler.Default);
            }
            else
            {
                await stubborn.Task; // ignores its token
            }
        });
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.RunningCount == 2);
        using var shutdown = new CancellationTokenSource();

        var stop = producer.StopAsync(shutdown.Token);
        await shutdown.CancelAsync();
        await cooperativeCancelled.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await Settle(time, TimeSpan.FromSeconds(4));
        var beforeGrace = stop.IsCompleted;
        await AdvanceUntil(time, () => stop.IsCompleted);
        await stop;

        Assert.False(beforeGrace);
        Assert.Equal([2], producer.RunningJobIds);
        stubborn.SetResult();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(60 * 24)]
    public async Task Keeps_polling_when_the_clock_moves_back(int hours)
    {
        var (driver, clock) = (new FakeDriver(), new MovableClock());
        await using var producer = Create(driver, clock, options => options);
        await producer.StartAsync(Ct);
        await AdvanceUntil(clock, () => driver.Fetches.Count == 1);

        clock.Back = TimeSpan.FromHours(hours);
        var poll = await AdvanceUntil(clock, () => driver.Fetches.Count == 2);

        Assert.InRange(poll, TimeSpan.FromSeconds(1) - Step, TimeSpan.FromSeconds(1) + (3 * Step));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(60 * 24)]
    public async Task The_grace_period_stays_the_same_when_the_clock_moves_back(int hours)
    {
        var (driver, clock) = (new FakeDriver { Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) }, new MovableClock());
        driver.Add("q", 1);
        var stubborn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = Create(driver, clock, options => options, (_, _) => stubborn.Task); // ignores its token
        await producer.StartAsync(Ct);
        await WaitFor(() => producer.GetHealth().FetchingFor is not null); // it's fetching

        // The hard stop first waits for the fetch, and then for the job it started.
        var timers = clock.Timers;
        var stop = producer.HardStopAsync();
        await WaitFor(() => clock.Timers > timers);
        clock.Back = TimeSpan.FromHours(hours);
        await Settle(clock, TimeSpan.FromSeconds(3));
        driver.Hold.SetResult();
        await WaitFor(() => producer.RunningCount == 1);
        var tookAfterwards = await AdvanceUntil(clock, () => stop.IsCompleted);
        await stop;

        // Both waits share the 5 s.
        Assert.InRange(tookAfterwards, TimeSpan.FromSeconds(2) - Step, TimeSpan.FromSeconds(2) + (3 * Step));
        stubborn.SetResult();
        await producer.DisposeAsync();
    }

    /// <summary>
    /// The client hard stops each queue and then closes it: closing must not wait again for the same jobs, or throw the
    /// hard stop's error again (#202).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task After_a_hard_stop_closing_does_not_wait_again_for_jobs_that_ignore_it(bool callbackThrows)
    {
        var (driver, time, log) = (new FakeDriver(), new FakeTimeProvider(), new TestLog());
        driver.Add("q", 1);
        var stubborn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var registered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, HardStopGrace = TimeSpan.FromSeconds(5) },
            async (_, ct) =>
            {
                using var throws = callbackThrows ? ct.Register(() => throw new InvalidOperationException("The callback failed.")) : default;
                registered.SetResult();
                await stubborn.Task; // ignores its token
            },
            timeProvider: time,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);

        // Not only until the job counts as running: it does before its work starts, and a callback registered after the
        // cancel runs at once, in the work, instead of in the hard stop.
        await AdvanceUntil(time, () => registered.Task.IsCompleted);
        var stop = producer.HardStopAsync();
        await AdvanceUntil(time, () => stop.IsCompleted);
        if (callbackThrows)
        {
            await Assert.ThrowsAsync<AggregateException>(() => stop);
        }
        else
        {
            await stop;
        }

        await producer.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct); // without moving the clock

        Assert.Equal((1, 1), (log.Count(2003), log.Count(2004))); // logged once, by the hard stop
        Assert.Equal([1L], producer.RunningJobIds); // the job still runs, as after any abandoned hard stop
        stubborn.SetResult();
    }

    [Fact]
    public async Task A_second_hard_stop_during_the_first_ends_with_it()
    {
        var (driver, time, log) = (new FakeDriver(), new FakeTimeProvider(), new TestLog());
        driver.Add("q", 1);
        var stubborn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, HardStopGrace = TimeSpan.FromSeconds(5) },
            (_, _) => stubborn.Task,
            timeProvider: time,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.RunningCount == 1);

        var first = producer.HardStopAsync();
        var second = producer.HardStopAsync();
        await Settle(time, TimeSpan.FromSeconds(4));
        var early = second.IsCompleted;
        var took = await AdvanceUntil(time, () => first.IsCompleted && second.IsCompleted);
        await Task.WhenAll(first, second);

        Assert.False(early);
        Assert.InRange(took, TimeSpan.FromSeconds(1) - Step, TimeSpan.FromSeconds(1) + (3 * Step)); // the same 5 s
        Assert.Equal((1, 1), (log.Count(2003), log.Count(2004)));
        stubborn.SetResult();
        await producer.DisposeAsync();
    }

    /// <summary>A queue that was never hard stopped, for example after a failed start, still is when it's closed.</summary>
    [Fact]
    public async Task Closing_a_queue_that_was_not_hard_stopped_still_hard_stops_it()
    {
        var (driver, time, log) = (new FakeDriver(), new FakeTimeProvider(), new TestLog());
        driver.Add("q", 1);
        var stubborn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, HardStopGrace = TimeSpan.FromSeconds(5) },
            (_, _) => stubborn.Task,
            timeProvider: time,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.RunningCount == 1);

        var close = producer.DisposeAsync().AsTask();
        var took = await AdvanceUntil(time, () => close.IsCompleted);
        await close;

        Assert.InRange(took, TimeSpan.FromSeconds(5) - Step, TimeSpan.FromSeconds(5) + (3 * Step));
        Assert.Equal((1, 1), (log.Count(2003), log.Count(2004)));
        stubborn.SetResult();
    }

    [Fact]
    public async Task A_hard_stop_waits_for_the_jobs_when_a_cancellation_callback_fails_and_then_throws_its_error()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 1);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = Create(driver, time, options => options, async (_, ct) =>
        {
            using var callback = ct.Register(() => throw new InvalidOperationException("The callback failed."));
            started.SetResult();
            await release.Task;
        });
        await producer.StartAsync(Ct);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        var stop = producer.StopAsync(new CancellationToken(canceled: true));
        await Task.Delay(100, Ct);
        var early = stop.IsCompleted;
        release.SetResult();
        var error = await Assert.ThrowsAsync<AggregateException>(() => stop.WaitAsync(TimeSpan.FromSeconds(10), Ct));

        Assert.False(early);
        Assert.Equal("The callback failed.", error.Flatten().InnerException?.Message);
        Assert.Equal(0, producer.RunningCount);
        await producer.DisposeAsync();
    }

    /// <summary>
    /// In real time: the wait at the top of the loop fails, because the client's timer can't be started (#212). Before, the
    /// loop logged a failed fetch and went round again at once, so it never fetched again.
    /// </summary>
    [Fact]
    public async Task When_no_timer_can_be_started_it_logs_that_and_still_polls_at_its_interval_on_the_systems_timers()
    {
        var (driver, clock, log) = (new FakeDriver(), new FailingClock { TimersFail = true }, new TestLog());
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, FetchPollInterval = TimeSpan.FromMilliseconds(200), FetchCooldown = TimeSpan.Zero },
            (_, _) => Task.CompletedTask,
            timeProvider: clock,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);
        await WaitFor(() => driver.Fetches.Count >= 4);
        clock.TimersFail = false; // so that stopping can start its timers
        await producer.DisposeAsync();

        // The first fetch needs no wait. Each later one waited once, or the loop was waiting when it stopped.
        var (fetches, waits) = (driver.Fetches.Count, log.Count(2009));
        Assert.InRange(waits, fetches - 1, fetches);
        Assert.All(log.Gaps(2009), gap => Assert.True(gap > TimeSpan.FromMilliseconds(150), $"It went round again after {gap}."));
        Assert.Equal(0, log.Count(2000));
        var health = producer.GetHealth(); // the fetches themselves succeed
        Assert.Equal((0, null), (health.FailedFetches, health.LastError));
    }

    /// <summary>In real time: a fetch during the stop could start jobs while the client is shutting down.</summary>
    [Fact]
    public async Task When_no_timer_can_be_started_it_waits_at_most_a_minute_and_a_stop_during_that_wait_fetches_nothing_more()
    {
        var (driver, clock, log) = (new FakeDriver(), new FailingClock { TimersFail = true }, new TestLog());
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, FetchPollInterval = TimeSpan.FromHours(1), FetchCooldown = TimeSpan.Zero },
            (_, _) => Task.CompletedTask,
            timeProvider: clock,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);
        await WaitFor(() => log.Count(2009) == 1);
        clock.TimersFail = false;
        await producer.StopAsync(Ct);
        await producer.DisposeAsync();

        Assert.Single(driver.Fetches); // only the first, which needs no wait
        Assert.EndsWith("which now runs in 00:01:00", log.Events.Single(e => e.Id == 2009).Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// In real time: new jobs needn't wait for the end of the poll interval, and a cooldown whose timer can't be started
    /// isn't a failed fetch.
    /// </summary>
    [Fact]
    public async Task When_no_timer_can_be_started_a_wake_up_during_the_wait_still_fetches_after_the_cooldown()
    {
        var (driver, clock, log) = (new FakeDriver(), new FailingClock { TimersFail = true }, new TestLog());
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, FetchPollInterval = TimeSpan.FromHours(1), FetchCooldown = TimeSpan.FromMilliseconds(300) },
            (_, _) => Task.CompletedTask,
            timeProvider: clock,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);
        await WaitFor(() => log.Count(2009) == 1); // fetched once, and now waits on the system's timers

        var woken = TimeProvider.System.GetTimestamp();
        producer.Wake();
        await WaitFor(() => driver.Fetches.Count == 2);
        var took = TimeProvider.System.GetElapsedTime(woken);
        var health = producer.GetHealth();
        clock.TimersFail = false;
        await producer.DisposeAsync();

        Assert.True(took > TimeSpan.FromMilliseconds(200), $"It fetched {took} after the wake-up, within its cooldown.");
        Assert.Equal((0, 0, null), (log.Count(2000), health.FailedFetches, health.LastError));
    }

    /// <summary>In real time: the client's timer can't be started, so the grace period runs on the system's.</summary>
    [Fact]
    public async Task A_hard_stop_still_has_a_grace_period_when_its_timer_cannot_be_started()
    {
        var (driver, clock) = (new FakeDriver(), new FailingClock());
        driver.Add("q", 1);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = false;
        var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1, HardStopGrace = TimeSpan.FromSeconds(10) },
            async (_, _) =>
            {
                started.SetResult();
                await Task.Delay(300, CancellationToken.None);
                finished = true;
            },
            timeProvider: clock);
        await producer.StartAsync(Ct);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        clock.TimersFail = true;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => producer.HardStopAsync());

        Assert.Equal("The timer could not be started.", error.Message);
        Assert.True(finished);
        clock.TimersFail = false;
        await producer.DisposeAsync();
    }

    [Fact]
    public async Task CancelJob_cancels_only_that_jobs_own_token_and_not_the_hard_stop()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 2);
        var tokens = new ConcurrentDictionary<long, (CancellationToken HardStop, CancellationToken Cancel)>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 10 },
            async (job, hardStop, cancel) =>
            {
                tokens[job.Id] = (hardStop, cancel);
                await release.Task;
            },
            timeProvider: time);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => tokens.Count == 2);

        Assert.True(producer.CancelJob(1));
        Assert.True(producer.CancelJob(1)); // again: nothing more happens
        Assert.False(producer.CancelJob(3)); // not running here

        Assert.True(tokens[1].Cancel.IsCancellationRequested);
        Assert.False(tokens[2].Cancel.IsCancellationRequested);
        Assert.False(tokens[1].HardStop.IsCancellationRequested);
        release.SetResult();
        await AdvanceUntil(time, () => producer.RunningCount == 0);
        Assert.False(producer.CancelJob(2)); // finished
    }

    /// <summary>The cancel worked, so a callback's error must not reach whoever passed it on, such as JobCancelAsync (#210).</summary>
    [Fact]
    public async Task CancelJob_still_cancels_the_token_and_runs_the_other_callbacks_when_a_callback_throws_and_logs_that()
    {
        var (driver, time, log) = (new FakeDriver(), new FakeTimeProvider(), new TestLog());
        driver.Add("q", 1);
        var (registered, othersRan) = (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), false);
        await using var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 1 },
            async (_, _, cancel) =>
            {
                // Callbacks run last registered first: the delay's last, so the job can't unregister the others before they run.
                var waiting = Task.Delay(Timeout.Infinite, cancel).ContinueWith(_ => { }, TaskScheduler.Default);
                using var after = cancel.Register(() => othersRan = true);
                using var throws = cancel.Register(() => throw new InvalidOperationException("The callback failed."));
                registered.SetResult();
                await waiting;
            },
            timeProvider: time,
            logger: log.For<Producer>());
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => registered.Task.IsCompleted);

        Assert.True(producer.CancelJob(1));
        producer.CancelJob(1); // again, perhaps after the job ended: nothing more is logged
        await AdvanceUntil(time, () => producer.RunningCount == 0); // the job ended, as its worker chose

        Assert.True(othersRan);
        var logged = Assert.Single(log.Events, e => e.Id == 2010);
        Assert.Equal(LogLevel.Error, logged.Level);
        Assert.Equal("The callback failed.", Assert.Single(Assert.IsType<AggregateException>(logged.Error).InnerExceptions).Message);
    }

    [Fact]
    public async Task A_cancel_during_a_fetch_cancels_only_that_job_before_it_starts()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Add("q", 2);
        driver.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelledAtStart = new ConcurrentDictionary<long, bool>();
        await using var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 10 },
            (job, _, cancel) =>
            {
                cancelledAtStart[job.Id] = cancel.IsCancellationRequested;
                return Task.CompletedTask;
            },
            timeProvider: time);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.GetHealth().FetchingFor is not null);

        Assert.False(producer.CancelJob(1)); // not running here yet
        Assert.False(producer.CancelJob(1));
        driver.Hold.SetResult();
        await AdvanceUntil(time, () => cancelledAtStart.Count == 2);

        Assert.True(cancelledAtStart[1]);
        Assert.False(cancelledAtStart[2]);
    }

    [Fact]
    public async Task Cancels_that_race_with_the_start_of_their_jobs_are_not_missed()
    {
        const int Jobs = 500;
        for (var round = 0; round < 5; round++)
        {
            var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
            driver.Add("q", Jobs);
            driver.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelled = new ConcurrentBag<long>();
            await using var producer = new Producer(
                driver,
                new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = Jobs },
                async (job, hardStop, cancel) =>
                {
                    using var either = CancellationTokenSource.CreateLinkedTokenSource(hardStop, cancel);
                    await Task.Delay(Timeout.Infinite, either.Token).ContinueWith(_ => { }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
                    if (cancel.IsCancellationRequested)
                    {
                        cancelled.Add(job.Id);
                    }
                },
                timeProvider: time);
            await producer.StartAsync(Ct);
            await AdvanceUntil(time, () => producer.GetHealth().FetchingFor is not null);

            driver.Hold.SetResult();
            await Task.Run(
                () =>
                {
                    for (var id = Jobs; id >= 1; id--) // the other way round, so the two meet
                    {
                        producer.CancelJob(id);
                    }
                },
                Ct);

            await AdvanceUntil(time, () => cancelled.Count == Jobs);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_cancel_is_forgotten_if_the_fetch_did_not_take_its_job(bool fetchFails)
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        driver.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        driver.FailNext = fetchFails ? 1 : 0;
        var cancelledAtStart = new ConcurrentDictionary<long, bool>();
        await using var producer = new Producer(
            driver,
            new ProducerOptions { Queue = "q", ClientId = "client-1", MaxWorkers = 10 },
            (job, _, cancel) =>
            {
                cancelledAtStart[job.Id] = cancel.IsCancellationRequested;
                return Task.CompletedTask;
            },
            timeProvider: time);
        await producer.StartAsync(Ct);
        await AdvanceUntil(time, () => producer.GetHealth().FetchingFor is not null);

        Assert.False(producer.CancelJob(1)); // during the fetch
        var hold = driver.Hold;
        driver.Hold = null;
        hold.SetResult();
        await AdvanceUntil(time, () => driver.Fetches.Count == 1 && producer.GetHealth().FetchingFor is null);
        await Settle(time, TimeSpan.FromMilliseconds(50)); // the fetch has ended, and the next is at least the cooldown away
        Assert.False(producer.CancelJob(2)); // between fetches
        driver.Add("q", 2);
        await AdvanceUntil(time, () => cancelledAtStart.Count == 2);

        Assert.False(cancelledAtStart[1]);
        Assert.False(cancelledAtStart[2]);
    }

    [Fact]
    public async Task Starting_twice_is_rejected()
    {
        await using var producer = Create(new FakeDriver(), new FakeTimeProvider(), options => options);
        await producer.StartAsync(Ct);

        await Assert.ThrowsAsync<InvalidOperationException>(() => producer.StartAsync(Ct));
    }

    [Theory]
    [InlineData(0, 10)]
    [InlineData(1, 0)]
    public void Invalid_limits_are_rejected(int maxWorkers, int fetchBatchMax) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => Create(
            new FakeDriver(), new FakeTimeProvider(), options => options with { MaxWorkers = maxWorkers, FetchBatchMax = fetchBatchMax }));

    private static Producer Create(
        FakeDriver driver,
        FakeTimeProvider time,
        Func<Settings, Settings> configure,
        Func<JobRow, CancellationToken, Task>? run = null,
        LocalWaker? localWaker = null)
    {
        var settings = configure(new Settings());
        var options = new ProducerOptions
        {
            Queue = "q",
            ClientId = "client-1",
            MaxWorkers = settings.MaxWorkers,
            FetchBatchMax = settings.FetchBatchMax,
            HardStopGrace = settings.HardStopGrace,
        };
        run ??= (job, _) =>
        {
            driver.Started.Add(job.Id);
            return Task.CompletedTask;
        };
        return new Producer(driver, options, run, localWaker: localWaker, timeProvider: time);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int current;
        while ((current = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, current) != current)
        {
        }
    }

    /// <summary>Waits in real time, without advancing the fake clock, until <paramref name="condition"/> holds.</summary>
    private static async Task WaitFor(Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 10 s.");
            await Task.Delay(5, Ct);
        }
    }

    /// <summary>Advances fake time in steps until <paramref name="condition"/> holds; returns the fake time it took.</summary>
    private static async Task<TimeSpan> AdvanceUntil(FakeTimeProvider time, Func<bool> condition)
    {
        var start = time.GetUtcNow();
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, $"The condition was not met within 10 s; fake time advanced {time.GetUtcNow() - start}.");

            // Let the loop reach its next timer before moving the clock, so a step is never skipped over.
            await Task.Delay(5, Ct);
            if (!condition())
            {
                time.Advance(Step);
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

    private sealed record Settings
    {
        public int MaxWorkers { get; init; } = 10;

        public int FetchBatchMax { get; init; } = 1_000;

        public TimeSpan HardStopGrace { get; init; } = TimeSpan.FromSeconds(5);
    }

    private sealed class ThrowingLogger : Microsoft.Extensions.Logging.ILogger<Producer>
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) => throw new InvalidOperationException("the log is full");
    }

    private sealed record Fetch(string Queue, string ClientId, int Max, int Returned);

    /// <summary>An in-memory queue: fetch hands out jobs in ID order, each once.</summary>
    private sealed class FakeDriver : IKopiDriver, IKopiExecutor
    {
        private readonly Lock _lock = new();
        private readonly List<JobRow> _available = [];
        private readonly List<Fetch> _fetches = [];
        private long _nextId;

        public int? MaxRowsPerStatement { get; init; }

        /// <summary>How many of the next fetches throw.</summary>
        public int FailNext { get; set; }

        /// <summary>What fetches wait for before they return. Default: nothing.</summary>
        public TaskCompletionSource? Hold { get; set; }

        public ConcurrentBag<long> Started { get; } = [];

        public IReadOnlyList<Fetch> Fetches
        {
            get
            {
                lock (_lock)
                {
                    return [.. _fetches];
                }
            }
        }

        public DriverCapabilities Capabilities => new() { ListenNotify = false, BulkCopy = false, MaxRowsPerStatement = MaxRowsPerStatement };

        public void Add(string queue, int count)
        {
            lock (_lock)
            {
                for (var i = 0; i < count; i++)
                {
                    var now = DateTimeOffset.UnixEpoch;
                    _available.Add(new JobRow
                    {
                        Id = ++_nextId, Kind = "k", Queue = queue, State = JobState.Available, Priority = 1, ArgsJson = "{}",
                        MetadataJson = "{}", Tags = [], Attempt = 0, MaxAttempts = 25, CreatedAt = now, ScheduledAt = now,
                    });
                }
            }
        }

        public IKopiExecutor GetExecutor() => this;

        public IKopiExecutor GetExecutor(DbTransaction transaction) => throw new NotSupportedException();

        public KopiQueue.Migrations.KopiMigrator CreateMigrator(Microsoft.Extensions.Logging.ILoggerFactory? loggerFactory = null) =>
            throw new NotSupportedException();

        public IKopiListener? CreateListener() => null;

        public async Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken)
        {
            if (Hold is { } hold)
            {
                await hold.Task;
            }

            lock (_lock)
            {
                if (FailNext > 0)
                {
                    FailNext--;
                    _fetches.Add(new Fetch(parameters.Queue, parameters.ClientId, parameters.Max, -1));
                    throw new InvalidOperationException("database down");
                }

                var jobs = _available.Where(j => j.Queue == parameters.Queue).Take(parameters.Max).ToList();
                _available.RemoveAll(jobs.Contains);
                _fetches.Add(new Fetch(parameters.Queue, parameters.ClientId, parameters.Max, jobs.Count));
                return
                    [.. jobs.Select(j => new JobRow
                    {
                        Id = j.Id, Kind = j.Kind, Queue = j.Queue, State = JobState.Running, Priority = j.Priority, ArgsJson = j.ArgsJson,
                        MetadataJson = j.MetadataJson, Tags = j.Tags, Attempt = j.Attempt + 1, MaxAttempts = j.MaxAttempts,
                        CreatedAt = j.CreatedAt, ScheduledAt = j.ScheduledAt, AttemptedBy = [parameters.ClientId],
                    })];
            }
        }

        public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<bool> LeaderAttemptElectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<bool> LeaderAttemptReelectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<bool> LeaderResignAsync(string leaderId, CancellationToken cancellationToken) => Task.FromResult(false);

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
}

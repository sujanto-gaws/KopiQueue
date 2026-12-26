using System.Collections.Concurrent;
using KopiQueue.Execution;
using KopiQueue.TestInfrastructure;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>
/// The maintenance host's batch loop and leadership rules (plan task 3.2: FR-MNT-07; design §5.7): services run only
/// while leading, full batches repeat at once, partial ones wait the interval with jitter, and failures never end a loop.
/// </summary>
/// <remarks>
/// Time is a <see cref="FakeTimeProvider"/>. The loops run on their own threads, so tests advance the clock in small
/// steps until the expected state appears, with a real-time limit.
/// </remarks>
public sealed class MaintenanceHostTests
{
    private static readonly TimeSpan Step = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Services_run_only_while_the_client_leads()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "cleaner");
        await using var host = Host(time, service);

        await Settle(time, Interval * 2);
        Assert.Equal(0, service.Batches);
        Assert.False(host.IsRunning);

        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => service.Batches == 1);
        Assert.True(host.IsRunning);

        await host.OnLeadershipChangedAsync(false, Ct);
        var batches = service.Batches;
        await Settle(time, Interval * 3);
        Assert.Equal(batches, service.Batches);
        Assert.False(host.IsRunning);
    }

    [Fact]
    public async Task A_batch_that_is_not_full_waits_the_interval()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "cleaner") { Handles = 3 };
        await using var host = Host(time, service);

        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => service.Batches == 1);
        var waited = await AdvanceUntil(time, () => service.Batches == 2);

        Assert.InRange(waited, Interval - Step, Interval + Step);
    }

    [Fact]
    public async Task Full_batches_run_again_at_once_until_one_is_not_full()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "scheduler") { BatchSize = 10 };
        service.Script.Enqueue(10);
        service.Script.Enqueue(10);
        service.Script.Enqueue(10);
        service.Script.Enqueue(4);
        await using var host = Host(time, service);

        var start = time.GetUtcNow();
        await host.OnLeadershipChangedAsync(true, Ct);

        // The backlog drains without waiting, so it needs no fake time at all. Advancing the clock here would make the
        // check depend on how quickly the loop's thread is scheduled.
        await WaitUntil(() => service.Batches == 4);
        Assert.All(service.At.Take(4), at => Assert.Equal(start, at));
        await AdvanceUntil(time, () => service.Batches == 5);
        Assert.InRange(service.At[4] - service.At[3], Interval - Step, Interval + Step);
    }

    [Fact]
    public async Task A_failing_batch_is_retried_after_the_interval_and_other_services_carry_on()
    {
        var time = new FakeTimeProvider();
        var failing = new FakeService(time, "failing") { Fails = true };
        var healthy = new FakeService(time, "healthy");
        await using var host = Host(time, failing, healthy);

        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => failing.Batches == 3 && healthy.Batches >= 3);

        Assert.InRange(failing.At[2] - failing.At[1], Interval - Step, Interval + Step);
        Assert.True(host.IsRunning);
    }

    [Fact]
    public async Task Losing_leadership_cancels_a_batch_in_progress_and_waits_for_it()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "slow") { Hangs = true };
        await using var host = Host(time, service);
        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => service.Batches == 1);

        await host.OnLeadershipChangedAsync(false, Ct);

        Assert.True(service.SawCancellation);
        Assert.False(host.IsRunning);
    }

    [Fact]
    public async Task Leading_again_restarts_the_services()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "cleaner");
        await using var host = Host(time, service);
        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => service.Batches == 1);
        await host.OnLeadershipChangedAsync(false, Ct);

        await host.OnLeadershipChangedAsync(true, Ct);
        await host.OnLeadershipChangedAsync(true, Ct); // reported twice: still one loop
        await AdvanceUntil(time, () => service.Batches == 2);
        await Settle(time, Interval - Step - Step);

        Assert.Equal(2, service.Batches);
    }

    [Fact]
    public async Task Each_batch_records_how_long_it_took_by_service_whether_or_not_it_failed()
    {
        var time = new FakeTimeProvider();
        using var recorder = new MetricsRecorder();
        var (rescuer, failing) = (new FakeService(time, "rescuer"), new FakeService(time, "failing") { Fails = true });
        await using var host = new MaintenanceHost([rescuer, failing], timeProvider: time, metrics: new KopiMetrics(recorder, "testdb"));

        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => rescuer.Batches >= 2 && failing.Batches >= 2);
        await host.OnLeadershipChangedAsync(false, Ct);

        var byService = recorder.Of("kopi.maintenance.duration").GroupBy(r => r.Tags).ToDictionary(g => g.Key, g => g.Count());
        Assert.Equal(["db.system.name=testdb,service=failing", "db.system.name=testdb,service=rescuer"], byService.Keys.Order(StringComparer.Ordinal));
        Assert.Equal((rescuer.Batches, failing.Batches), (byService["db.system.name=testdb,service=rescuer"], byService["db.system.name=testdb,service=failing"]));
    }

    [Fact]
    public async Task Waits_vary_within_ten_percent_of_the_interval()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "cleaner");
        await using var host = new MaintenanceHost([service], new MaintenanceHostOptions { Jitter = 0.1 }, time);

        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => service.Batches == 8);

        var waits = service.At.Zip(service.At.Skip(1), (a, b) => b - a).ToList();
        Assert.All(waits, w => Assert.InRange(w, (Interval * 0.9) - Step, (Interval * 1.1) + Step));
        Assert.True(waits.Distinct().Count() > 1, "The waits are jittered.");
    }

    [Fact]
    public async Task A_failed_wait_is_logged_and_the_service_runs_again_after_its_interval()
    {
        var (time, log) = (new FakeTimeProvider(), new TestLog());
        var failing = new FakeService(time, "failing") { FailedWaits = 2 };
        var healthy = new FakeService(time, "healthy");
        await using var host = Logged(time, log, failing, healthy);

        await host.OnLeadershipChangedAsync(true, Ct);
        await AdvanceUntil(time, () => failing.Batches == 3 && healthy.Batches >= 3);

        Assert.InRange(failing.At[1] - failing.At[0], Interval - Step, Interval + Step);
        Assert.InRange(failing.At[2] - failing.At[1], Interval - Step, Interval + Step);
        var errors = log.Events.Where(e => e.Id == 2404).ToList();
        Assert.Equal(2, errors.Count);
        Assert.All(errors, e => Assert.Equal((LogLevel.Error, "The wait failed."), (e.Level, e.Error?.Message)));
    }

    [Fact]
    public async Task After_a_failed_wait_a_service_with_a_long_interval_runs_again_within_a_minute()
    {
        var clock = new MovableClock();
        var service = new FakeService(clock, "scheduler") { FailedWaits = 1, IntervalOverride = KopiClient.MaxSchedulerInterval };
        await using var host = Host(clock, service);

        await host.OnLeadershipChangedAsync(true, Ct);
        await WaitUntil(() => clock.Timers == 1); // the wait before it runs again
        clock.Advance(TimeSpan.FromSeconds(59));
        await Task.Delay(50, Ct);
        var early = service.Batches;
        clock.Advance(TimeSpan.FromSeconds(1));
        await WaitUntil(() => service.Batches == 2);

        Assert.Equal(1, early);
    }

    /// <summary>A loop survives its errors unless they can't even be logged.</summary>
    [Fact]
    public async Task Leading_again_restarts_the_services_after_one_of_their_loops_ended()
    {
        var (time, log) = (new FakeTimeProvider(), new TestLog { FailsOn = [2404] });
        var failing = new FakeService(time, "failing") { FailedWaits = 1 };
        var healthy = new FakeService(time, "healthy");
        await using var host = Logged(time, log, failing, healthy);
        await host.OnLeadershipChangedAsync(true, Ct);
        await WaitUntil(() => log.Count(2404) == 1 && healthy.Batches == 1);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => host.OnLeadershipChangedAsync(false, Ct));
        Assert.Equal("The log is full.", error.Message);
        Assert.False(host.IsRunning);

        await host.OnLeadershipChangedAsync(true, Ct);
        await WaitUntil(() => failing.Batches == 2 && healthy.Batches == 2);
        Assert.True(host.IsRunning);
    }

    [Fact]
    public async Task A_failing_cancellation_callback_does_not_keep_the_services_from_stopping_and_restarting()
    {
        var time = new FakeTimeProvider();
        var service = new FakeService(time, "slow") { Hangs = true, FailsWhenCancelled = true };
        await using var host = Host(time, service);
        await host.OnLeadershipChangedAsync(true, Ct);
        await WaitUntil(() => service.Batches == 1 && service.IsHanging);

        await Assert.ThrowsAsync<AggregateException>(() => host.OnLeadershipChangedAsync(false, Ct));
        Assert.True(service.SawCancellation);
        Assert.False(host.IsRunning);

        service.FailsWhenCancelled = false;
        await host.OnLeadershipChangedAsync(true, Ct);
        await WaitUntil(() => service.Batches == 2);
    }

    [Fact]
    public void A_service_without_a_positive_interval_or_batch_size_is_refused()
    {
        var time = new FakeTimeProvider();

        Assert.Throws<ArgumentOutOfRangeException>(() => new MaintenanceHost([new FakeService(time, "x") { IntervalOverride = TimeSpan.Zero }]));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MaintenanceHost([new FakeService(time, "x") { BatchSize = 0 }]));
    }

    private static MaintenanceHost Host(FakeTimeProvider time, params FakeService[] services) =>
        new(services, new MaintenanceHostOptions { Jitter = 0 }, time);

    private static MaintenanceHost Logged(FakeTimeProvider time, TestLog log, params FakeService[] services) =>
        new(services, new MaintenanceHostOptions { Jitter = 0 }, time, log.For<MaintenanceHost>());

    private static async Task<TimeSpan> AdvanceUntil(FakeTimeProvider time, Func<bool> condition)
    {
        var start = time.GetUtcNow();
        var limit = DateTime.UtcNow.AddSeconds(20);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, $"The condition was not met within 20 s; fake time advanced {time.GetUtcNow() - start}.");
            await Task.Delay(5, Ct);
            if (!condition())
            {
                time.Advance(Step);
            }
        }

        return time.GetUtcNow() - start;
    }

    /// <summary>Waits in real time, without advancing the fake clock, until <paramref name="condition"/> holds.</summary>
    private static async Task WaitUntil(Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(20);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 20 s without advancing fake time.");
            await Task.Delay(5, Ct);
        }
    }

    private static async Task Settle(FakeTimeProvider time, TimeSpan duration)
    {
        for (var passed = TimeSpan.Zero; passed < duration; passed += Step)
        {
            await Task.Delay(5, Ct);
            time.Advance(Step);
        }

        await Task.Delay(20, Ct);
    }

    /// <summary>A scripted service that records when each batch started.</summary>
    internal sealed class FakeService(TimeProvider time, string name) : IMaintenanceService
    {
        private int _batches;

        public string Name { get; } = name;

        public TimeSpan Interval => IntervalOverride ?? MaintenanceHostTests.Interval;

        public TimeSpan? IntervalOverride { get; init; }

        public int BatchSize { get; init; } = 100;

        /// <summary>Rows each batch handles once <see cref="Script"/> is empty.</summary>
        public int Handles { get; init; }

        public ConcurrentQueue<int> Script { get; } = new();

        public bool Fails { get; init; }

        public bool Hangs { get; init; }

        /// <summary>Whether a callback on a hanging batch's token throws.</summary>
        public bool FailsWhenCancelled { get; set; }

        /// <summary>Whether a batch has started to hang, so its token's callback is registered.</summary>
        public bool IsHanging { get; private set; }

        /// <summary>How many of the next waits fail.</summary>
        public int FailedWaits { get; set; }

        public bool SawCancellation { get; private set; }

        public int Batches => Volatile.Read(ref _batches);

        public List<DateTimeOffset> At { get; } = [];

        public async Task<int> RunBatchAsync(CancellationToken cancellationToken)
        {
            lock (At)
            {
                At.Add(time.GetUtcNow());
            }

            Interlocked.Increment(ref _batches);
            if (Hangs)
            {
                // The wait first: callbacks run last registered first, so the wait's, which ends the batch, runs after this
                // one. The other way round, the batch could unregister this one before it ran (#210).
                var waiting = Task.Delay(Timeout.Infinite, cancellationToken);
                using var callback = FailsWhenCancelled
                    ? cancellationToken.Register(() => throw new InvalidOperationException("The callback failed."))
                    : default;
                try
                {
                    IsHanging = true;
                    await waiting;
                }
                catch (OperationCanceledException)
                {
                    SawCancellation = true;
                    throw;
                }
            }

            if (Fails)
            {
                throw new InvalidOperationException("The batch failed.");
            }

            return Script.TryDequeue(out var rows) ? rows : Handles;
        }

        public Task WaitAsync(TimeSpan wait, TimeProvider clock, CancellationToken cancellationToken)
        {
            if (FailedWaits > 0)
            {
                FailedWaits--;
                throw new InvalidOperationException("The wait failed.");
            }

            return Task.Delay(wait, clock, cancellationToken);
        }
    }
}

using System.Collections.Concurrent;
using System.Data.Common;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using KopiQueue.TestInfrastructure;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>The completers: batching, retries, back-pressure and stop (plan task 2.6: FR-EXE-06, NFR-REL-03, NFR-REL-04).</summary>
public sealed class JobCompleterTests
{
    private static readonly TimeSpan Step = TimeSpan.FromMilliseconds(5);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_batch_is_written_once_the_flush_interval_passes_after_its_first_completion()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        await using var completer = Batch(driver, time);
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        time.Advance(TimeSpan.FromMilliseconds(30));
        await completer.CompleteAsync(Completion(2), Ct);
        await Settle(time, TimeSpan.FromMilliseconds(15));
        var early = driver.Batches.Count;
        await AdvanceUntil(time, () => driver.Batches.Count == 1);

        Assert.Equal(0, early);
        Assert.Equal([1L, 2L], driver.Batches[0].Select(p => p.Id));
    }

    [Fact]
    public async Task A_full_batch_is_written_at_once_and_the_rest_waits_for_the_next()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        await using var completer = Batch(driver, time, new JobCompleterOptions { MaxBatchSize = 3 });
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 7; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await Until(() => driver.Batches.Count == 2);
        await AdvanceUntil(time, () => driver.Batches.Count == 3);

        Assert.Equal([3, 3, 1], driver.Batches.Select(b => b.Count));
        Assert.Equal(Enumerable.Range(1, 7).Select(i => (long)i), driver.Batches.SelectMany(b => b).Select(p => p.Id));
    }

    [Fact]
    public async Task The_drivers_row_limit_caps_the_batch()
    {
        var (driver, time) = (new FakeDriver { MaxRowsPerStatement = 2 }, new FakeTimeProvider());
        await using var completer = Batch(driver, time);
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 5; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => driver.Batches.Sum(b => b.Count) == 5);

        Assert.All(driver.Batches, b => Assert.InRange(b.Count, 1, 2));
    }

    [Fact]
    public async Task Completions_are_reported_only_after_their_write_succeeded_and_with_the_stored_row()
    {
        var (driver, time) = (new FakeDriver { FailNext = 2 }, new FakeTimeProvider());
        driver.StoredState[2] = JobState.Cancelled; // cancelled while it ran
        var reported = new ConcurrentQueue<CompletedJob>();
        var callsWhenReported = new ConcurrentQueue<int>();
        await using var completer = Batch(driver, time, onCompleted: batch =>
        {
            callsWhenReported.Enqueue(driver.Calls);
            foreach (var c in batch)
            {
                reported.Enqueue(c);
            }
        });
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await completer.CompleteAsync(Completion(2), Ct);
        await completer.CompleteAsync(Completion(5000), Ct);
        await AdvanceUntil(time, () => reported.Count == 3);

        var byId = reported.ToDictionary(c => c.Completion.Job.Id);
        Assert.Equal(JobState.Completed, byId[1].Row!.State);
        Assert.Equal(JobState.Cancelled, byId[2].Row!.State);
        Assert.Null(byId[5000].Row);
        Assert.Equal([3], callsWhenReported); // after the successful write, not after the failed ones
    }

    [Fact]
    public async Task Rows_returned_out_of_id_order_are_still_matched_to_their_completions()
    {
        // The drivers return rows in ID order, and the completer looks them up by binary search; any other order must
        // still match each row to its own completion.
        var (driver, time) = (new FakeDriver { Unordered = true }, new FakeTimeProvider());
        driver.StoredState[3] = JobState.Cancelled;
        var reported = new ConcurrentQueue<CompletedJob>();
        await using var completer = Batch(driver, time, onCompleted: batch =>
        {
            foreach (var c in batch)
            {
                reported.Enqueue(c);
            }
        });
        await completer.StartAsync(Ct);

        foreach (var id in new long[] { 3, 1, 5000, 2 })
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => reported.Count == 4);

        Assert.All(reported.Where(c => c.Row is not null), c => Assert.Equal(c.Completion.Job.Id, c.Row!.Id));
        var byId = reported.ToDictionary(c => c.Completion.Job.Id);
        Assert.Equal(JobState.Cancelled, byId[3].Row!.State);
        Assert.Equal(JobState.Completed, byId[1].Row!.State);
        Assert.Null(byId[5000].Row);
    }

    [Fact]
    public async Task Failed_writes_are_retried_with_a_doubling_delay_up_to_the_maximum()
    {
        var time = new FakeTimeProvider();
        var driver = new FakeDriver { FailNext = 5, Clock = time };
        await using var completer = Batch(driver, time, new JobCompleterOptions
        {
            RetryMinDelay = TimeSpan.FromMilliseconds(100), RetryMaxDelay = TimeSpan.FromMilliseconds(500),
        });
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await AdvanceUntil(time, () => driver.Calls == 6);

        var gaps = driver.CallTimes.Zip(driver.CallTimes.Skip(1), (a, b) => b - a).ToArray();
        Assert.Equal([100, 200, 400, 500, 500], gaps.Select(g => Math.Round(g.TotalMilliseconds / 10) * 10));
    }

    [Fact]
    public async Task A_full_queue_makes_callers_wait()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        driver.Gate = gate.Task;
        await using var completer = Batch(driver, time, new JobCompleterOptions { MaxBatchSize = 2, Capacity = 2 });
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await completer.CompleteAsync(Completion(2), Ct);
        await Until(() => driver.Calls == 1); // the first batch is being written, and holds the write
        await completer.CompleteAsync(Completion(3), Ct);
        await completer.CompleteAsync(Completion(4), Ct);
        var blocked = completer.CompleteAsync(Completion(5), Ct).AsTask();
        await Task.Delay(50, Ct);
        var waited = !blocked.IsCompleted;
        gate.SetResult();
        await blocked.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        Assert.True(waited);
    }

    [Fact]
    public async Task Stop_writes_what_is_pending_and_later_completions_are_refused()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        var completer = Batch(driver, time);
        await completer.StartAsync(Ct);
        await completer.CompleteAsync(Completion(1), Ct);

        await completer.StopAsync(Ct);

        Assert.Equal([1L], driver.Batches.SelectMany(b => b).Select(p => p.Id));
        await Assert.ThrowsAsync<InvalidOperationException>(() => completer.CompleteAsync(Completion(2), Ct).AsTask());
        await completer.DisposeAsync();
    }

    [Fact]
    public async Task A_stop_whose_token_fires_abandons_writes_that_keep_failing()
    {
        var (driver, time) = (new FakeDriver { FailNext = int.MaxValue }, new FakeTimeProvider());
        var reported = 0;
        await using var completer = Batch(driver, time, onCompleted: _ => reported++);
        await completer.StartAsync(Ct);
        await completer.CompleteAsync(Completion(1), Ct);
        await AdvanceUntil(time, () => driver.Calls >= 2);
        using var shutdown = new CancellationTokenSource();

        var stop = completer.StopAsync(shutdown.Token);
        await Task.Delay(50, Ct);
        var stillTrying = !stop.IsCompleted;
        await shutdown.CancelAsync();
        await stop.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        Assert.True(stillTrying);
        Assert.Equal(0, reported);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(60 * 24)]
    public async Task A_batch_is_still_written_in_time_when_the_clock_moves_back(int hours)
    {
        var (driver, clock) = (new FakeDriver(), new MovableClock());
        await using var completer = Batch(driver, clock);
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await Until(() => clock.Timers == 1); // it waits for more
        clock.Back = TimeSpan.FromHours(hours);
        await completer.CompleteAsync(Completion(2), Ct);
        await Settle(clock, TimeSpan.FromMilliseconds(100));

        Assert.Equal([1L, 2L], Assert.Single(driver.Batches).Select(p => p.Id));
    }

    [Fact]
    public async Task Completions_are_kept_and_written_after_an_unexpected_error()
    {
        var (driver, clock, log) = (new FakeDriver(), new MovableClock { FailingTimers = [1] }, new TestLog()); // the wait for more
        await using var completer = JobCompleter.Create(CompleterKind.Batch, driver, timeProvider: clock, logger: log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await AdvanceUntil(clock, () => driver.Batches.Count == 1);
        await completer.CompleteAsync(Completion(2), Ct);
        await AdvanceUntil(clock, () => driver.Batches.Count == 2);

        Assert.Equal([1L, 2L], driver.Batches.SelectMany(b => b).Select(p => p.Id));
        var error = Assert.Single(log.Events, e => e.Id == 2203);
        Assert.Equal("The timer could not be started.", error.Error?.Message);
    }

    /// <summary>In real time: no timer of the client's clock can be started, so it waits on the system's.</summary>
    [Theory]
    [InlineData(nameof(CompleterKind.Batch))]
    [InlineData(nameof(CompleterKind.Async))]
    [InlineData(nameof(CompleterKind.Inline))]
    public async Task A_failed_write_is_retried_even_when_no_timer_can_be_started(string kind)
    {
        var driver = new FakeDriver { FailNext = 2 };
        await using var completer = JobCompleter.Create(Enum.Parse<CompleterKind>(kind), driver, timeProvider: new FailingClock { TimersFail = true });
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await Until(() => driver.Batches.Count == 1);
        await completer.StopAsync(Ct);

        Assert.Equal((3, 1), (driver.Calls, driver.Batches.Count));
    }

    /// <summary>Writing a stored outcome again could overwrite a later attempt's: the driver only checks that the job is running.</summary>
    [Theory]
    [InlineData(nameof(CompleterKind.Batch))]
    [InlineData(nameof(CompleterKind.Async))]
    [InlineData(nameof(CompleterKind.Inline))]
    public async Task A_stored_completion_is_never_written_again_when_reporting_it_fails(string kind)
    {
        var (driver, log) = (new FakeDriver(), new TestLog { FailsOn = [2202] });
        await using var completer = JobCompleter.Create(
            Enum.Parse<CompleterKind>(kind), driver, onCompleted: _ => throw new InvalidOperationException("The subscriber failed."), logger: log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await Until(() => log.Count(2202) == 1);
        await completer.CompleteAsync(Completion(2), Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await Until(() => log.Count(2202) >= 2);
        await Task.Delay(300, Ct); // longer than the wait before a failed write is tried again

        Assert.Equal([1L, 2L], driver.Batches.SelectMany(b => b).Select(p => p.Id).Order());
    }

    [Fact]
    public async Task A_hard_stop_abandons_completions_that_are_kept_after_an_unexpected_error()
    {
        var driver = new FakeDriver { FailNext = int.MaxValue };
        var (clock, log) = (new MovableClock { FailingTimers = [1] }, new TestLog());
        await using var completer = JobCompleter.Create(CompleterKind.Batch, driver, timeProvider: clock, logger: log.For<JobCompleter>());
        await completer.StartAsync(Ct);
        await completer.CompleteAsync(Completion(1), Ct);
        await Until(() => log.Count(2203) == 1);

        await completer.StopAsync(new CancellationToken(canceled: true)).WaitAsync(TimeSpan.FromSeconds(10), Ct);

        Assert.Contains("1 job", Assert.Single(log.Events, e => e.Id == 2201).Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_inline_completer_writes_before_returning()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        await using var completer = JobCompleter.Create(CompleterKind.Inline, driver, timeProvider: time);

        await completer.CompleteAsync(Completion(1), Ct);

        Assert.Equal([1L], Assert.Single(driver.Batches).Select(p => p.Id));
    }

    [Fact]
    public async Task The_async_completer_writes_each_completion_on_its_own_and_stop_waits_for_them()
    {
        var (driver, time) = (new FakeDriver(), new FakeTimeProvider());
        var completer = JobCompleter.Create(CompleterKind.Async, driver, new JobCompleterOptions { MaxConcurrentWrites = 2 }, timeProvider: time);

        for (long id = 1; id <= 5; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await completer.StopAsync(Ct);

        Assert.Equal(5, driver.Batches.Count);
        Assert.All(driver.Batches, b => Assert.Single(b));
        Assert.Equal(Enumerable.Range(1, 5).Select(i => (long)i), driver.Batches.Select(b => b[0].Id).Order());
        await completer.DisposeAsync();
    }

    [Fact]
    public async Task Completions_map_onto_the_drivers_parameters()
    {
        var error = new AttemptError { At = DateTimeOffset.UnixEpoch, Attempt = 2, Error = "x" };
        var started = DateTimeOffset.UnixEpoch.AddMinutes(5);
        var completion = new JobCompletion(
            Row(9, started), JobState.Scheduled, null, DateTimeOffset.UnixEpoch.AddHours(1), error, TimeSpan.Zero, Attempt: 1, MetadataUpdates: """{"snoozes":1}""");
        var driver = new FakeDriver();
        await using var completer = JobCompleter.Create(CompleterKind.Inline, driver);

        await completer.CompleteAsync(completion, Ct);

        var p = Assert.Single(Assert.Single(driver.Batches));
        Assert.Equal(
            (9L, JobState.Scheduled, (int?)1, error, (DateTimeOffset?)null, """{"snoozes":1}""", (DateTimeOffset?)DateTimeOffset.UnixEpoch.AddHours(1)),
            (p.Id, p.State, p.Attempt, p.Error, p.FinalizedAt, p.MetadataUpdates, p.ScheduledAt));
        Assert.Equal(((int?)1, (DateTimeOffset?)started), (p.RanAttempt, p.RanAttemptedAt)); // the run that finished
    }

    [Fact]
    public async Task An_outcome_the_database_refuses_is_given_up_and_holds_no_other_back()
    {
        var (driver, time, log) = (new FakeDriver { Refuses = p => p.Id == 5 }, new FakeTimeProvider(), new TestLog());
        var reported = new ConcurrentQueue<long>();
        await using var completer = JobCompleter.Create(
            CompleterKind.Batch, driver, new JobCompleterOptions { MaxBatchSize = 8, RetryMinDelay = Step, RetryMaxDelay = Step }, c => c.ToList().ForEach(j => reported.Enqueue(j.Completion.Job.Id)), time, log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 8; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => log.Count(2206) == 1);
        await completer.CompleteAsync(Completion(9), Ct); // a later batch is not held back
        await AdvanceUntil(time, () => reported.Contains(9));

        Assert.Equal([1L, 2L, 3L, 4L, 6L, 7L, 8L, 9L], driver.Batches.SelectMany(b => b).Select(p => p.Id).Order());
        Assert.Equal([1L, 2L, 3L, 4L, 6L, 7L, 8L, 9L], reported.Order());
        Assert.Contains("job 5 (k), which ended as Completed", Assert.Single(log.Events, e => e.Id == 2206).Message, StringComparison.Ordinal);
        Assert.Equal(0, log.Count(2205));
        Assert.Equal(3, log.Count(2204)); // 8, then 4, then 2
    }

    [Theory]
    [InlineData(nameof(CompleterKind.Batch))]
    [InlineData(nameof(CompleterKind.Async))]
    [InlineData(nameof(CompleterKind.Inline))]
    public async Task An_outcome_whose_error_the_database_refuses_is_stored_with_a_note_in_its_place(string kind)
    {
        var (driver, time, log) = (new FakeDriver { Refuses = p => p.Error?.Error.Contains("bad text", StringComparison.Ordinal) == true }, new FakeTimeProvider(), new TestLog());
        var reported = new ConcurrentQueue<CompletedJob>();
        await using var completer = JobCompleter.Create(
            Enum.Parse<CompleterKind>(kind), driver, new JobCompleterOptions { RetryMinDelay = Step, RetryMaxDelay = Step }, c => c.ToList().ForEach(reported.Enqueue), time, log.For<JobCompleter>());
        await completer.StartAsync(Ct);
        var error = new AttemptError { At = DateTimeOffset.UnixEpoch, Attempt = 1, Error = "bad text", Trace = "bad text at X" };

        var complete = completer.CompleteAsync(Completion(1) with { State = JobState.Retryable, FinalizedAt = null, Error = error }, Ct).AsTask();
        await AdvanceUntil(time, () => !reported.IsEmpty);
        await complete;

        var stored = Assert.Single(Assert.Single(driver.Batches));
        Assert.Equal((1L, JobState.Retryable, JobCompleter.RefusedErrorMessage, null), (stored.Id, stored.State, stored.Error!.Error, stored.Error.Trace));
        Assert.Equal((error.At, 1), (stored.Error.At, stored.Error.Attempt));
        Assert.Same(stored.Error, Assert.Single(reported).Completion.Error); // subscribers see what was stored
        Assert.Contains("bad text", Assert.Single(log.Events, e => e.Id == 2205).Message, StringComparison.Ordinal);
        Assert.Equal(0, log.Count(2206));
    }

    /// <summary>
    /// The probe changes no row, so it succeeds through a deadlock, a lock timeout or a full disk. An error the driver
    /// says will pass must never lead to an outcome being given up, however long it lasts.
    /// </summary>
    [Fact]
    public async Task An_error_that_passes_never_splits_a_batch_or_gives_an_outcome_up()
    {
        var driver = new FakeDriver { FailNext = 20, Failure = () => new TimeoutException("deadlock victim"), ProbeAlwaysSucceeds = true, Classify = Kind };
        var (time, log) = (new FakeTimeProvider(), new TestLog());
        var options = new JobCompleterOptions { RetryMinDelay = Step, RetryMaxDelay = Step };
        await using var completer = JobCompleter.Create(CompleterKind.Batch, driver, options, null, time, log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 4; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => driver.Batches.Count == 1);

        Assert.Equal([1L, 2L, 3L, 4L], driver.Batches[0].Select(p => p.Id)); // whole, once the error has passed
        Assert.Equal(0, driver.Probes);
        Assert.Equal((20, 0, 0, 0), (log.Count(2200), log.Count(2204), log.Count(2205), log.Count(2206)));
    }

    [Fact]
    public async Task An_outcome_whose_data_the_database_refuses_is_found_without_waiting_or_probing()
    {
        var driver = new FakeDriver { Refuses = p => p.Id == 3, Refusal = () => new FormatException("bad data"), Classify = Kind };
        var (time, log) = (new FakeTimeProvider(), new TestLog());
        await using var completer = JobCompleter.Create(CompleterKind.Batch, driver, new JobCompleterOptions { MaxBatchSize = 4 }, null, time, log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 4; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => driver.Batches.Count == 2);

        Assert.Equal([[1L, 2L], [4L]], driver.Batches.Select(b => b.Select(p => p.Id).ToArray()));
        Assert.Equal((5, 0), (driver.Calls, driver.Probes)); // 4, then 1-2, 3-4, 3 and 4: each failure split the batch at once
        Assert.Equal((2, 1), (log.Count(2204), log.Count(2206)));
    }

    /// <summary>
    /// The driver cannot place the error, and the probe cannot rule out one that passes. One outcome is given up only
    /// after <see cref="JobCompleter.GiveUpAfterRefusals"/> rounds, a retry delay apart.
    /// </summary>
    [Theory]
    [InlineData(JobCompleter.GiveUpAfterRefusals - 1, true)]
    [InlineData(JobCompleter.GiveUpAfterRefusals, false)]
    public async Task One_outcome_is_given_up_only_after_several_rounds_of_an_error_the_driver_cannot_place(int rounds, bool stored)
    {
        // Tries 1 and 2 fail; from try 3 on, each round is a failure, a probe and another failure.
        var driver = new FakeDriver { FailNext = 2 + (2 * rounds), ProbeAlwaysSucceeds = true };
        var (time, log) = (new FakeTimeProvider(), new TestLog());
        var options = new JobCompleterOptions { RetryMinDelay = Step, RetryMaxDelay = Step };
        await using var completer = JobCompleter.Create(CompleterKind.Inline, driver, options, null, time, log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        var complete = completer.CompleteAsync(Completion(1), Ct).AsTask();
        await AdvanceUntil(time, () => complete.IsCompleted);
        await complete;

        Assert.Equal(stored ? 1 : 0, driver.Batches.Count);
        Assert.Equal(stored ? 0 : 1, log.Count(2206));
        Assert.Equal(rounds, driver.Probes);
    }

    [Fact]
    public async Task An_outage_never_splits_a_batch_or_gives_an_outcome_up()
    {
        var (driver, time, log) = (new FakeDriver { FailNext = 10 }, new FakeTimeProvider(), new TestLog());
        var options = new JobCompleterOptions { RetryMinDelay = Step, RetryMaxDelay = Step };
        await using var completer = JobCompleter.Create(CompleterKind.Batch, driver, options, null, time, log.For<JobCompleter>());
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 4; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => driver.Batches.Count == 1);

        Assert.Equal([1L, 2L, 3L, 4L], driver.Batches[0].Select(p => p.Id)); // whole, once the database is back
        Assert.Equal(10 / JobCompleter.ProbeAfterFailures, driver.Probes);
        Assert.Equal((10, 0, 0, 0), (log.Count(2200), log.Count(2204), log.Count(2205), log.Count(2206)));
    }

    [Fact]
    public async Task Failed_writes_splits_and_an_outcome_that_is_given_up_are_counted()
    {
        var (driver, time) = (new FakeDriver { Refuses = p => p.Id == 5 }, new FakeTimeProvider());
        using var recorder = new MetricsRecorder();
        var reported = new ConcurrentQueue<long>();
        await using var completer = JobCompleter.Create(
            CompleterKind.Batch,
            driver,
            new JobCompleterOptions { MaxBatchSize = 8, RetryMinDelay = Step, RetryMaxDelay = Step },
            c => c.ToList().ForEach(j => reported.Enqueue(j.Completion.Job.Id)),
            time,
            metrics: new KopiMetrics(recorder, "testdb"));
        await completer.StartAsync(Ct);

        for (long id = 1; id <= 8; id++)
        {
            await completer.CompleteAsync(Completion(id), Ct);
        }

        await AdvanceUntil(time, () => recorder.Of("kopi.completions.abandoned").Count == 1);
        await AdvanceUntil(time, () => reported.Count == 7);

        Assert.Equal(new RecordedMetric("kopi.completions.abandoned", 1, "db.system.name=testdb,reason=refused"), Assert.Single(recorder.Of("kopi.completions.abandoned")));
        Assert.Equal(3, recorder.Totals("kopi.completions.batch_splits")["db.system.name=testdb"]); // 8, then 4, then 2
        var failures = Assert.Single(recorder.Totals("kopi.completions.write_failures"));
        Assert.Equal("db.system.name=testdb,error.class=unknown,error.type=System.InvalidOperationException", failures.Key);
        Assert.Equal(driver.Calls - driver.Batches.Count, failures.Value);
        Assert.Equal((0, TimeSpan.Zero), (completer.Pending, completer.OldestPendingAge));
    }

    [Theory]
    [InlineData("Batch")]
    [InlineData("Async")]
    public async Task Outcomes_are_pending_and_age_for_as_long_as_their_writes_fail(string kind)
    {
        var driver = new FakeDriver { FailNext = int.MaxValue, Failure = () => new TimeoutException("read-only"), Classify = Kind };
        var time = new FakeTimeProvider();
        using var recorder = new MetricsRecorder();
        await using var completer = JobCompleter.Create(
            Enum.Parse<CompleterKind>(kind), driver, new JobCompleterOptions { RetryMinDelay = Step, RetryMaxDelay = Step }, null, time, metrics: new KopiMetrics(recorder, null));
        await completer.StartAsync(Ct);
        var none = completer.GetHealth();

        await completer.CompleteAsync(Completion(1) with { CompletingTimestamp = time.GetTimestamp() }, Ct);
        time.Advance(TimeSpan.FromSeconds(30));
        await completer.CompleteAsync(Completion(2) with { CompletingTimestamp = time.GetTimestamp() }, Ct);
        await AdvanceUntil(time, () => driver.Calls >= 4);
        time.Advance(TimeSpan.FromSeconds(40));
        var failing = completer.GetHealth();

        driver.FailNext = 0;
        await AdvanceUntil(time, () => completer.Pending == 0);
        var stored = completer.GetHealth();

        Assert.Equal(new CompleterHealth(0, TimeSpan.Zero, 0, null), none);
        Assert.Equal(2, failing.Pending);
        Assert.InRange(failing.OldestPendingAge, TimeSpan.FromSeconds(70), TimeSpan.FromSeconds(80)); // the first one's, not the second's
        Assert.True(failing.FailedWrites >= 4);
        Assert.IsType<TimeoutException>(failing.LastError);
        Assert.Equal(new CompleterHealth(0, TimeSpan.Zero, 0, null), stored);
        Assert.Equal("error.class=transient,error.type=System.TimeoutException", Assert.Single(recorder.Totals("kopi.completions.write_failures")).Key);
        Assert.Empty(recorder.Of("kopi.completions.abandoned"));
    }

    [Theory]
    [InlineData("Batch")]
    [InlineData("Async")]
    public async Task Outcomes_that_a_hard_stop_abandons_are_counted_and_no_longer_pending(string kind)
    {
        var (driver, time) = (new FakeDriver { FailNext = int.MaxValue }, new FakeTimeProvider());
        using var recorder = new MetricsRecorder();
        var completer = JobCompleter.Create(Enum.Parse<CompleterKind>(kind), driver, null, null, time, metrics: new KopiMetrics(recorder, null));
        await completer.StartAsync(Ct);
        await completer.CompleteAsync(Completion(1), Ct);
        await completer.CompleteAsync(Completion(2), Ct);
        await AdvanceUntil(time, () => driver.Calls >= 2 && completer.Pending == 2);

        await completer.DisposeAsync();

        Assert.Equal(2, Assert.Single(recorder.Totals("kopi.completions.abandoned"), t => t.Key == "reason=stopped").Value);
        Assert.Equal(0, completer.Pending);
    }

    [Fact]
    public async Task A_metrics_listener_that_throws_does_not_stop_the_completer()
    {
        var (driver, time) = (new FakeDriver { FailNext = 2 }, new FakeTimeProvider());
        using var recorder = new MetricsRecorder { Throws = "kopi.completions.write_failures" };
        await using var completer = JobCompleter.Create(
            CompleterKind.Batch, driver, new JobCompleterOptions { RetryMinDelay = Step, RetryMaxDelay = Step }, null, time, metrics: new KopiMetrics(recorder, null));
        await completer.StartAsync(Ct);

        await completer.CompleteAsync(Completion(1), Ct);
        await AdvanceUntil(time, () => driver.Batches.Count == 1);

        Assert.Equal(3, driver.Calls);
    }

    private static JobCompleter Batch(
        FakeDriver driver, FakeTimeProvider time, JobCompleterOptions? options = null, Action<IReadOnlyList<CompletedJob>>? onCompleted = null) =>
        JobCompleter.Create(CompleterKind.Batch, driver, options, onCompleted, time);

    private static JobCompletion Completion(long id) =>
        new(Row(id), JobState.Completed, DateTimeOffset.UnixEpoch, null, null, TimeSpan.Zero);

    private static JobRow Row(long id, DateTimeOffset? attemptedAt = null) => new()
    {
        Id = id, Kind = "k", Queue = "q", State = JobState.Running, Priority = 1, ArgsJson = "{}", MetadataJson = "{}", Tags = [],
        Attempt = 1, MaxAttempts = 25, CreatedAt = DateTimeOffset.UnixEpoch, ScheduledAt = DateTimeOffset.UnixEpoch, AttemptedAt = attemptedAt,
    };

    private static async Task Until(Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 10 s.");
            await Task.Delay(5, Ct);
        }
    }

    private static DriverErrorKind Kind(Exception e) => e switch
    {
        TimeoutException => DriverErrorKind.Transient,
        FormatException => DriverErrorKind.Data,
        _ => DriverErrorKind.Unknown,
    };

    private static async Task AdvanceUntil(FakeTimeProvider time, Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 10 s.");
            await Task.Delay(5, Ct);
            if (!condition())
            {
                time.Advance(Step);
            }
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

    /// <summary>Records each write; jobs 1..999 exist and are running unless <see cref="StoredState"/> says otherwise.</summary>
    private sealed class FakeDriver : IKopiDriver, IKopiExecutor
    {
        private readonly Lock _lock = new();
        private readonly List<IReadOnlyList<JobSetStateParams>> _batches = [];
        private readonly List<DateTimeOffset> _callTimes = [];
        private int _calls;
        private int _probes;

        public int? MaxRowsPerStatement { get; init; }

        public int FailNext { get; set; }

        /// <summary>The database is up, but a write with an outcome like this always fails.</summary>
        public Func<JobSetStateParams, bool>? Refuses { get; init; }

        /// <summary>What a refused write throws.</summary>
        public Func<Exception> Refusal { get; init; } = () => new InvalidOperationException("refused");

        /// <summary>What a write throws while <see cref="FailNext"/> counts down.</summary>
        public Func<Exception> Failure { get; init; } = () => new InvalidOperationException("database down");

        /// <summary>Only real writes fail while <see cref="FailNext"/> counts down: the probe, which changes no row, succeeds.</summary>
        public bool ProbeAlwaysSucceeds { get; init; }

        /// <summary>The driver's word on an error. Default: it cannot tell.</summary>
        public Func<Exception, DriverErrorKind>? Classify { get; init; }

        /// <summary>How often the completer asked whether the database takes outcomes; not among <see cref="Calls"/>.</summary>
        public int Probes => Volatile.Read(ref _probes);

        /// <summary>Return the rows in descending ID order, unlike the real drivers.</summary>
        public bool Unordered { get; init; }

        public Task? Gate { get; set; }

        public TimeProvider Clock { get; set; } = TimeProvider.System;

        public ConcurrentDictionary<long, JobState> StoredState { get; } = new();

        public int Calls => Volatile.Read(ref _calls);

        public IReadOnlyList<IReadOnlyList<JobSetStateParams>> Batches
        {
            get
            {
                lock (_lock)
                {
                    return [.. _batches];
                }
            }
        }

        public IReadOnlyList<DateTimeOffset> CallTimes
        {
            get
            {
                lock (_lock)
                {
                    return [.. _callTimes];
                }
            }
        }

        public DriverCapabilities Capabilities => new() { ListenNotify = false, BulkCopy = false, MaxRowsPerStatement = MaxRowsPerStatement };

        public IKopiExecutor GetExecutor() => this;

        public IKopiExecutor GetExecutor(DbTransaction transaction) => throw new NotSupportedException();

        public KopiQueue.Migrations.KopiMigrator CreateMigrator(Microsoft.Extensions.Logging.ILoggerFactory? loggerFactory = null) =>
            throw new NotSupportedException();

        public IKopiListener? CreateListener() => null;

        public DriverErrorKind ClassifyError(Exception exception) => Classify?.Invoke(exception) ?? DriverErrorKind.Unknown;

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

        public async Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken)
        {
            if (jobs is [{ Id: < 0 }])
            {
                // The completer asking whether the database takes outcomes: no while it is down, and no job changes.
                Interlocked.Increment(ref _probes);
                lock (_lock)
                {
                    return FailNext > 0 && !ProbeAlwaysSucceeds ? throw new InvalidOperationException("database down") : [];
                }
            }

            Interlocked.Increment(ref _calls);
            lock (_lock)
            {
                _callTimes.Add(Clock.GetUtcNow());
            }

            if (Gate is { } gate)
            {
                await gate.WaitAsync(cancellationToken);
            }

            lock (_lock)
            {
                if (FailNext > 0)
                {
                    FailNext--;
                    throw Failure();
                }

                if (Refuses is { } refuses && jobs.Any(refuses))
                {
                    throw Refusal();
                }

                _batches.Add([.. jobs]);
            }

            var stored = jobs.Where(j => j.Id < 1000);
            return [.. (Unordered ? stored.OrderByDescending(j => j.Id) : stored.OrderBy(j => j.Id)).Select(j =>
            {
                var row = Row(j.Id);
                return new JobRow
                {
                    Id = row.Id, Kind = row.Kind, Queue = row.Queue, State = StoredState.GetValueOrDefault(j.Id, j.State), Priority = row.Priority,
                    ArgsJson = row.ArgsJson, MetadataJson = row.MetadataJson, Tags = row.Tags, Attempt = row.Attempt, MaxAttempts = row.MaxAttempts,
                    CreatedAt = row.CreatedAt, ScheduledAt = row.ScheduledAt,
                };
            })];
        }

        public Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}

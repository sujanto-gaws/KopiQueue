using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Conformance;

/// <summary>Completion cases (plan task 2.6: FR-EXE-06, NFR-REL-03; design §5.3, §5.8).</summary>
public abstract partial class DriverConformanceTests<TFixture>
{
    private static readonly DateTimeOffset Later = new(2031, 2, 3, 4, 5, 6, TimeSpan.Zero);

    [Fact]
    public async Task Complete_finalises_running_jobs_and_keeps_their_attempt_and_errors()
    {
        var (executor, tx, jobs) = await RunningAsync(1);
        await using var _ = tx;
        var finalized = Microseconds(DateTimeOffset.UtcNow);

        var row = Assert.Single(await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = jobs[0].Id, State = JobState.Completed, FinalizedAt = finalized }], Ct));

        Assert.Equal((jobs[0].Id, JobState.Completed, finalized, 1), (row.Id, row.State, row.FinalizedAt!.Value, row.Attempt));
        Assert.Empty(row.Errors);
        Assert.Equal(jobs[0].ScheduledAt, row.ScheduledAt);
        Assert.Equal(row.State, (await executor.JobGetByIdAsync(row.Id, Ct))!.State);
    }

    [Fact]
    public async Task A_failed_attempt_appends_its_error_and_reschedules_the_job()
    {
        var (executor, tx, jobs) = await RunningAsync(2);
        await using var _ = tx;
        var at = Microseconds(DateTimeOffset.UtcNow);
        var withTrace = new AttemptError { At = at, Attempt = 1, Error = "boom \"quoted\" ü", Trace = "at Worker.WorkAsync()\n  at Executor" };
        var withoutTrace = new AttemptError { At = at, Attempt = 1, Error = "timed out" };

        var rows = await executor.JobSetStateIfRunningManyAsync(
            [
                new JobSetStateParams { Id = jobs[0].Id, State = JobState.Retryable, Error = withTrace, ScheduledAt = Later },
                new JobSetStateParams { Id = jobs[1].Id, State = JobState.Discarded, Error = withoutTrace, FinalizedAt = at },
            ],
            Ct);

        Assert.Equal([jobs[0].Id, jobs[1].Id], rows.Select(r => r.Id));
        Assert.Equal((JobState.Retryable, Later, (DateTimeOffset?)null), (rows[0].State, rows[0].ScheduledAt, rows[0].FinalizedAt));
        Assert.Equal([withTrace], rows[0].Errors);
        Assert.Equal((JobState.Discarded, at), (rows[1].State, rows[1].FinalizedAt!.Value));
        Assert.Equal([withoutTrace], rows[1].Errors);
    }

    [Fact]
    public async Task An_outcome_can_set_the_attempt_and_merge_metadata()
    {
        var (executor, tx, jobs) = await RunningAsync(1, metadata: """{"tenant": "a", "snoozes": 1}""");
        await using var _ = tx;

        var row = Assert.Single(await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = jobs[0].Id, State = JobState.Scheduled, Attempt = 0, ScheduledAt = Later, MetadataUpdates = """{"snoozes": 2}""" }],
            Ct));

        Assert.Equal((JobState.Scheduled, 0, Later), (row.State, row.Attempt, row.ScheduledAt));
        Assert.Equal("a", Metadata(row, "tenant"));
        Assert.Equal("2", Metadata(row, "snoozes"));
        Assert.Empty(row.Errors);
    }

    [Fact]
    public async Task A_job_that_is_no_longer_running_is_returned_unchanged_except_for_merged_metadata()
    {
        var (executor, tx, jobs) = await RunningAsync(2);
        await using var _ = tx;
        var at = Microseconds(DateTimeOffset.UtcNow);
        await executor.JobSetStateIfRunningManyAsync([new JobSetStateParams { Id = jobs[0].Id, State = JobState.Completed, FinalizedAt = at }], Ct);
        var available = (await executor.JobInsertManyAsync([Job(UniqueKind(), UniqueQueue())], Ct))[0].Job;

        var rows = await executor.JobSetStateIfRunningManyAsync(
            [
                new JobSetStateParams { Id = jobs[0].Id, State = JobState.Retryable, Error = new AttemptError { At = at, Attempt = 1, Error = "late" }, ScheduledAt = Later },
                new JobSetStateParams { Id = available.Id, State = JobState.Completed, FinalizedAt = at, MetadataUpdates = """{"note": "kept"}""" },
            ],
            Ct);

        Assert.Equal((JobState.Completed, at), (rows[0].State, rows[0].FinalizedAt!.Value));
        Assert.Empty(rows[0].Errors);
        Assert.Equal((JobState.Available, (DateTimeOffset?)null), (rows[1].State, rows[1].FinalizedAt));
        Assert.Equal("kept", Metadata(rows[1], "note"));
    }

    /// <summary>
    /// The stress suite (task 7.2) found this: during an outage longer than the rescue threshold, a client could not write
    /// an attempt's outcome. The rescuer took the job, another client fetched it again, and then the late outcome made the
    /// running job available, so a third client ran it at the same time.
    /// </summary>
    [Fact]
    public async Task An_outcome_of_an_attempt_that_was_superseded_changes_nothing()
    {
        var (executor, tx, jobs) = await RunningAsync(1);
        await using var _ = tx;
        var at = Microseconds(DateTimeOffset.UtcNow);
        var job = jobs[0];

        // Rescued, as the rescuer would, and fetched again: attempt 2 runs.
        await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = job.Id, State = JobState.Available, RanAttempt = 1, Error = new AttemptError { At = at, Attempt = 1, Error = "rescued" } }],
            Ct);
        var again = Assert.Single(await executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = job.Queue, Max = 1, ClientId = "d" }, Ct));
        Assert.Equal((job.Id, 2), (again.Id, again.Attempt));

        // Attempt 1's outcome, late: nothing changes, not even metadata.
        var stale = Assert.Single(await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams
            {
                Id = job.Id, State = JobState.Retryable, RanAttempt = 1, ScheduledAt = Later, MetadataUpdates = """{"late": true}""",
                Error = new AttemptError { At = at, Attempt = 1, Error = "late" },
            }],
            Ct));
        Assert.Equal((JobState.Running, 2, 1), (stale.State, stale.Attempt, stale.Errors.Count));
        Assert.Null(Metadata(stale, "late"));

        // Attempt 2's outcome applies.
        var done = Assert.Single(await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = job.Id, State = JobState.Completed, RanAttempt = 2, FinalizedAt = at }], Ct));
        Assert.Equal((JobState.Completed, at), (done.State, done.FinalizedAt!.Value));
    }

    /// <summary>
    /// The 72-hour soak (task 7.2) found this on both databases: a snooze was committed, but the session was killed before
    /// the reply came, so the completer wrote it again. A snooze doesn't count the attempt, so by then the job could be
    /// running again with the same attempt number, and the second write made it available while it ran: a third run
    /// started alongside, or after it, on the same attempt. An interrupted attempt doesn't count either.
    /// </summary>
    [Fact]
    public async Task An_outcome_written_again_after_its_job_was_fetched_again_on_the_same_attempt_changes_nothing()
    {
        // Not in a transaction: as a client fetches. The test after this one runs the same job twice inside one.
        var executor = (await IsolatedSchemaAsync()).Driver.GetExecutor();
        var queue = UniqueQueue();
        var job = await StartOneAsync(executor, UniqueKind(), queue);
        var snooze = new JobSetStateParams
        {
            Id = job.Id, State = JobState.Available, Attempt = 0, RanAttempt = 1, RanAttemptedAt = job.AttemptedAt,
            ScheduledAt = Microseconds(DateTimeOffset.UtcNow.AddMinutes(-1)), MetadataUpdates = """{"snoozes": 1}""",
        };

        var snoozed = Assert.Single(await executor.JobSetStateIfRunningManyAsync([snooze], Ct));
        Assert.Equal((JobState.Available, 0), (snoozed.State, snoozed.Attempt));
        var again = Assert.Single(await executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = queue, Max = 1, ClientId = "c2" }, Ct));
        Assert.Equal((job.Id, 1), (again.Id, again.Attempt));
        Assert.NotEqual(job.AttemptedAt, again.AttemptedAt);

        // The snooze, written again: the second run goes on, and no one else can fetch the job.
        var stale = Assert.Single(await executor.JobSetStateIfRunningManyAsync([snooze], Ct));
        Assert.Equal((JobState.Running, 1, again.AttemptedAt), (stale.State, stale.Attempt, stale.AttemptedAt));
        Assert.Empty(await executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = queue, Max = 1, ClientId = "c3" }, Ct));

        // The second run's outcome applies.
        var at = Microseconds(DateTimeOffset.UtcNow);
        var done = Assert.Single(await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = job.Id, State = JobState.Completed, RanAttempt = 1, RanAttemptedAt = again.AttemptedAt, FinalizedAt = at }],
            Ct));
        Assert.Equal((JobState.Completed, at), (done.State, done.FinalizedAt!.Value));
    }

    /// <summary>
    /// The same, when the database's clock gives both runs one time. In a caller's transaction PostgreSQL's
    /// <c>now()</c> stands still, so a job run twice there, as the worker test harness can, would get the same
    /// <c>attempted_at</c> twice; a clock set back, or one that has not ticked, can do the same outside one. A fetch must
    /// move <c>attempted_at</c> forward whatever the clock says.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_job_run_again_in_the_same_transaction_gets_a_later_attempted_at_and_the_first_runs_outcome_no_longer_applies(bool harness)
    {
        var schema = await MigratedAsync();
        await using var tx = await schema.BeginTransactionAsync(Ct);
        var executor = schema.Driver.GetExecutor(tx.Transaction);
        var queue = UniqueQueue();
        var id = (await executor.JobInsertManyAsync([Job(UniqueKind(), queue)], Ct)).Single().Job.Id;
        async Task<JobRow> StartAsync(string client) => harness
            ? (await executor.JobStartAsync(new JobStartParams { Id = id, ClientId = client }, Ct))!
            : Assert.Single(await executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = queue, Max = 1, ClientId = client }, Ct));

        var first = await StartAsync("c1");
        var snooze = new JobSetStateParams
        {
            Id = id, State = JobState.Available, Attempt = 0, RanAttempt = 1, RanAttemptedAt = first.AttemptedAt,
            ScheduledAt = Microseconds(DateTimeOffset.UtcNow.AddMinutes(-1)),
        };
        Assert.Equal(JobState.Available, Assert.Single(await executor.JobSetStateIfRunningManyAsync([snooze], Ct)).State);
        var second = await StartAsync("c2");

        Assert.Equal((1, 1), (first.Attempt, second.Attempt));
        Assert.True(second.AttemptedAt > first.AttemptedAt, $"The second run's attempted_at ({second.AttemptedAt:O}) is not after the first's ({first.AttemptedAt:O}).");

        // The first run's snooze, written again, leaves the second run alone.
        var stale = Assert.Single(await executor.JobSetStateIfRunningManyAsync([snooze], Ct));
        Assert.Equal((JobState.Running, second.AttemptedAt), (stale.State, stale.AttemptedAt));
    }

    /// <summary>
    /// An exception's message can hold any character. One the database's JSON cannot hold must not make the outcome
    /// impossible to store: the completer would try it for ever.
    /// </summary>
    [Theory]
    [InlineData("nul \0 inside")]
    [InlineData("lone high \ud83d surrogate")]
    [InlineData("lone low \udc00 surrogate")]
    public async Task An_error_with_a_character_json_cannot_hold_is_stored(string message)
    {
        var (executor, tx, jobs) = await RunningAsync(1);
        await using var _ = tx;
        var error = new AttemptError { At = Microseconds(DateTimeOffset.UtcNow), Attempt = 1, Error = message, Trace = message };

        var row = Assert.Single(await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = jobs[0].Id, State = JobState.Retryable, Error = error, ScheduledAt = Later }], Ct));

        Assert.Equal(JobState.Retryable, row.State);
        var stored = Assert.Single(row.Errors);
        Assert.Equal(message.Length, stored.Error.Length); // each such character is kept or replaced by one other
        Assert.Equal((message[..4], message[^5..]), (stored.Error[..4], stored.Error[^5..]));
    }

    /// <summary>
    /// The completer writes an outcome for job -1 to ask whether the database takes outcomes at all, before it decides
    /// that a batch which keeps failing holds an outcome the database refuses.
    /// </summary>
    [Fact]
    public async Task An_outcome_for_job_minus_one_changes_nothing_and_returns_no_row()
    {
        var (executor, tx, jobs) = await RunningAsync(1);
        await using var _ = tx;

        var rows = await executor.JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = -1, State = JobState.Completed, RanAttempt = 0, FinalizedAt = DateTimeOffset.UnixEpoch }], Ct);

        Assert.Empty(rows);
        Assert.Equal(JobState.Running, (await executor.JobGetByIdAsync(jobs[0].Id, Ct))!.State);
    }

    [Fact]
    public async Task A_job_cancelled_while_running_is_cancelled_instead_of_run_again()
    {
        var (executor, tx, jobs) = await RunningAsync(4, metadata: """{"cancel_attempted_at": "2026-11-26T00:00:00Z"}""");
        await using var _ = tx;
        var at = Microseconds(DateTimeOffset.UtcNow);
        var error = new AttemptError { At = at, Attempt = 1, Error = "interrupted" };

        var rows = await executor.JobSetStateIfRunningManyAsync(
            [
                new JobSetStateParams { Id = jobs[0].Id, State = JobState.Retryable, Error = error, ScheduledAt = Later },
                new JobSetStateParams { Id = jobs[1].Id, State = JobState.Available, Attempt = 0, ScheduledAt = Later },
                new JobSetStateParams { Id = jobs[2].Id, State = JobState.Scheduled, Attempt = 0, ScheduledAt = Later },
                new JobSetStateParams { Id = jobs[3].Id, State = JobState.Completed, FinalizedAt = at },
            ],
            Ct);

        Assert.All(rows.Take(3), row =>
        {
            Assert.Equal((JobState.Cancelled, 1), (row.State, row.Attempt));
            Assert.NotNull(row.FinalizedAt);
            Assert.NotEqual(Later, row.ScheduledAt);
        });
        Assert.Equal([error], rows[0].Errors);
        Assert.Equal((JobState.Completed, at), (rows[3].State, rows[3].FinalizedAt!.Value));
    }

    [Fact]
    public async Task Missing_jobs_are_left_out_and_rows_come_back_in_id_order()
    {
        var (executor, tx, jobs) = await RunningAsync(3);
        await using var _ = tx;
        var at = Microseconds(DateTimeOffset.UtcNow);

        var rows = await executor.JobSetStateIfRunningManyAsync(
            [.. new[] { jobs[2].Id, long.MaxValue, jobs[0].Id, jobs[1].Id }.Select(id => new JobSetStateParams { Id = id, State = JobState.Completed, FinalizedAt = at })],
            Ct);

        Assert.Equal(jobs.Select(j => j.Id), rows.Select(r => r.Id));
        Assert.Empty(await executor.JobSetStateIfRunningManyAsync([], Ct));
    }

    [Theory]
    [InlineData(JobState.Running)]
    [InlineData(JobState.Pending)]
    public async Task An_outcome_cannot_set_running_or_pending(JobState state)
    {
        var schema = await MigratedAsync();

        await Assert.ThrowsAsync<ArgumentException>(() => schema.Driver.GetExecutor().JobSetStateIfRunningManyAsync(
            [new JobSetStateParams { Id = 1, State = state }], Ct));
    }

    /// <summary>Inserts <paramref name="count"/> jobs in a caller transaction and fetches them, so they are running.</summary>
    private async Task<(IKopiExecutor Executor, CallerTransaction Transaction, IReadOnlyList<JobRow> Jobs)> RunningAsync(int count, string metadata = "{}")
    {
        var schema = await MigratedAsync();
        var tx = await schema.BeginTransactionAsync(Ct);
        var executor = schema.Driver.GetExecutor(tx.Transaction);
        var queue = UniqueQueue();
        var kind = UniqueKind();
        await executor.JobInsertManyAsync(
            [.. Enumerable.Range(0, count).Select(_ => new JobInsertParams
            {
                Kind = kind, ArgsJson = "{}", Queue = queue, State = JobState.Available, Priority = 1, MaxAttempts = 25, MetadataJson = metadata,
            })],
            Ct);
        var jobs = await executor.JobGetAvailableAsync(new JobGetAvailableParams { Queue = queue, Max = count, ClientId = "c" }, Ct);
        Assert.Equal(count, jobs.Count);
        return (executor, tx, jobs);
    }

    private static string? Metadata(JobRow row, string key)
    {
        using var json = System.Text.Json.JsonDocument.Parse(row.MetadataJson);
        return json.RootElement.TryGetProperty(key, out var value) ? value.ToString() : null;
    }
}

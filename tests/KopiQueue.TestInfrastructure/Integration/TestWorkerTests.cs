using System.Data.Common;
using System.Text.Json.Nodes;
using KopiQueue.Testing;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// The worker test harness on a real database (plan task 6.6: FR-TST-02): new and stored jobs in the caller's
/// transaction, and the same results as without a database.
/// </summary>
public abstract class TestWorkerTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_job_is_inserted_run_and_stored_in_the_callers_transaction(bool commit)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver, new KopiClientOptions { ClientId = "web-1" });
        JobRow? seen = null;
        long other;
        long id;

        await using (var caller = await schema.BeginTransactionAsync(Ct))
        {
            var tx = caller.Transaction;
            other = (await client.InsertAsync(new HarnessArgs("other"), tx, cancellationToken: Ct)).Job.Id; // must not run instead
            var worker = TestWorker.Create(
                new DelegateWorker(async (job, ct) =>
                {
                    seen = job.Row;
                    await client.InsertAsync(new FollowUpArgs(job.Id), tx, cancellationToken: ct); // the worker can share the transaction
                }),
                client);

            var result = await worker.WorkAsync(new HarnessArgs("mine"), tx, new InsertOptions { ScheduledAt = DateTimeOffset.UtcNow.AddHours(1) }, Ct);

            id = result.Job.Id;
            Assert.Equal((TestWorkOutcome.Completed, JobState.Completed, 1), (result.Outcome, result.Job.State, result.Job.Attempt));
            Assert.Equal((id, JobState.Running, 1), (seen!.Id, seen.State, seen.Attempt));
            Assert.Equal(["web-1"], seen.AttemptedBy);
            await client.RequireInsertedAsync<HarnessArgs>(j => j.Id == id && j.Row.State == JobState.Completed, tx, Ct);
            await client.RequireInsertedAsync<HarnessArgs>(j => j.Id == other && j.Row.State == JobState.Available && j.Attempt == 0, tx, Ct);
            await client.RequireInsertedAsync<FollowUpArgs>(j => j.Args.JobId == id, tx, Ct);
            Assert.Null(await client.JobGetAsync(id, Ct)); // not committed
            if (commit)
            {
                await tx.CommitAsync(Ct);
            }
        }

        Assert.Equal(commit ? JobState.Completed : null, (await client.JobGetAsync(id, Ct))?.State);
        Assert.Equal(commit ? JobState.Available : null, (await client.JobGetAsync(other, Ct))?.State);
    }

    [Fact]
    public async Task A_stored_job_runs_attempt_after_attempt()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);
        var inserted = (await client.InsertAsync(new HarnessArgs("a"), new InsertOptions { MaxAttempts = 2 }, Ct)).Job;
        var worker = TestWorker.Create(
            new DelegateWorker((job, _) => throw new InvalidOperationException("boom " + job.Attempt), nextRetry: TimeSpan.FromHours(1)), client);
        await using var caller = await schema.BeginTransactionAsync(Ct);

        var first = await worker.WorkJobAsync(inserted, caller.Transaction, Ct);
        var second = await worker.WorkJobAsync(inserted, caller.Transaction, Ct); // only the ID matters: the row is read again
        var finished = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkJobAsync(inserted, caller.Transaction, Ct));
        await caller.Transaction.RollbackAsync(Ct);

        Assert.Equal((TestWorkOutcome.Failed, JobState.Retryable, 1), (first.Outcome, first.Job.State, first.Job.Attempt));
        Assert.Equal((TestWorkOutcome.Failed, JobState.Discarded, 2), (second.Outcome, second.Job.State, second.Job.Attempt));
        Assert.Equal("boom 2", second.Exception?.Message);
        Assert.Equal(["boom 1", "boom 2"], second.Job.Errors.Select(e => e.Error));
        Assert.Equal($"Job {inserted.Id} is Discarded. Only an available, scheduled or retryable job can run.", finished.Message);
        Assert.Equal((JobState.Available, 0), (await client.JobGetAsync(inserted.Id, Ct)) is { } row ? (row.State, row.Attempt) : default);
    }

    [Fact]
    public async Task A_missing_job_and_a_unique_duplicate_are_refused()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);
        var runs = 0;
        var worker = TestWorker.Create(new DelegateWorker((_, _) => Task.FromResult(runs++)), client);
        var unique = new InsertOptions { Unique = new UniqueOptions { ByArgs = true } };
        await using var caller = await schema.BeginTransactionAsync(Ct);
        var existing = (await client.InsertAsync(new HarnessArgs("a"), caller.Transaction, unique, Ct)).Job;

        var duplicate = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkAsync(new HarnessArgs("a"), caller.Transaction, unique, Ct));
        await client.JobDeleteAsync(existing.Id, caller.Transaction, Ct);
        var missing = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkJobAsync(existing, caller.Transaction, Ct));

        Assert.Contains($"duplicate of unique job {existing.Id}", duplicate.Message, StringComparison.Ordinal);
        Assert.Contains($"Job {existing.Id} does not exist", missing.Message, StringComparison.Ordinal);
        Assert.Equal(0, runs);
    }

    [Fact]
    public async Task A_failure_that_ends_the_transaction_is_not_lost()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);
        await using var caller = await schema.BeginTransactionAsync(Ct);
        var worker = TestWorker.Create(
            new DelegateWorker(async (_, ct) =>
            {
                await caller.Transaction.RollbackAsync(ct);
                throw new InvalidOperationException("boom");
            }),
            client);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkAsync(new HarnessArgs("a"), caller.Transaction, cancellationToken: Ct));

        Assert.StartsWith("The attempt failed (boom), and its outcome could not be stored", error.Message, StringComparison.Ordinal);
        Assert.Equal("boom", Assert.IsType<AggregateException>(error.InnerException).InnerExceptions[0].Message);
    }

    [Theory]
    [InlineData("complete")]
    [InlineData("fail")]
    [InlineData("discard")]
    [InlineData("cancel")]
    [InlineData("snooze")]
    [InlineData("interrupt")]
    [InlineData("fail after a cancel")]
    [InlineData("interrupt after a cancel")]
    [InlineData("complete after a cancel")]
    public async Task Every_outcome_is_the_same_with_and_without_a_database(string how)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);
        var options = new InsertOptions
        {
            MaxAttempts = how == "discard" ? 1 : 5,
            Metadata = how.EndsWith("after a cancel", StringComparison.Ordinal)
                ? new JsonObject { ["cancel_attempted_at"] = "2026-11-29T08:00:00Z", ["snoozes"] = 2 }
                : new JsonObject { ["snoozes"] = 2 },
        };
        await using var caller = await schema.BeginTransactionAsync(Ct);

        var stored = await RunAsync((worker, ct) => worker.WorkAsync(new HarnessArgs("a"), caller.Transaction, options, ct));
        var inMemory = await RunAsync((worker, ct) => worker.WorkAsync(new HarnessArgs("a"), options, ct));

        Assert.Equal(Describe(stored), Describe(inMemory));
        Assert.Equal(Describe(stored.Job), Describe((await client.RequireInsertedAsync<HarnessArgs>(transaction: caller.Transaction, cancellationToken: Ct)).Row));

        async Task<TestWorkResult> RunAsync(Func<TestWorker<HarnessArgs>, CancellationToken, Task<TestWorkResult>> run)
        {
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            var worker = new DelegateWorker(
                async (_, ct) =>
                {
                    switch (how.Split(' ')[0])
                    {
                        case "fail" or "discard":
                            throw new InvalidOperationException("boom");
                        case "cancel":
                            throw JobControl.Cancel("stop");
                        case "snooze":
                            throw JobControl.Snooze(TimeSpan.FromHours(2));
                        case "interrupt":
                            await stop.CancelAsync();
                            await Task.Delay(Timeout.Infinite, ct);
                            break;
                    }
                },
                nextRetry: TimeSpan.FromHours(1));
            return await run(TestWorker.Create(worker, client), stop.Token);
        }

        static string Describe(object value) => value switch
        {
            TestWorkResult result => $"{result.Outcome} {result.Exception?.Message} {Describe(result.Job)}",
            JobRow job =>
                $"{job.State} {job.Attempt}/{job.MaxAttempts} due in {Math.Round((job.ScheduledAt - job.CreatedAt).TotalHours)} h, "
                + $"finalised {job.FinalizedAt is not null}, attempted {job.AttemptedAt is not null}, by {job.AttemptedBy.Count}, "
                + $"errors [{string.Join(", ", job.Errors.Select(e => $"{e.Attempt} {e.Error} {e.Trace is not null}"))}], "
                + $"cancel {Value(job, "cancel_attempted_at")}, snoozes {Value(job, "snoozes")}",
            _ => "",
        };

        static string? Value(JobRow job, string key) => JsonNode.Parse(job.MetadataJson)![key]?.ToJsonString();
    }

    [JobKind("harness")]
    public sealed record HarnessArgs(string Name) : IJobArgs;

    [JobKind("harness_follow_up")]
    public sealed record FollowUpArgs(long JobId) : IJobArgs;

    private sealed class DelegateWorker(Func<Job<HarnessArgs>, CancellationToken, Task> work, TimeSpan? nextRetry = null) : Worker<HarnessArgs>
    {
        public override Task WorkAsync(Job<HarnessArgs> job, CancellationToken cancellationToken) => work(job, cancellationToken);

        public override TimeSpan? NextRetry(Job<HarnessArgs> job) => nextRetry;
    }
}

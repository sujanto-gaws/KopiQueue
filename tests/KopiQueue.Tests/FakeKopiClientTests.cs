using System.Data.Common;
using System.Reflection;
using System.Text.Json.Nodes;
using KopiQueue.Serialization;
using KopiQueue.Testing;
using Microsoft.Extensions.Time.Testing;
using static KopiQueue.Tests.KopiClientTests;

namespace KopiQueue.Tests;

/// <summary>The in-memory insert client (plan task 6.6: FR-TST-03). The shared integration suite compares it with both databases.</summary>
public sealed class FakeKopiClientTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 30, 8, 30, 0, TimeSpan.Zero);
    private static readonly InsertOptions UniqueByArgs = new() { Unique = new UniqueOptions { ByArgs = true } };

    private readonly FakeTimeProvider _time = new(Now);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Jobs_are_inserted_with_their_options_and_the_usual_defaults()
    {
        var kopi = Create();

        var plain = await kopi.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);
        var custom = await kopi.InsertAsync(
            new RebuildIndexArgs("b"),
            new InsertOptions { Queue = "reports", Priority = 2, MaxAttempts = 3, Tags = ["nightly"], Metadata = new JsonObject { ["m"] = 1 }, ScheduledAt = Now.AddHours(1) },
            Ct);

        var row = plain.Job;
        Assert.Equal("a", plain.Args.Index);
        Assert.False(plain.UniqueSkippedAsDuplicate);
        Assert.Equal(("rebuild_index", "default", 1, 25, JobState.Available, 0), (row.Kind, row.Queue, row.Priority, row.MaxAttempts, row.State, row.Attempt));
        Assert.Equal((Now, Now), (row.CreatedAt, row.ScheduledAt));
        Assert.Equal("""{"index":"a"}""", row.ArgsJson);
        row = custom.Job;
        Assert.Equal(("reports", 2, 3, JobState.Scheduled, Now.AddHours(1)), (row.Queue, row.Priority, row.MaxAttempts, row.State, row.ScheduledAt));
        Assert.Equal(["nightly"], row.Tags);
        Assert.Equal(1, JsonNode.Parse(row.MetadataJson)!["m"]!.GetValue<int>());
        Assert.True(custom.Job.Id > plain.Job.Id);
    }

    [Fact]
    public async Task Every_insert_keeps_its_jobs_in_order_with_the_transaction_it_was_given()
    {
        var kopi = Create();
        using var tx = new FakeTransaction();
        using var other = new FakeTransaction();

        var first = await kopi.InsertAsync(new RebuildIndexArgs("1"), cancellationToken: Ct);
        await kopi.InsertAsync(new RebuildIndexArgs("2"), tx, cancellationToken: Ct);
        var many = await kopi.InsertManyAsync([new(new RebuildIndexArgs("3")), new(new ResizeArgs(4))], cancellationToken: Ct);
        await kopi.InsertManyAsync([new(new RebuildIndexArgs("5"))], other, Ct);
        var fast = await kopi.InsertManyFastAsync([new(new RebuildIndexArgs("6")), new(new RebuildIndexArgs("7"))], cancellationToken: Ct);
        var fastInTx = await kopi.InsertManyFastAsync([new(new RebuildIndexArgs("8"))], tx, Ct);

        Assert.Equal((2L, 1L), (fast, fastInTx));
        Assert.Equal(
            ["""{"index":"1"}""", """{"index":"2"}""", """{"index":"3"}""", """{"width":4}""", """{"index":"5"}""", """{"index":"6"}""", """{"index":"7"}""", """{"index":"8"}"""],
            kopi.Inserted.Select(i => i.Job.ArgsJson));
        Assert.Equal<DbTransaction?>([null, tx, null, null, other, null, null, tx], kopi.Inserted.Select(i => i.Transaction));
        Assert.Equal(kopi.Inserted.Skip(2).Take(2).Select(i => i.Job.Id), many.Select(r => r.Job.Id));
        Assert.Same(kopi.Inserted[0].Job, await kopi.JobGetAsync(first.Job.Id, Ct));
        Assert.NotNull(await kopi.JobGetAsync(kopi.Inserted[1].Job.Id, Ct)); // inserted in a transaction
        Assert.Null(await kopi.JobGetAsync(-1, Ct));
    }

    [Fact]
    public async Task A_rollback_is_not_seen()
    {
        var kopi = Create();
        using var tx = new FakeTransaction();
        await kopi.InsertAsync(new RebuildIndexArgs("a"), tx, UniqueByArgs, Ct);

        await tx.RollbackAsync(Ct);

        Assert.Same(tx, Assert.Single(kopi.Inserted).Transaction);
        await kopi.RequireInsertedAsync<RebuildIndexArgs>(cancellationToken: Ct);
        Assert.True((await kopi.InsertAsync(new RebuildIndexArgs("a"), UniqueByArgs, Ct)).UniqueSkippedAsDuplicate); // it still holds its key
    }

    [Fact]
    public async Task Inserted_is_a_copy_and_fakes_do_not_share_jobs()
    {
        var kopi = Create();
        var other = Create();
        await kopi.InsertAsync(new RebuildIndexArgs("a"), UniqueByArgs, Ct);

        var before = kopi.Inserted;
        await kopi.InsertAsync(new RebuildIndexArgs("b"), cancellationToken: Ct);
        var elsewhere = await other.InsertAsync(new RebuildIndexArgs("a"), UniqueByArgs, Ct);

        Assert.Single(before);
        Assert.Equal(2, kopi.Inserted.Count);
        Assert.Single(other.Inserted);
        Assert.False(elsewhere.UniqueSkippedAsDuplicate);
    }

    [Fact]
    public async Task Duplicates_of_unique_jobs_are_skipped_singly_in_a_batch_and_across_transactions()
    {
        var kopi = Create();
        using var tx = new FakeTransaction();
        using var other = new FakeTransaction();

        var first = await kopi.InsertAsync(new RebuildIndexArgs("a"), tx, UniqueByArgs, Ct);
        var again = await kopi.InsertAsync(new RebuildIndexArgs("a"), other, UniqueByArgs, Ct);
        var batch = await kopi.InsertManyAsync(
            [
                new(new RebuildIndexArgs("b"), UniqueByArgs),
                new(new RebuildIndexArgs("a"), UniqueByArgs),
                new(new RebuildIndexArgs("b"), UniqueByArgs),
                new(new RebuildIndexArgs("b")), // not unique
            ],
            cancellationToken: Ct);

        Assert.True(again.UniqueSkippedAsDuplicate);
        Assert.Same(first.Job, again.Job);
        Assert.Equal([false, true, true, false], batch.Select(r => r.UniqueSkippedAsDuplicate));
        Assert.Equal((first.Job.Id, batch[0].Job.Id), (batch[1].Job.Id, batch[2].Job.Id));
        Assert.Equal([first.Job.Id, batch[0].Job.Id, batch[3].Job.Id], kopi.Inserted.Select(i => i.Job.Id));
        Assert.Same(tx, kopi.Inserted[0].Transaction);
    }

    [Fact]
    public async Task A_unique_period_follows_the_clock()
    {
        var kopi = Create();
        var hourly = new InsertOptions { Unique = new UniqueOptions { ByPeriod = TimeSpan.FromHours(1) } };

        var first = await kopi.InsertAsync(new RebuildIndexArgs("a"), hourly, Ct);
        _time.Advance(TimeSpan.FromMinutes(29));
        var sameHour = await kopi.InsertAsync(new RebuildIndexArgs("b"), hourly, Ct);
        _time.Advance(TimeSpan.FromMinutes(1));
        var nextHour = await kopi.InsertAsync(new RebuildIndexArgs("c"), hourly, Ct);

        Assert.Equal((false, true, false), (first.UniqueSkippedAsDuplicate, sameHour.UniqueSkippedAsDuplicate, nextHour.UniqueSkippedAsDuplicate));
        Assert.Equal(Now.AddMinutes(30), nextHour.Job.CreatedAt);
    }

    [Fact]
    public async Task Concurrent_inserts_are_all_kept_and_one_unique_job_wins()
    {
        var kopi = Create();

        var unique = await Task.WhenAll(Enumerable.Range(0, 16).Select(i => Task.Run(
            async () =>
            {
                for (var n = 0; n < 50; n++)
                {
                    await kopi.InsertAsync(new ResizeArgs((i * 50) + n), cancellationToken: Ct);
                    _ = kopi.Inserted;
                }

                return await kopi.InsertAsync(new RebuildIndexArgs("a"), UniqueByArgs, Ct);
            },
            Ct)));

        Assert.Single(unique, r => !r.UniqueSkippedAsDuplicate);
        Assert.Equal(801, kopi.Inserted.Count);
        Assert.Equal(801, kopi.Inserted.Select(i => i.Job.Id).Distinct().Count());
        await kopi.RequireInsertedAsync<RebuildIndexArgs>(cancellationToken: Ct);
    }

    [Fact]
    public async Task An_invalid_insert_is_refused_as_usual_and_inserts_nothing()
    {
        var kopi = Create();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAsync<ArgumentException>(() => kopi.InsertAsync(new RebuildIndexArgs("a"), new InsertOptions { Priority = 9 }, Ct));
        var batch = await Assert.ThrowsAsync<ArgumentException>(
            () => kopi.InsertManyAsync([new(new RebuildIndexArgs("a")), new(new RebuildIndexArgs("b"), new InsertOptions { Priority = 9 })], cancellationToken: Ct));
        await Assert.ThrowsAsync<NotSupportedException>(
            () => kopi.InsertManyFastAsync([new(new RebuildIndexArgs("a")), new(new RebuildIndexArgs("b"), UniqueByArgs)], cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => kopi.InsertAsync(new RebuildIndexArgs("a"), (DbTransaction)null!, cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => kopi.InsertManyAsync([new(new RebuildIndexArgs("a"))], (DbTransaction)null!, Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => kopi.InsertManyFastAsync([new(new RebuildIndexArgs("a"))], (DbTransaction)null!, Ct));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => kopi.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: cancelled.Token));

        Assert.Contains("Job 1: ", batch.Message, StringComparison.Ordinal);
        Assert.Empty(kopi.Inserted);
    }

    [Fact]
    public async Task Insert_middleware_runs_sees_the_transaction_and_can_fail_the_insert()
    {
        var middleware = new TagMiddleware();
        var kopi = Create(middleware);
        using var tx = new FakeTransaction();

        await kopi.InsertAsync(new RebuildIndexArgs("a"), tx, cancellationToken: Ct);
        await kopi.InsertManyFastAsync([new(new RebuildIndexArgs("b"))], cancellationToken: Ct);
        middleware.Error = new TimeoutException("no database");
        var error = await Assert.ThrowsAsync<TimeoutException>(() => kopi.InsertAsync(new RebuildIndexArgs("c"), cancellationToken: Ct));

        Assert.Same(middleware.Error, error);
        Assert.Equal<DbTransaction?>([tx, null, null], middleware.Transactions);
        Assert.Equal(2, kopi.Inserted.Count);
        Assert.All(kopi.Inserted, i => Assert.Equal(["from-middleware"], i.Job.Tags));
    }

    [Fact]
    public async Task The_assertions_read_its_jobs_with_or_without_a_transaction()
    {
        var kopi = Create();
        using var tx = new FakeTransaction();
        using var unrelated = new FakeTransaction();
        var a = (await kopi.InsertAsync(new RebuildIndexArgs("a"), tx, cancellationToken: Ct)).Job;
        var b = (await kopi.InsertAsync(new ResizeArgs(5), cancellationToken: Ct)).Job;

        foreach (var transaction in new[] { null, tx, unrelated })
        {
            Assert.Equal(a.Id, (await kopi.RequireInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "a", transaction, Ct)).Id);
            var many = await kopi.RequireManyInsertedAsync([ExpectedJob.Of<ResizeArgs>(j => j.Args.Width == 5), ExpectedJob.Of<RebuildIndexArgs>()], transaction, Ct);
            Assert.Equal([b.Id, a.Id], many.Select(j => j.Id));
            await kopi.RequireNotInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "b", transaction, Ct);
            await Assert.ThrowsAsync<KopiAssertionException>(() => kopi.RequireNotInsertedAsync<RebuildIndexArgs>(transaction: transaction, cancellationToken: Ct));
        }
    }

    [Fact]
    public async Task A_failed_assertion_lists_the_jobs_and_does_not_suggest_a_transaction()
    {
        var kopi = Create();
        await kopi.InsertAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        var none = await Assert.ThrowsAsync<KopiAssertionException>(() => kopi.RequireInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "z", cancellationToken: Ct));
        var many = await Assert.ThrowsAsync<KopiAssertionException>(() => kopi.RequireManyInsertedAsync([ExpectedJob.Of<ResizeArgs>()], cancellationToken: Ct));

        Assert.Contains("""args {"index":"a"}""", none.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("transaction", none.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("transaction", many.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task The_assertions_read_every_page()
    {
        var kopi = Create();
        await kopi.InsertManyFastAsync(Enumerable.Range(0, 2_500).Select(i => new InsertRequest(new ResizeArgs(i))), cancellationToken: Ct);

        var last = await kopi.RequireInsertedAsync<ResizeArgs>(j => j.Args.Width == 2_499, cancellationToken: Ct);
        await kopi.RequireManyInsertedAsync(Enumerable.Repeat(ExpectedJob.Of<ResizeArgs>(), 2_500), cancellationToken: Ct);

        Assert.Equal(kopi.Inserted[^1].Job.Id, last.Id);
    }

    [Fact]
    public async Task A_worker_under_test_can_insert_with_it_but_it_cannot_be_the_harness_client()
    {
        var kopi = Create();
        var options = new KopiClientOptions { ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default) };

        var result = await TestWorker.Create(new FollowUpWorker(kopi), options).WorkAsync(new RebuildIndexArgs("abc"), cancellationToken: Ct);
        var error = Assert.Throws<ArgumentException>(() => TestWorker.Create(new FollowUpWorker(kopi), kopi));
        Assert.Throws<ArgumentException>(() => TestWorker.Create<RebuildIndexArgs, FollowUpWorker>(kopi));

        Assert.Equal(TestWorkOutcome.Completed, result.Outcome);
        await kopi.RequireInsertedAsync<ResizeArgs>(j => j.Args.Width == 3, cancellationToken: Ct);
        Assert.Contains("give TestWorker.Create the KopiClientOptions", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Subscriptions_work_but_get_no_events_and_bad_ones_are_refused()
    {
        var kopi = Create();

        using var byKind = kopi.Subscribe(KopiEventKind.JobCompleted);
        using var byOptions = kopi.Subscribe(new KopiSubscriptionOptions { Kinds = [KopiEventKind.JobFailed] });

        Assert.False(byKind.Reader.TryRead(out _));
        Assert.False(byOptions.Reader.TryRead(out _));
        Assert.Throws<ArgumentException>(() => kopi.Subscribe());
    }

    /// <summary>Reflection finds the members, so one added to the interface must be listed here or throw.</summary>
    [Fact]
    public void Every_other_member_throws_and_says_so()
    {
        string[] supported =
        [
            nameof(IKopiClient.InsertAsync), nameof(IKopiClient.InsertManyAsync), nameof(IKopiClient.InsertManyFastAsync),
            nameof(IKopiClient.JobGetAsync), nameof(IKopiClient.Subscribe),
        ];
        var kopi = Create();
        var others = typeof(IKopiClient).GetMethods().Where(m => !supported.Contains(m.Name, StringComparer.Ordinal)).ToList();

        Assert.NotEmpty(others);
        foreach (var method in others)
        {
            object?[] arguments = [.. method.GetParameters().Select(p => p.ParameterType.IsValueType ? Activator.CreateInstance(p.ParameterType) : null)];

            var thrown = Assert.Throws<TargetInvocationException>(() => method.Invoke(kopi, arguments));

            Assert.StartsWith($"FakeKopiClient does not support {method.Name}:", Assert.IsType<NotSupportedException>(thrown.InnerException).Message, StringComparison.Ordinal);
        }
    }

    private FakeKopiClient Create(params IJobInsertMiddleware[] middleware) => new(new KopiClientOptions
    {
        TimeProvider = _time,
        ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default),
        InsertMiddleware = middleware,
    });

    private sealed class FollowUpWorker(IKopiClient kopi) : Worker<RebuildIndexArgs>
    {
        public override Task WorkAsync(Job<RebuildIndexArgs> job, CancellationToken cancellationToken) =>
            kopi.InsertAsync(new ResizeArgs(job.Args.Index.Length), cancellationToken: cancellationToken);
    }

    private sealed class TagMiddleware : IJobInsertMiddleware
    {
        public List<DbTransaction?> Transactions { get; } = [];

        public Exception? Error { get; set; }

        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            Transactions.Add(context.Transaction);
            foreach (var job in context.Jobs)
            {
                job.Tags.Add("from-middleware");
            }

            return Error is null ? next(cancellationToken) : Task.FromException(Error);
        }
    }
}

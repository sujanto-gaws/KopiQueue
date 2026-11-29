using KopiQueue.Serialization;
using KopiQueue.Testing;
using static KopiQueue.Tests.KopiClientTests;

namespace KopiQueue.Tests;

/// <summary>The rules and messages of the insertion assertions (plan task 6.6: FR-TST-01). The shared integration suite runs them on both databases.</summary>
public sealed class AssertionTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_one_job_that_matches_is_returned_with_its_args_whatever_other_jobs_of_the_kind_there_are()
    {
        var (client, driver) = Create(Index(1, "a"), Index(2, "b", "reports"), Index(3, "b"));

        var job = await client.RequireInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "b" && j.Queue == "reports", cancellationToken: Ct);

        Assert.Equal((2, "b", "reports"), (job.Id, job.Args.Index, job.Queue));
        Assert.Equal(["rebuild_index"], Assert.Single(driver.Lists).Filter.Kinds);
        Assert.Null(driver.Transaction);
    }

    [Fact]
    public async Task No_match_fails_and_lists_the_jobs_found()
    {
        var (client, _) = Create(Index(1, "a", "reports"), Index(2, new string('x', 500)));

        var error = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "z", cancellationToken: Ct));

        Assert.Contains("Expected one 'rebuild_index' job that matches the predicate, but found none.", error.Message, StringComparison.Ordinal);
        Assert.Contains("only committed jobs are seen", error.Message, StringComparison.Ordinal);
        Assert.Contains("Jobs found (2):", error.Message, StringComparison.Ordinal);
        Assert.Contains("""#1 'rebuild_index': Available, queue 'reports', priority 1, scheduled at 2026-11-29T08:00:00.0000000+00:00, args {"index":"a"}""", error.Message, StringComparison.Ordinal);
        Assert.Contains("xxx...", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(new string('x', 200), error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task No_job_at_all_fails_and_says_so()
    {
        var (client, _) = Create();

        var error = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireInsertedAsync<RebuildIndexArgs>(cancellationToken: Ct));

        Assert.Contains("Expected one 'rebuild_index' job, but found none.", error.Message, StringComparison.Ordinal);
        Assert.Contains("There are no such jobs.", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Several_matches_fail_and_a_long_list_is_cut()
    {
        var (client, _) = Create([.. Enumerable.Range(1, 12).Select(i => Index(i, "a"))]);

        var error = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireInsertedAsync<RebuildIndexArgs>(cancellationToken: Ct));

        Assert.Contains("but found 12: #1, #2, #3, #4, #5, #6, #7, #8, #9, #10, ....", error.Message, StringComparison.Ordinal);
        Assert.Contains("  #10 ", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("  #11 ", error.Message, StringComparison.Ordinal);
        Assert.Contains("... and 2 more", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Not_inserted_fails_only_for_jobs_that_match()
    {
        var (client, _) = Create(Index(1, "a"), Index(2, "b"));

        await client.RequireNotInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "c", cancellationToken: Ct);
        var one = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireNotInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "b", cancellationToken: Ct));
        var any = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireNotInsertedAsync<RebuildIndexArgs>(cancellationToken: Ct));

        Assert.Contains("Expected no 'rebuild_index' job that matches the predicate, but found 1.", one.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("#1 ", one.Message, StringComparison.Ordinal); // only the jobs that match
        Assert.Contains("Expected no 'rebuild_index' job, but found 2.", any.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Many_jobs_of_several_kinds_match_in_any_order_and_come_back_in_the_expected_order()
    {
        var (client, driver) = Create(Index(1, "a"), Resize(2, 10), Index(3, "b"), Index(4, "b"));

        var jobs = await client.RequireManyInsertedAsync(
            [
                ExpectedJob.Of<RebuildIndexArgs>(), // must not take job 1, which only the last one can have
                ExpectedJob.Of<ResizeArgs>(j => j.Args.Width == 10),
                ExpectedJob.Of<RebuildIndexArgs>(j => j.Args.Index == "b"),
                ExpectedJob.Of<RebuildIndexArgs>(j => j.Args.Index == "a"),
            ],
            cancellationToken: Ct);

        Assert.Equal([1L, 2L, 3L, 4L], jobs.Select(j => j.Id).Order());
        Assert.Equal((2, 1), (jobs[1].Id, jobs[3].Id));
        Assert.Equal(["rebuild_index", "resize_image"], Assert.Single(driver.Lists).Filter.Kinds);
    }

    [Fact]
    public async Task Equal_expectations_get_the_jobs_in_id_order()
    {
        var (client, _) = Create(Index(1, "a"), Index(2, "a"), Index(3, "a"));

        var jobs = await client.RequireManyInsertedAsync([.. Enumerable.Range(0, 3).Select(_ => ExpectedJob.Of<RebuildIndexArgs>())], cancellationToken: Ct);

        Assert.Equal([1L, 2L, 3L], jobs.Select(j => j.Id));
    }

    [Fact]
    public async Task Many_fails_when_a_kind_has_more_or_fewer_jobs_than_expected()
    {
        var (client, _) = Create(Index(1, "a"), Index(2, "b"));

        var error = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireManyInsertedAsync(
            [ExpectedJob.Of<RebuildIndexArgs>(), ExpectedJob.Of<ResizeArgs>()], cancellationToken: Ct));

        Assert.Contains("Expected 1 of kind 'rebuild_index' but found 2, and 1 of kind 'resize_image' but found 0.", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Many_fails_when_an_expected_job_matches_none_or_only_jobs_that_others_need()
    {
        var (client, _) = Create(Index(1, "a"), Index(2, "b"));

        var none = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireManyInsertedAsync(
            [ExpectedJob.Of<RebuildIndexArgs>(), ExpectedJob.Of<RebuildIndexArgs>(j => j.Args.Index == "z")], cancellationToken: Ct));
        var taken = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireManyInsertedAsync(
            [ExpectedJob.Of<RebuildIndexArgs>(j => j.Args.Index == "a"), ExpectedJob.Of<RebuildIndexArgs>(j => j.Args.Index == "a")], cancellationToken: Ct));

        Assert.Contains("0 of them match expected job 2 ('rebuild_index').", none.Message, StringComparison.Ordinal);
        Assert.Contains("1 of them match expected job 2 ('rebuild_index'), and the other expected jobs need those.", taken.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void The_matching_finds_an_assignment_exactly_when_there_is_one()
    {
        // Every way in which up to 3 expected jobs can match up to 3 jobs, against trying every assignment.
        for (var size = 1; size <= 3; size++)
        {
            for (var bits = 0; bits < 1 << (size * size); bits++)
            {
                var candidates = Enumerable.Range(0, size)
                    .Select(e => Enumerable.Range(0, size).Where(j => (bits >> ((e * size) + j) & 1) == 1).ToArray())
                    .ToArray();

                var jobs = KopiClientAssertions.Assign(candidates, size, out var unmatched);

                Assert.Equal(Possible(candidates, 0, []), unmatched < 0);
                if (unmatched < 0)
                {
                    Assert.Equal(size, jobs.Distinct().Count());
                    Assert.All(Enumerable.Range(0, size), e => Assert.Contains(jobs[e], candidates[e]));
                }
            }
        }

        static bool Possible(int[][] candidates, int e, HashSet<int> used) =>
            e == candidates.Length || candidates[e].Any(j => !used.Contains(j) && Possible(candidates, e + 1, [.. used, j]));
    }

    [Fact]
    public async Task Every_page_is_read()
    {
        var (client, driver) = Create([.. Enumerable.Range(1, 2_500).Select(i => Index(i, i == 2_500 ? "last" : "a"))]);

        var job = await client.RequireInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "last", cancellationToken: Ct);

        Assert.Equal(2_500, job.Id);
        Assert.Equal([null, 1_000L, 2_000L], driver.Lists.Select(l => l.After?.Id));
    }

    [Fact]
    public async Task Each_assertion_reads_in_the_transaction_and_then_does_not_suggest_passing_one()
    {
        foreach (var assertion in new Func<IKopiClient, System.Data.Common.DbTransaction, Task>[]
        {
            (client, tx) => client.RequireInsertedAsync<RebuildIndexArgs>(j => j.Args.Index == "z", tx, Ct),
            (client, tx) => client.RequireManyInsertedAsync([ExpectedJob.Of<ResizeArgs>()], tx, Ct),
            (client, tx) => client.RequireNotInsertedAsync<RebuildIndexArgs>(transaction: tx, cancellationToken: Ct),
        })
        {
            var (client, driver) = Create(Index(1, "a"));
            using var transaction = new FakeTransaction();

            var error = await Assert.ThrowsAsync<KopiAssertionException>(() => assertion(client, transaction));

            Assert.Same(transaction, driver.Transaction);
            Assert.DoesNotContain("committed", error.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Args_that_cannot_be_read_fail_and_name_the_job_but_are_read_only_when_needed()
    {
        var (client, _) = Create(Row(7, "rebuild_index", """{"index":5}"""));

        var error = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireInsertedAsync<RebuildIndexArgs>(cancellationToken: Ct));
        await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireNotInsertedAsync<RebuildIndexArgs>(_ => false, cancellationToken: Ct));
        var job = Assert.Single(await client.RequireManyInsertedAsync([ExpectedJob.Of<RebuildIndexArgs>()], cancellationToken: Ct));

        Assert.Contains("The args of job 7 ('rebuild_index') cannot be read as KopiQueue.Tests.RebuildIndexArgs", error.Message, StringComparison.Ordinal);
        Assert.IsType<System.Text.Json.JsonException>(error.InnerException, exactMatch: false);
        Assert.Equal(7, job.Id);
    }

    [Fact]
    public async Task Bad_arguments_are_refused_before_any_read()
    {
        var (client, driver) = Create();

        await Assert.ThrowsAsync<ArgumentException>(() => client.RequireManyInsertedAsync([], cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentException>(() => client.RequireManyInsertedAsync([null!], cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => client.RequireManyInsertedAsync(null!, cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => KopiClientAssertions.RequireInsertedAsync<RebuildIndexArgs>(null!, cancellationToken: Ct));

        Assert.Empty(driver.Lists);
    }

    private static (IKopiClient Client, RecordingDriver Driver) Create(params JobRow[] jobs)
    {
        var driver = new RecordingDriver { ListResult = jobs };
        return (new KopiClient(driver, new KopiClientOptions { ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default) }), driver);
    }

    private static JobRow Index(long id, string index, string queue = "default") => Row(id, "rebuild_index", $$"""{"index":"{{index}}"}""", queue);

    private static JobRow Resize(long id, int width) => Row(id, "resize_image", $$"""{"width":{{width}}}""");

    private static JobRow Row(long id, string kind, string args, string queue = "default") => new()
    {
        Id = id, Kind = kind, Queue = queue, State = JobState.Available, Priority = 1, ArgsJson = args, MetadataJson = "{}", Tags = [],
        Attempt = 0, MaxAttempts = 25,
        CreatedAt = new DateTimeOffset(2026, 11, 29, 8, 0, 0, TimeSpan.Zero),
        ScheduledAt = new DateTimeOffset(2026, 11, 29, 8, 0, 0, TimeSpan.Zero),
    };
}

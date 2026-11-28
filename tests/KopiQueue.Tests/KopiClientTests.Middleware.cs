using System.Text.Json.Nodes;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>Insert middleware around each insert (plan task 6.1: FR-INS-10).</summary>
public sealed partial class KopiClientTests
{
    [Fact]
    public async Task Insert_middleware_changes_the_options_before_the_job_is_validated_and_inserted()
    {
        var driver = new RecordingDriver();
        var middleware = new LambdaInsertMiddleware((context, next, ct) =>
        {
            var job = Assert.Single(context.Jobs);
            Assert.Equal(("send_email", "email", 1, 25), (job.Kind, job.Queue, job.Priority, job.MaxAttempts));
            Assert.Equal("a", job.Metadata["source"]!.GetValue<string>());
            job.Metadata["tenant"] = "acme";
            job.Tags.Add("traced");
            job.Queue = "email-priority";
            job.Priority = 2;
            return next(ct);
        });
        var client = Client(driver, middleware);
        var options = new InsertOptions { Queue = "email", Tags = ["welcome"], Metadata = new JsonObject { ["source"] = "a" } };

        var result = await client.InsertAsync(new SendEmailArgs("a@example.com", "welcome", []), options, Ct);

        var insert = Assert.Single(driver.Inserts);
        Assert.Equal(("email-priority", 2), (insert.Queue, insert.Priority));
        Assert.Equal(["welcome", "traced"], insert.Tags);
        Assert.Equal("""{"source":"a","tenant":"acme"}""", insert.MetadataJson);
        Assert.Equal("email-priority", result.Job.Queue);
        Assert.Equal("""{"source":"a"}""", options.Metadata!.ToJsonString()); // the caller's options are untouched
        Assert.Equal(["welcome"], options.Tags);
    }

    [Fact]
    public async Task Insert_middleware_runs_the_first_outermost_and_sees_the_results_after_next()
    {
        var driver = new RecordingDriver();
        var log = new List<string>();
        IReadOnlyList<InsertResult>? after = null;
        var outer = new LambdaInsertMiddleware(async (context, next, ct) =>
        {
            log.Add("outer in");
            Assert.Null(context.Results);
            await next(ct);
            after = context.Results;
            log.Add("outer out");
        });
        var inner = new LambdaInsertMiddleware(async (_, next, ct) =>
        {
            log.Add("inner in");
            await next(ct);
            log.Add("inner out");
        });

        var result = await Client(driver, outer, inner).InsertAsync(new SendEmailArgs("a", "t", []), cancellationToken: Ct);

        Assert.Equal(["outer in", "inner in", "inner out", "outer out"], log);
        Assert.Same(result, Assert.Single(after!));
        Assert.Equal(1, driver.Calls);
    }

    [Fact]
    public async Task Insert_middleware_sees_a_bulk_insert_as_one_batch_with_the_transaction()
    {
        var driver = new RecordingDriver();
        var tx = new FakeTransaction();
        InsertContext? seen = null;
        var middleware = new LambdaInsertMiddleware((context, next, ct) =>
        {
            seen = context;
            context.Jobs[1].MaxAttempts = 3;
            return next(ct);
        });

        var results = await Client(driver, middleware).InsertManyAsync(
            [new(new SendEmailArgs("a", "t", [])), new(new ResizeArgs(10)), new(new TenantReportArgs("acme"))], tx, Ct);

        Assert.NotNull(seen);
        Assert.Same(tx, seen.Transaction);
        Assert.False(seen.IsFast);
        Assert.Equal(["send_email", "resize_image", "tenant_report"], seen.Jobs.Select(j => j.Kind));
        Assert.Equal(("reports-acme", 3, "acme"), (seen.Jobs[2].Queue, seen.Jobs[2].Priority, seen.Jobs[2].Metadata["tenant"]!.GetValue<string>()));
        Assert.Equal([25, 3, 5], driver.Inserts.Select(i => i.MaxAttempts));
        Assert.Equal(results, seen.Results);
        Assert.Equal(1, driver.Calls);
    }

    [Fact]
    public async Task Insert_middleware_runs_for_a_fast_insert_without_results()
    {
        var driver = new RecordingDriver();
        InsertContext? seen = null;
        var middleware = new LambdaInsertMiddleware(async (context, next, ct) =>
        {
            foreach (var job in context.Jobs)
            {
                job.Metadata["batch"] = 9;
            }

            await next(ct);
            seen = context;
        });

        var count = await Client(driver, middleware).InsertManyFastAsync([new(new ResizeArgs(1)), new(new ResizeArgs(2))], cancellationToken: Ct);

        Assert.Equal(2, count);
        Assert.Equal(1, driver.FastCalls);
        Assert.True(seen!.IsFast);
        Assert.Null(seen.Results);
        Assert.All(driver.Inserts, i => Assert.Equal("""{"batch":9}""", i.MetadataJson));
    }

    [Fact]
    public async Task Insert_middleware_that_does_not_call_next_inserts_nothing_and_the_insert_throws()
    {
        var driver = new RecordingDriver();
        var client = Client(driver, new LambdaInsertMiddleware((_, _, _) => Task.CompletedTask));

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.InsertAsync(new SendEmailArgs("a", "t", []), cancellationToken: Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.InsertManyAsync([new(new ResizeArgs(1))], cancellationToken: Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.InsertManyFastAsync([new(new ResizeArgs(1))], cancellationToken: Ct));

        Assert.Equal(0, driver.Calls);
    }

    [Fact]
    public async Task An_invalid_change_by_insert_middleware_fails_the_insert_before_any_sql()
    {
        var driver = new RecordingDriver();
        var client = Client(driver, new LambdaInsertMiddleware((context, next, ct) =>
        {
            context.Jobs[^1].Queue = "Not A Queue";
            return next(ct);
        }));

        var single = await Assert.ThrowsAsync<ArgumentException>(() => client.InsertAsync(new SendEmailArgs("a", "t", []), cancellationToken: Ct));
        var bulk = await Assert.ThrowsAsync<ArgumentException>(() => client.InsertManyAsync([new(new ResizeArgs(1)), new(new ResizeArgs(2))], cancellationToken: Ct));

        Assert.Contains("Not A Queue", single.Message, StringComparison.Ordinal);
        Assert.StartsWith("Job 1: ", bulk.Message, StringComparison.Ordinal);
        Assert.Equal(0, driver.Calls);
    }

    [Fact]
    public async Task A_unique_key_is_computed_from_the_options_insert_middleware_left()
    {
        var driver = new RecordingDriver();
        var queue = "reports-a";
        var client = Client(driver, new LambdaInsertMiddleware((context, next, ct) =>
        {
            context.Jobs[0].Unique = new UniqueOptions { ByArgs = true, ByQueue = true };
            context.Jobs[0].Queue = queue;
            return next(ct);
        }));

        await client.InsertAsync(new TenantReportArgs("acme"), cancellationToken: Ct);
        queue = "reports-b";
        await client.InsertAsync(new TenantReportArgs("acme"), cancellationToken: Ct);

        Assert.All(driver.Inserts, i => Assert.NotNull(i.UniqueKey));
        Assert.NotEqual(driver.Inserts[0].UniqueKey, driver.Inserts[1].UniqueKey);
    }

    [Fact]
    public async Task An_exception_from_insert_middleware_fails_the_insert()
    {
        var driver = new RecordingDriver();
        var client = Client(driver, new LambdaInsertMiddleware((_, _, _) => throw new TimeoutException("no tracing")));

        var error = await Assert.ThrowsAsync<TimeoutException>(() => client.InsertAsync(new SendEmailArgs("a", "t", []), cancellationToken: Ct));

        Assert.Equal("no tracing", error.Message);
        Assert.Equal(0, driver.Calls);
    }

    [Fact]
    public void A_null_insert_middleware_is_rejected_when_the_client_is_created()
    {
        var error = Assert.Throws<ArgumentException>(() => new KopiClient(new RecordingDriver(), new KopiClientOptions { InsertMiddleware = [null!] }));

        Assert.Contains("InsertMiddleware[0]", error.Message, StringComparison.Ordinal);
    }

    private static KopiClient Client(RecordingDriver driver, params IJobInsertMiddleware[] middleware) =>
        new(driver, new KopiClientOptions { TimeProvider = new FakeTimeProvider(Now), ArgsSerializer = Json, InsertMiddleware = middleware });

    private sealed class LambdaInsertMiddleware(Func<InsertContext, Func<CancellationToken, Task>, CancellationToken, Task> invoke) : IJobInsertMiddleware
    {
        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken) =>
            invoke(context, next, cancellationToken);
    }
}

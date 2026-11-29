using KopiQueue.Testing;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// The insertion assertions on a real database (plan task 6.6: FR-TST-01): in an open transaction, after a commit and
/// after a rollback, for every insert path, and over several pages.
/// </summary>
public abstract class AssertionTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_jobs_of_an_open_transaction_are_seen_only_through_it_until_it_commits(bool commit)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);

        await using (var caller = await schema.BeginTransactionAsync(Ct))
        {
            var tx = caller.Transaction;
            var inserted = await client.InsertAsync(new OrderArgs(1, "a"), tx, new InsertOptions { Queue = "orders", Priority = 2, Tags = ["vip"] }, Ct);

            var job = await client.RequireInsertedAsync<OrderArgs>(
                j => j.Args == new OrderArgs(1, "a") && j.Queue == "orders" && j.Priority == 2 && j.Tags.Contains("vip"), tx, Ct);
            Assert.Equal(inserted.Job.Id, job.Id);
            await client.RequireManyInsertedAsync([ExpectedJob.Of<OrderArgs>()], tx, Ct);
            await client.RequireNotInsertedAsync<OrderArgs>(j => j.Args.Id == 2, tx, Ct);
            await client.RequireNotInsertedAsync<AuditArgs>(transaction: tx, cancellationToken: Ct);
            await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireNotInsertedAsync<OrderArgs>(transaction: tx, cancellationToken: Ct));

            await client.RequireNotInsertedAsync<OrderArgs>(cancellationToken: Ct);
            var outside = await Assert.ThrowsAsync<KopiAssertionException>(() => client.RequireInsertedAsync<OrderArgs>(cancellationToken: Ct));
            Assert.Contains("only committed jobs are seen", outside.Message, StringComparison.Ordinal);

            // The caller's transaction is still usable after a failed assertion.
            await client.InsertAsync(new AuditArgs("placed"), tx, cancellationToken: Ct);
            if (commit)
            {
                await tx.CommitAsync(Ct);
            }
        }

        if (commit)
        {
            await client.RequireManyInsertedAsync([ExpectedJob.Of<AuditArgs>(j => j.Args.Text == "placed"), ExpectedJob.Of<OrderArgs>()], cancellationToken: Ct);
        }
        else
        {
            await client.RequireNotInsertedAsync<OrderArgs>(cancellationToken: Ct);
            await client.RequireNotInsertedAsync<AuditArgs>(cancellationToken: Ct);
        }
    }

    [Fact]
    public async Task Jobs_from_every_insert_path_are_found_and_other_kinds_are_ignored()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);
        await client.InsertAsync(new OrderArgs(1, "one"), cancellationToken: Ct);
        await client.InsertManyAsync([new(new OrderArgs(2, "many")), new(new AuditArgs("many"))], cancellationToken: Ct);
        await client.InsertManyFastAsync(
            [new(new OrderArgs(3, "fast"), new InsertOptions { ScheduledAt = DateTimeOffset.UtcNow.AddHours(1) })], cancellationToken: Ct);

        var jobs = await client.RequireManyInsertedAsync(
            [
                ExpectedJob.Of<OrderArgs>(j => j.Row.State == JobState.Scheduled),
                ExpectedJob.Of<OrderArgs>(),
                ExpectedJob.Of<OrderArgs>(j => j.Args.Customer == "one"),
            ],
            cancellationToken: Ct);
        var extra = await Assert.ThrowsAsync<KopiAssertionException>(
            () => client.RequireManyInsertedAsync([ExpectedJob.Of<OrderArgs>(), ExpectedJob.Of<AuditArgs>()], cancellationToken: Ct));

        Assert.Equal(["fast", "many", "one"], jobs.Select(j => System.Text.Json.Nodes.JsonNode.Parse(j.ArgsJson)!["customer"]!.GetValue<string>()));
        Assert.Contains("Expected 1 of kind 'assert_order' but found 3.", extra.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Jobs_after_the_first_page_are_found_in_a_transaction_too()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        var client = new KopiClient(schema.Driver);
        await using var caller = await schema.BeginTransactionAsync(Ct);
        await client.InsertManyFastAsync([.. Enumerable.Range(1, 1_001).Select(i => new InsertRequest(new OrderArgs(i, "a")))], caller.Transaction, Ct);

        var last = await client.RequireInsertedAsync<OrderArgs>(j => j.Args.Id == 1_001, caller.Transaction, Ct);

        Assert.Equal(1_001, last.Args.Id);
    }

    [JobKind("assert_order")]
    public sealed record OrderArgs(int Id, string Customer) : IJobArgs;

    [JobKind("assert_audit")]
    public sealed record AuditArgs(string Text) : IJobArgs;
}

using System.Text.Json.Nodes;
using KopiQueue.Testing;
using Xunit;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// The in-memory insert client against a real database (plan task 6.6: FR-TST-03): the same inserts give the same jobs
/// and the same duplicates, and a real transaction can be given to it.
/// </summary>
public abstract class FakeKopiClientTests<TFixture>(TFixture db)
    where TFixture : IntegrationFixture
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_same_inserts_give_the_same_jobs_and_duplicates(bool inTransaction)
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        await using var caller = await schema.BeginTransactionAsync(Ct);
        var transaction = inTransaction ? caller.Transaction : null;
        var real = new KopiClient(schema.Driver);
        var fake = new FakeKopiClient();

        Assert.Equal(await InsertAsync(real), await InsertAsync(fake));

        var expected = Enumerable.Repeat(ExpectedJob.Of<FakedArgs>(), 6);
        var stored = await real.RequireManyInsertedAsync(expected, transaction, Ct);
        var faked = await fake.RequireManyInsertedAsync(expected, transaction, Ct);
        Assert.Equal(stored.Select(Describe), faked.Select(Describe));
        Assert.Equal(faked.Select(j => j.Id), fake.Inserted.Select(i => i.Job.Id));
        Assert.All(fake.Inserted, i => Assert.Same(transaction, i.Transaction));

        async Task<List<string>> InsertAsync(IKopiClient client)
        {
            var unique = new InsertOptions { Unique = new UniqueOptions { ByArgs = true } };
            var full = new InsertOptions
            {
                Queue = "reports",
                Priority = 3,
                MaxAttempts = 4,
                Tags = ["one", "two"],
                Metadata = new JsonObject { ["tenant"] = "a", ["nested"] = new JsonObject { ["n"] = 1.5 } },
                ScheduledAt = DateTimeOffset.UtcNow.AddHours(2),
            };
            List<InsertResult> results =
            [
                transaction is null
                    ? await client.InsertAsync(new FakedArgs("plain", 1), cancellationToken: Ct)
                    : await client.InsertAsync(new FakedArgs("plain", 1), transaction, cancellationToken: Ct),
                transaction is null
                    ? await client.InsertAsync(new FakedArgs("full, \"quoted\" é", 2), full, Ct)
                    : await client.InsertAsync(new FakedArgs("full, \"quoted\" é", 2), transaction, full, Ct),
                .. await InsertManyAsync(
                    new(new FakedArgs("unique", 3), unique),
                    new(new FakedArgs("plain", 4)),
                    new(new FakedArgs("unique", 3), unique)), // a duplicate in the batch
                .. await InsertManyAsync(new(new FakedArgs("unique", 3), unique), new(new FakedArgs("unique", 5), unique)),
            ];
            InsertRequest[] copied = [new(new FakedArgs("fast", 6), full)];
            var fast = transaction is null
                ? await client.InsertManyFastAsync(copied, Ct)
                : await client.InsertManyFastAsync(copied, transaction, Ct);
            return [.. results.Select(r => $"{r.UniqueSkippedAsDuplicate} #{results.FindIndex(other => other.Job.Id == r.Job.Id)} {Describe(r.Job)}"), $"{fast} fast"];

            Task<IReadOnlyList<InsertResult>> InsertManyAsync(params InsertRequest[] jobs) =>
                transaction is null ? client.InsertManyAsync(jobs, Ct) : client.InsertManyAsync(jobs, transaction, Ct);
        }

        // Not the IDs and the exact times, which differ, or the JSON's own layout: PostgreSQL's jsonb writes it again.
        static string Describe(JobRow job) =>
            $"{job.Kind} {job.State} {job.Queue} {job.Priority} {job.Attempt}/{job.MaxAttempts} [{string.Join('|', job.Tags)}] "
            + $"due in {Math.Round((job.ScheduledAt - job.CreatedAt).TotalHours)} h, {job.AttemptedAt is null} {job.FinalizedAt is null} "
            + $"{job.AttemptedBy.Count} {job.Errors.Count} args {Sorted(JsonNode.Parse(job.ArgsJson))} metadata {Sorted(JsonNode.Parse(job.MetadataJson))}";

        static string Sorted(JsonNode? node) => node is JsonObject obj
            ? "{" + string.Join(",", obj.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => p.Key + ":" + Sorted(p.Value))) + "}"
            : node?.ToJsonString() ?? "null";
    }

    [Fact]
    public async Task A_transaction_that_has_ended_is_still_accepted()
    {
        await using var schema = await db.CreateSchemaAsync(Ct);
        await using var caller = await schema.BeginTransactionAsync(Ct);
        await caller.Transaction.RollbackAsync(Ct);
        var fake = new FakeKopiClient();

        await fake.InsertAsync(new FakedArgs("a", 1), caller.Transaction, cancellationToken: Ct);

        await fake.RequireInsertedAsync<FakedArgs>(j => j.Args.Number == 1, caller.Transaction, Ct);
        Assert.Same(caller.Transaction, Assert.Single(fake.Inserted).Transaction);
    }

    [JobKind("faked")]
    public sealed record FakedArgs(string Name, int Number) : IJobArgs;
}

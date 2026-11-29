using System.Data.Common;
using System.Globalization;
using System.Text;

namespace KopiQueue.Testing;

/// <summary>
/// Assertions about the jobs that a test inserted, for any test framework and either database (FR-TST-01; design §11.1).
/// They fail with a <see cref="KopiAssertionException"/> that lists the jobs found.
/// </summary>
/// <remarks>
/// <para>
/// With a transaction, the assertions also see the jobs inserted in it before it commits, so a test can roll back and
/// leave nothing behind. Without one, they see only committed jobs. For EF Core, the transaction is
/// <c>db.Database.CurrentTransaction!.GetDbTransaction()</c>.
/// </para>
/// <para>
/// They read the jobs in the database, whoever inserted them and whatever their state, so jobs that other tests
/// committed count too. Give each test a schema of its own, roll back, or use predicates that only match its own jobs.
/// Every job of the kinds asked for is read, so they suit test databases, not large ones.
/// </para>
/// <para>
/// On SQL Server with READ_COMMITTED_SNAPSHOT off (the default), a read can wait for jobs that other open transactions
/// inserted or changed, until it times out. That includes the test's own transaction, when it isn't passed. Turn the
/// setting on for a database that tests share in parallel.
/// </para>
/// <para>
/// With a <see cref="FakeKopiClient"/>, they read the jobs inserted through it, and need no database. They see all of
/// them, with or without a transaction, and whether or not it was rolled back.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// await using var tx = await connection.BeginTransactionAsync();
/// await orders.PlaceAsync(order, tx);
///
/// var job = await client.RequireInsertedAsync&lt;SendEmailArgs&gt;(j => j.Args.To == order.Email &amp;&amp; j.Queue == "email", tx);
/// await client.RequireNotInsertedAsync&lt;RefundArgs&gt;(transaction: tx);
/// </code>
/// </example>
public static class KopiClientAssertions
{
    private const int PageSize = 1_000;
    private const int MaxListed = 10;
    private const int MaxArgsLength = 200;

    /// <summary>
    /// Requires exactly one job of <typeparamref name="TArgs"/>'s kind that passes <paramref name="predicate"/>. Jobs of
    /// the kind that don't pass it are allowed. For several jobs, use <see cref="RequireManyInsertedAsync"/>.
    /// </summary>
    /// <typeparam name="TArgs">The job's args type, with a <see cref="JobKindAttribute"/>.</typeparam>
    /// <param name="client">The <see cref="KopiClient"/> or <see cref="FakeKopiClient"/>. It reads the args with its <see cref="KopiClientOptions.ArgsSerializer"/>.</param>
    /// <param name="predicate">What the job must be like, such as its args or its queue. <c>null</c> accepts any job of the kind.</param>
    /// <param name="transaction">The transaction the job was inserted in, or <c>null</c> to see committed jobs.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The job, for further checks.</returns>
    /// <exception cref="KopiAssertionException">No job or several jobs match, or the args of a job of the kind cannot be read.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="client"/> is neither a <see cref="KopiClient"/> nor a <see cref="FakeKopiClient"/>, or
    /// <paramref name="transaction"/> belongs to another database client.
    /// </exception>
    public static async Task<Job<TArgs>> RequireInsertedAsync<TArgs>(
        this IKopiClient client, Func<Job<TArgs>, bool>? predicate = null, DbTransaction? transaction = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs
    {
        var kopi = Readable(client);
        var kind = JobKindRegistry.GetKind<TArgs>();
        var found = await ListAsync(kopi, [kind], transaction, cancellationToken).ConfigureAwait(false);
        var matches = found.Select(row => ExpectedJob.Read<TArgs>(kopi.ArgsSerializer, row)).Where(job => predicate is null || predicate(job)).ToList();
        return matches.Count switch
        {
            1 => matches[0],
            0 => throw Failure($"Expected one '{kind}' job{Matching(predicate)}, but found none.", found, client, transaction),
            _ => throw Failure(
                $"Expected one '{kind}' job{Matching(predicate)}, but found {Number(matches.Count)}: {string.Join(", ", matches.Take(MaxListed).Select(j => "#" + Number(j.Id)))}{(matches.Count > MaxListed ? ", ..." : "")}.",
                found,
                client,
                transaction),
        };
    }

    /// <summary>
    /// Requires exactly the jobs of <paramref name="expected"/>, in any order: each matches a different job, and no other
    /// job of any of their kinds exists. Jobs of other kinds are ignored.
    /// </summary>
    /// <param name="client">The <see cref="KopiClient"/> or <see cref="FakeKopiClient"/>. It reads the args with its <see cref="KopiClientOptions.ArgsSerializer"/>.</param>
    /// <param name="expected">The jobs, of one kind or several. Not empty.</param>
    /// <param name="transaction">The transaction the jobs were inserted in, or <c>null</c> to see committed jobs.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The jobs, in the order of <paramref name="expected"/>.</returns>
    /// <exception cref="KopiAssertionException">A job is missing or unexpected, or the args of a job that a predicate checks cannot be read.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="expected"/> is empty or has a <c>null</c>, <paramref name="client"/> is neither a
    /// <see cref="KopiClient"/> nor a <see cref="FakeKopiClient"/>, or <paramref name="transaction"/> belongs to another
    /// database client.
    /// </exception>
    /// <example>
    /// <code>
    /// await client.RequireManyInsertedAsync(
    ///     [ExpectedJob.Of&lt;SendEmailArgs&gt;(j => j.Priority == 1), ExpectedJob.Of&lt;SendEmailArgs&gt;(), ExpectedJob.Of&lt;AuditArgs&gt;()], tx);
    /// </code>
    /// </example>
    public static async Task<IReadOnlyList<JobRow>> RequireManyInsertedAsync(
        this IKopiClient client, IEnumerable<ExpectedJob> expected, DbTransaction? transaction = null, CancellationToken cancellationToken = default)
    {
        var kopi = Readable(client);
        ArgumentNullException.ThrowIfNull(expected);
        ExpectedJob[] all = [.. expected];
        if (all.Length == 0 || all.Contains(null))
        {
            throw new ArgumentException("List at least one expected job, and no nulls. To require that there are none, use RequireNotInsertedAsync.", nameof(expected));
        }

        var kinds = all.GroupBy(e => e.Kind, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);
        var found = await ListAsync(kopi, [.. kinds.Keys], transaction, cancellationToken).ConfigureAwait(false);
        var wrong = kinds
            .Select(k => (Kind: k.Key, Expected: k.Value, Found: found.Count(j => string.Equals(j.Kind, k.Key, StringComparison.Ordinal))))
            .Where(k => k.Expected != k.Found)
            .Select(k => $"{Number(k.Expected)} of kind '{k.Kind}' but found {Number(k.Found)}")
            .ToList();
        if (wrong.Count > 0)
        {
            throw Failure($"Expected {string.Join(", and ", wrong)}.", found, client, transaction);
        }

        var candidates = all
            .Select(e => Enumerable.Range(0, found.Count).Where(j => e.Matches(kopi.ArgsSerializer, found[j])).ToArray())
            .ToArray();
        var jobOf = Assign(candidates, found.Count, out var unmatched);
        return unmatched < 0
            ? [.. jobOf.Select(j => found[j])]
            : throw Failure(
                $"Each expected job must match a different job, but that is not possible: {Number(candidates[unmatched].Length)} of them match expected job {Number(unmatched + 1)} ('{all[unmatched].Kind}')"
                + $"{(candidates[unmatched].Length > 0 ? ", and the other expected jobs need those" : "")}.",
                found,
                client,
                transaction);
    }

    /// <summary>
    /// Requires that no job of <typeparamref name="TArgs"/>'s kind passes <paramref name="predicate"/>. Without a
    /// predicate, no job of the kind may exist.
    /// </summary>
    /// <typeparam name="TArgs">The job's args type, with a <see cref="JobKindAttribute"/>.</typeparam>
    /// <param name="client">The <see cref="KopiClient"/> or <see cref="FakeKopiClient"/>. It reads the args with its <see cref="KopiClientOptions.ArgsSerializer"/>.</param>
    /// <param name="predicate">Which jobs must not exist. <c>null</c> means any job of the kind.</param>
    /// <param name="transaction">The transaction to look in, or <c>null</c> to see committed jobs only.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <exception cref="KopiAssertionException">A job matches, or the args of a job that the predicate checks cannot be read.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="client"/> is neither a <see cref="KopiClient"/> nor a <see cref="FakeKopiClient"/>, or
    /// <paramref name="transaction"/> belongs to another database client.
    /// </exception>
    public static async Task RequireNotInsertedAsync<TArgs>(
        this IKopiClient client, Func<Job<TArgs>, bool>? predicate = null, DbTransaction? transaction = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs
    {
        var kopi = Readable(client);
        var unwanted = ExpectedJob.Of(predicate);
        var found = await ListAsync(kopi, [unwanted.Kind], transaction, cancellationToken).ConfigureAwait(false);
        var matches = found.Where(job => unwanted.Matches(kopi.ArgsSerializer, job)).ToList();
        if (matches.Count > 0)
        {
            throw new KopiAssertionException($"Expected no '{unwanted.Kind}' job{Matching(predicate)}, but found {Number(matches.Count)}.{Describe(matches)}");
        }
    }

    /// <summary>
    /// Gives each expected job a different one of its candidates, or finds that it can't be done: a bipartite matching.
    /// Takes a free candidate, in ID order, before it moves another expected job to a different candidate.
    /// </summary>
    /// <param name="candidates">For each expected job, the jobs that match it.</param>
    /// <param name="jobs">How many jobs there are.</param>
    /// <param name="unmatched">The first expected job that can't get one, or -1.</param>
    /// <returns>The job of each expected job.</returns>
    internal static int[] Assign(int[][] candidates, int jobs, out int unmatched)
    {
        var jobOf = new int[candidates.Length];
        var ownerOf = new int[jobs];
        Array.Fill(ownerOf, -1);
        for (var e = 0; e < candidates.Length; e++)
        {
            if (!TryAssign(e, new bool[jobs]))
            {
                unmatched = e;
                return jobOf;
            }
        }

        unmatched = -1;
        return jobOf;

        bool TryAssign(int e, bool[] tried)
        {
            foreach (var j in candidates[e])
            {
                if (ownerOf[j] < 0)
                {
                    (ownerOf[j], jobOf[e]) = (e, j);
                    return true;
                }
            }

            foreach (var j in candidates[e])
            {
                if (!tried[j])
                {
                    tried[j] = true;
                    if (TryAssign(ownerOf[j], tried))
                    {
                        (ownerOf[j], jobOf[e]) = (e, j);
                        return true;
                    }
                }
            }

            return false;
        }
    }

    /// <summary>The client behind <paramref name="client"/>, whose driver and settings the package uses.</summary>
    internal static KopiClient Concrete(IKopiClient client)
    {
        ArgumentNullException.ThrowIfNull(client);
        return client switch
        {
            KopiClient kopi => kopi,
            FakeKopiClient => throw new ArgumentException(
                "A FakeKopiClient has no database to run a worker with. To run one without a database, give TestWorker.Create the KopiClientOptions instead of a client.",
                nameof(client)),
            _ => throw new ArgumentException(
                $"KopiQueue.Testing needs a KopiClient, not a {client.GetType().FullName}: it uses the client's driver and settings.", nameof(client)),
        };
    }

    /// <summary>The client that reads the jobs: <paramref name="client"/> itself, or the one inside a fake.</summary>
    private static KopiClient Readable(IKopiClient client) => client is FakeKopiClient fake ? fake.Client : Concrete(client);

    /// <summary>Every job of the kinds, in ID order.</summary>
    private static async Task<List<JobRow>> ListAsync(KopiClient client, string[] kinds, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        var jobs = new List<JobRow>();
        string? after = null;
        do
        {
            var page = await client
                .ListJobsAsync(new JobListParams { Kinds = kinds, Limit = PageSize, After = after }, transaction, cancellationToken)
                .ConfigureAwait(false);
            jobs.AddRange(page.Jobs);
            after = page.NextCursor;
        }
        while (after is not null);

        return jobs;
    }

    private static KopiAssertionException Failure(string problem, List<JobRow> found, IKopiClient client, DbTransaction? transaction) =>
        new(problem
            + (transaction is null && client is not FakeKopiClient ? " Without a transaction, only committed jobs are seen: to see the jobs of an open transaction, pass it." : "")
            + Describe(found));

    private static string Matching(Delegate? predicate) => predicate is null ? "" : " that matches the predicate";

    private static string Describe(List<JobRow> jobs)
    {
        var text = new StringBuilder().AppendLine();
        text.Append(jobs.Count == 0 ? "There are no such jobs." : $"Jobs found ({Number(jobs.Count)}):");
        foreach (var job in jobs.Take(MaxListed))
        {
            var args = job.ArgsJson.Length <= MaxArgsLength ? job.ArgsJson : job.ArgsJson[..MaxArgsLength] + "...";
            text.AppendLine().Append(
                CultureInfo.InvariantCulture,
                $"  #{job.Id} '{job.Kind}': {job.State}, queue '{job.Queue}', priority {job.Priority}, scheduled at {job.ScheduledAt:O}, args {args}");
        }

        if (jobs.Count > MaxListed)
        {
            text.AppendLine().Append(CultureInfo.InvariantCulture, $"  ... and {jobs.Count - MaxListed} more");
        }

        return text.ToString();
    }

    private static string Number(long value) => value.ToString(CultureInfo.InvariantCulture);
}

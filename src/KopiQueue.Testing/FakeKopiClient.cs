using System.Data.Common;
using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;

namespace KopiQueue.Testing;

/// <summary>
/// An <see cref="IKopiClient"/> that keeps the jobs inserted through it in memory, for unit tests without a database
/// (FR-TST-03; design §11.1). Check them with <see cref="KopiClientAssertions"/> or <see cref="Inserted"/>.
/// </summary>
/// <remarks>
/// <para>
/// <b>What is real.</b> A real client inserts the jobs, so the insert middleware, defaults, validation, args
/// serialisation and unique options work as in production. Inserts are also counted in the metrics and traced.
/// </para>
/// <para>
/// <b>Transactions are only recorded.</b> Any <see cref="DbTransaction"/> is accepted, such as a stub, whatever its
/// database and whether or not it has ended. The fake can't see a commit or a rollback: a job is visible at once, holds its
/// unique key, and stays after a rollback. <see cref="FakeInsertedJob.Transaction"/> says which transaction a job was
/// inserted in. To test what a commit or a rollback does, use a database.
/// </para>
/// <para>
/// <b>Not supported.</b> Besides the inserts, only <see cref="JobGetAsync"/> and <c>Subscribe</c> work. Nothing runs the
/// jobs, so a subscription gets no events. Every other member throws <see cref="NotSupportedException"/>. What only a
/// database does is missing too: it can refuse text that it can't store, lay out JSON differently, and round times.
/// </para>
/// <para>
/// To test how code handles a failed insert, add an <see cref="IJobInsertMiddleware"/> that throws. The fake can be used
/// from several threads at once.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// var kopi = new FakeKopiClient();
/// var orders = new OrderService(kopi);
///
/// await orders.PlaceAsync(order, transaction);
///
/// var job = await kopi.RequireInsertedAsync&lt;SendEmailArgs&gt;(j => j.Args.To == order.Email);
/// Assert.Same(transaction, kopi.Inserted.Single(i => i.Job.Id == job.Id).Transaction);
/// </code>
/// </example>
public sealed class FakeKopiClient : IKopiClient
{
    private readonly InMemoryDriver _driver;

    /// <summary>Creates a fake without jobs.</summary>
    /// <param name="options">
    /// The client settings, such as the insert middleware, the args serialiser and the clock. Those for working jobs are
    /// not used. <c>null</c> uses the defaults.
    /// </param>
    /// <exception cref="ArgumentException">A setting is not valid, as for <see cref="KopiClient"/>.</exception>
    public FakeKopiClient(KopiClientOptions? options = null)
    {
        _driver = new InMemoryDriver(options?.TimeProvider ?? TimeProvider.System);
        Client = new KopiClient(_driver, options);
    }

    /// <summary>
    /// The jobs inserted so far, in the order they were inserted: a copy, which later inserts don't change. A duplicate of
    /// a unique job is not inserted, so it is not here.
    /// </summary>
    public IReadOnlyList<FakeInsertedJob> Inserted => _driver.Inserted;

    /// <summary>The real client that inserts the jobs, and reads them for the assertions.</summary>
    internal KopiClient Client { get; }

#pragma warning disable RS0026 // See IKopiClient.
    /// <inheritdoc />
    public Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, InsertOptions? options = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs =>
        Client.InsertAsync(args, options, cancellationToken);

    /// <summary>Inserts a job, and records <paramref name="transaction"/> with it.</summary>
    /// <typeparam name="TArgs">The job's args type, with a <see cref="JobKindAttribute"/>.</typeparam>
    /// <param name="args">The job's arguments.</param>
    /// <param name="transaction">Any transaction. It is not used.</param>
    /// <param name="options">Insert options. <c>null</c> uses the defaults (<see cref="InsertDefaults"/>).</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>The inserted job, visible at once.</returns>
    /// <exception cref="ArgumentException">An insert option is not valid.</exception>
    /// <exception cref="KopiQueueConfigurationException"><typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>.</exception>
    public Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, DbTransaction transaction, InsertOptions? options = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs =>
        Client.InsertAsync(args, transaction, options, cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, CancellationToken cancellationToken = default) =>
        Client.InsertManyAsync(jobs, cancellationToken);

    /// <summary>Inserts several jobs, all or none, and records <paramref name="transaction"/> with them.</summary>
    /// <param name="jobs">The jobs. Each one's kind is read from its args' runtime type.</param>
    /// <param name="transaction">Any transaction. It is not used.</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>One result per job, in input order.</returns>
    /// <exception cref="ArgumentException">A job or its options are not valid; the message names the job's index. Nothing is inserted.</exception>
    /// <exception cref="KopiQueueConfigurationException">An args type has no valid <see cref="JobKindAttribute"/>.</exception>
    public Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, DbTransaction transaction, CancellationToken cancellationToken = default) =>
        Client.InsertManyAsync(jobs, transaction, cancellationToken);

    /// <inheritdoc />
    public Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, CancellationToken cancellationToken = default) =>
        Client.InsertManyFastAsync(jobs, cancellationToken);

    /// <summary>
    /// Inserts several jobs, all or none, records <paramref name="transaction"/> with them, and returns how many there are.
    /// As with a real client, unique jobs are refused.
    /// </summary>
    /// <param name="jobs">The jobs. Each one's kind is read from its args' runtime type.</param>
    /// <param name="transaction">Any transaction. It is not used.</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>The number of jobs inserted.</returns>
    /// <exception cref="ArgumentException">A job or its options are not valid; the message names the job's index. Nothing is inserted.</exception>
    /// <exception cref="KopiQueueConfigurationException">An args type has no valid <see cref="JobKindAttribute"/>.</exception>
    /// <exception cref="NotSupportedException">A job is unique. Nothing is inserted.</exception>
    public Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, DbTransaction transaction, CancellationToken cancellationToken = default) =>
        Client.InsertManyFastAsync(jobs, transaction, cancellationToken);

    /// <summary>Reads a job inserted through this fake, in a transaction or not.</summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="cancellationToken">Not used.</param>
    /// <returns>The job, or <c>null</c> if no job has that ID.</returns>
    public Task<JobRow?> JobGetAsync(long id, CancellationToken cancellationToken = default) => Client.JobGetAsync(id, cancellationToken);

    /// <summary>Subscribes as with a real client, but gets no events, because nothing runs the jobs.</summary>
    /// <param name="kinds">The kinds of event; at least one.</param>
    /// <returns>The subscription. Dispose it when done.</returns>
    /// <exception cref="ArgumentException"><paramref name="kinds"/> is empty.</exception>
    public KopiEventSubscription Subscribe(params KopiEventKind[] kinds) => Client.Subscribe(kinds);

    /// <summary>Subscribes as with a real client, but gets no events, because nothing runs the jobs.</summary>
    /// <param name="options">The kinds of event and the buffer's capacity.</param>
    /// <returns>The subscription. Dispose it when done.</returns>
    /// <exception cref="ArgumentException">No kinds are given, or the capacity is out of range.</exception>
    public KopiEventSubscription Subscribe(KopiSubscriptionOptions options) => Client.Subscribe(options);

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobRow> JobCancelAsync(long id, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobRow> JobCancelAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported. To find the jobs, use <see cref="Inserted"/>.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobListResult> JobListAsync(JobListParams? parameters = null, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobRow?> JobDeleteAsync(long id, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobRow?> JobDeleteAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams parameters, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams parameters, DbTransaction transaction, CancellationToken cancellationToken = default) =>
        throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobRow> JobRetryAsync(long id, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<JobRow> JobRetryAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<QueueListResult> QueueListAsync(QueueListParams? parameters = null, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task QueuePauseAsync(string name, QueuePauseOptions? options = null, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task QueuePauseAsync(string name, DbTransaction transaction, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task QueueResumeAsync(string name, QueuePauseOptions? options = null, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task QueueResumeAsync(string name, DbTransaction transaction, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, CancellationToken cancellationToken = default) => throw Unsupported();

    /// <summary>Not supported.</summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, DbTransaction transaction, CancellationToken cancellationToken = default) =>
        throw Unsupported();
#pragma warning restore RS0026

    private static NotSupportedException Unsupported([CallerMemberName] string member = "") =>
        new($"{nameof(FakeKopiClient)} does not support {member}: it only inserts jobs, and never runs them. Test this with a {nameof(KopiClient)} and a test database.");
}

/// <summary>A job inserted through a <see cref="FakeKopiClient"/>.</summary>
public sealed class FakeInsertedJob
{
    internal FakeInsertedJob(JobRow job, DbTransaction? transaction)
    {
        Job = job;
        Transaction = transaction;
    }

    /// <summary>The job.</summary>
    public JobRow Job { get; }

    /// <summary>The transaction that the job was inserted in, or <c>null</c> when none was given.</summary>
    public DbTransaction? Transaction { get; }
}

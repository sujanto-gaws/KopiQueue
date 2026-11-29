using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using KopiQueue.Drivers;
using KopiQueue.Execution;

namespace KopiQueue.Testing;

/// <summary>
/// Creates a <see cref="TestWorker{TArgs}"/>, which runs one job at a time through a worker as a client would (FR-TST-02;
/// design §11.1).
/// </summary>
/// <example>
/// <code>
/// // Without a database
/// var worker = TestWorker.Create(new SendEmailWorker(smtp));
/// var result = await worker.WorkAsync(new SendEmailArgs("a@example.com"));
/// Assert.Equal(TestWorkOutcome.Completed, result.Outcome);
///
/// // With one, and the application's own settings
/// var worker = TestWorker.Create&lt;SendEmailArgs, SendEmailWorker&gt;(services.GetRequiredService&lt;IKopiClient&gt;());
/// await using var tx = await connection.BeginTransactionAsync();
/// var result = await worker.WorkAsync(new SendEmailArgs("a@example.com"), tx);
/// </code>
/// </example>
public static class TestWorker
{
    // RS0026 and RS0027: the overloads can't be confused. Options and clients are unrelated types, and the overloads
    // without a worker have one more type parameter.
#pragma warning disable RS0026, RS0027

    /// <summary>
    /// Creates a harness without a database for <typeparamref name="TWorker"/>, which each attempt gets from a DI scope of
    /// <see cref="KopiClientOptions.Services"/>, as with <see cref="WorkerRegistry.Add{TArgs, TWorker}"/>.
    /// </summary>
    /// <typeparam name="TArgs">The job args type.</typeparam>
    /// <typeparam name="TWorker">The worker type: a concrete class.</typeparam>
    /// <param name="options">The client settings, such as the middleware. <c>null</c> uses the defaults.</param>
    /// <returns>The harness.</returns>
    /// <exception cref="KopiQueueConfigurationException">
    /// <typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>, or <typeparamref name="TWorker"/> is abstract.
    /// </exception>
    public static TestWorker<TArgs> Create<TArgs, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TWorker>(
        KopiClientOptions? options = null)
        where TArgs : IJobArgs
        where TWorker : class, IWorker<TArgs> =>
        new(new WorkerRegistry().Add<TArgs, TWorker>(), options ?? new KopiClientOptions(), client: null);

    /// <summary>
    /// Creates a harness with <paramref name="client"/>'s database and settings for <typeparamref name="TWorker"/>, which
    /// each attempt gets from a DI scope of the client's services, as with <see cref="WorkerRegistry.Add{TArgs, TWorker}"/>.
    /// </summary>
    /// <typeparam name="TArgs">The job args type.</typeparam>
    /// <typeparam name="TWorker">The worker type: a concrete class.</typeparam>
    /// <param name="client">The <see cref="KopiClient"/>. It need not be started.</param>
    /// <returns>The harness.</returns>
    /// <exception cref="ArgumentException"><paramref name="client"/> is not a <see cref="KopiClient"/>.</exception>
    /// <exception cref="KopiQueueConfigurationException">
    /// <typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>, or <typeparamref name="TWorker"/> is abstract.
    /// </exception>
    public static TestWorker<TArgs> Create<TArgs, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TWorker>(
        IKopiClient client)
        where TArgs : IJobArgs
        where TWorker : class, IWorker<TArgs>
    {
        var kopi = KopiClientAssertions.Concrete(client);
        return new(new WorkerRegistry().Add<TArgs, TWorker>(), kopi.Options, kopi);
    }

    /// <summary>Creates a harness without a database for <paramref name="worker"/>.</summary>
    /// <typeparam name="TArgs">The job args type.</typeparam>
    /// <param name="worker">The worker. The harness does not dispose it.</param>
    /// <param name="options">The client settings, such as the middleware. <c>null</c> uses the defaults.</param>
    /// <returns>The harness.</returns>
    /// <exception cref="KopiQueueConfigurationException"><typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>.</exception>
    public static TestWorker<TArgs> Create<TArgs>(IWorker<TArgs> worker, KopiClientOptions? options = null)
        where TArgs : IJobArgs =>
        new(new WorkerRegistry().Add(worker), options ?? new KopiClientOptions(), client: null);

    /// <summary>Creates a harness with <paramref name="client"/>'s database and settings for <paramref name="worker"/>.</summary>
    /// <typeparam name="TArgs">The job args type.</typeparam>
    /// <param name="worker">The worker. The harness does not dispose it.</param>
    /// <param name="client">The <see cref="KopiClient"/>. It need not be started.</param>
    /// <returns>The harness.</returns>
    /// <exception cref="ArgumentException"><paramref name="client"/> is not a <see cref="KopiClient"/>.</exception>
    /// <exception cref="KopiQueueConfigurationException"><typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>.</exception>
    public static TestWorker<TArgs> Create<TArgs>(IWorker<TArgs> worker, IKopiClient client)
        where TArgs : IJobArgs
    {
        var kopi = KopiClientAssertions.Concrete(client);
        return new(new WorkerRegistry().Add(worker), kopi.Options, kopi);
    }

#pragma warning restore RS0026, RS0027
}

/// <summary>
/// Runs one job at a time through a worker as a client would, with or without a database. <see cref="TestWorker"/> creates
/// it.
/// </summary>
/// <typeparam name="TArgs">The job args type.</typeparam>
/// <remarks>
/// <para>
/// <b>What is real.</b> The job is inserted as <see cref="IKopiClient"/> inserts it, with its insert middleware and
/// validation, and its args are serialised and read again. The client's own executor then runs the worker, with its DI
/// scope, worker middleware, timeout, error handler, retry policy and clock. Queues, workers and periodic jobs in the
/// settings are not used.
/// </para>
/// <para>
/// <b>What is not.</b> One job runs, at once: its <see cref="JobRow.ScheduledAt"/> is not waited for, and a failed job is
/// not retried by itself. Attempts publish no events and are not in the metrics.
/// </para>
/// <para>
/// <b>Failures are results.</b> What the worker throws does not escape, so check
/// <see cref="TestWorkResult.Outcome"/>. What makes the attempt impossible, such as invalid options, is thrown.
/// </para>
/// <para>
/// <b>With a transaction</b>, the job is inserted, run and updated in it, and no client can fetch the job meanwhile. The
/// harness neither commits nor rolls back. The worker doesn't get the transaction: to use it, give it to the worker
/// yourself. Without one, nothing reads or writes a database, even when the harness has one, and unique options never find
/// a duplicate.
/// </para>
/// <para>
/// <b>Cancellation.</b> Until the worker starts, a cancelled token ends the call with an
/// <see cref="OperationCanceledException"/>. After that, it acts as a client that stops hard: it cancels the worker's
/// token, and a worker that stops because of it is <see cref="TestWorkOutcome.Interrupted"/>.
/// </para>
/// <para>Calls can run at the same time if the worker allows it and they use different transactions.</para>
/// </remarks>
public sealed class TestWorker<TArgs>
    where TArgs : IJobArgs
{
    private readonly WorkerRegistry _workers;
    private readonly KopiClientOptions _options;
    private readonly KopiClient? _client;
    private readonly string _clientId;

    internal TestWorker(WorkerRegistry workers, KopiClientOptions options, KopiClient? client)
    {
        _workers = workers;
        _options = options;
        _client = client;
        _clientId = client?.ClientId ?? options.ClientId ?? "test-worker";
    }

    // RS0026: as for IKopiClient's inserts, a required DbTransaction keeps the overloads apart.
#pragma warning disable RS0026

    /// <summary>Runs a new job without a database.</summary>
    /// <param name="args">The job's args.</param>
    /// <param name="options">The job's options. <c>null</c> uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the call, or interrupts the worker once it runs.</param>
    /// <returns>How the attempt ended, and the job after it.</returns>
    public async Task<TestWorkResult> WorkAsync(TArgs args, InsertOptions? options = null, CancellationToken cancellationToken = default)
    {
        var (client, store) = InMemory();
        var inserted = await client.InsertAsync(args, options, cancellationToken).ConfigureAwait(false);
        return await RunAsync(client, store, inserted.Job.Id, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Inserts a job in <paramref name="transaction"/>, runs it, and stores its outcome there.</summary>
    /// <param name="args">The job's args.</param>
    /// <param name="transaction">The transaction. The caller commits it or rolls it back.</param>
    /// <param name="options">The job's options. <c>null</c> uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the call, or interrupts the worker once it runs.</param>
    /// <returns>How the attempt ended, and the job as stored after it.</returns>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    /// <exception cref="InvalidOperationException">
    /// The harness was created without a client, the job is a duplicate of a unique job, or its outcome could not be stored
    /// after the attempt failed, for example because the failure aborted the transaction.
    /// </exception>
    public async Task<TestWorkResult> WorkAsync(
        TArgs args, DbTransaction transaction, InsertOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var client = WithDatabase();
        var inserted = await client.InsertAsync(args, transaction, options, cancellationToken).ConfigureAwait(false);
        return inserted.UniqueSkippedAsDuplicate
            ? throw new InvalidOperationException($"The job was not inserted: it is a duplicate of unique job {inserted.Job.Id}. To run that job, use WorkJobAsync.")
            : await RunAsync(client, client.Executor(transaction), inserted.Job.Id, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs an attempt of <paramref name="job"/> without a database, for example the next one after
    /// <see cref="TestWorkResult.Job"/>. The job must be available, scheduled or retryable.
    /// </summary>
    /// <param name="job">The job. It is not changed.</param>
    /// <param name="cancellationToken">Cancels the call, or interrupts the worker once it runs.</param>
    /// <returns>How the attempt ended, and the job after it.</returns>
    /// <exception cref="ArgumentException"><paramref name="job"/> has a different kind from <typeparamref name="TArgs"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="job"/> is in another state.</exception>
    public async Task<TestWorkResult> WorkJobAsync(JobRow job, CancellationToken cancellationToken = default)
    {
        CheckKind(job);
        var (client, store) = InMemory();
        store.Add(job);
        return await RunAsync(client, store, job.Id, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs an attempt of a stored job and stores its outcome, in <paramref name="transaction"/>. The job must be
    /// available, scheduled or retryable there. A retryable one is first made available, as
    /// <see cref="IKopiClient.JobRetryAsync(long, DbTransaction, CancellationToken)"/> does.
    /// </summary>
    /// <param name="job">The job. Only its ID and kind are used, and the rest is read from the database.</param>
    /// <param name="transaction">The transaction. The caller commits it or rolls it back.</param>
    /// <param name="cancellationToken">Cancels the call, or interrupts the worker once it runs.</param>
    /// <returns>How the attempt ended, and the job as stored after it.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="job"/> has a different kind from <typeparamref name="TArgs"/>, or <paramref name="transaction"/>
    /// belongs to another database client.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// The harness was created without a client, the job does not exist or is in another state, another job holds its
    /// unique key, or its outcome could not be stored after the attempt failed.
    /// </exception>
    public async Task<TestWorkResult> WorkJobAsync(JobRow job, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        CheckKind(job);
        ArgumentNullException.ThrowIfNull(transaction);
        var client = WithDatabase();
        return await RunAsync(client, client.Executor(transaction), job.Id, cancellationToken).ConfigureAwait(false);
    }

#pragma warning restore RS0026

    private static void CheckKind(JobRow job)
    {
        ArgumentNullException.ThrowIfNull(job);
        var kind = JobKindRegistry.GetKind<TArgs>();
        if (!string.Equals(job.Kind, kind, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Job {job.Id} has kind '{job.Kind}', but {typeof(TArgs).FullName} has kind '{kind}'.", nameof(job));
        }
    }

    private KopiClient WithDatabase() =>
        _client ?? throw new InvalidOperationException("This harness has no database. Create it with a client to use a transaction.");

    /// <summary>A client with the same settings on a new in-memory store.</summary>
    private (KopiClient Client, InMemoryDriver Store) InMemory()
    {
        var store = new InMemoryDriver(_options.TimeProvider ?? TimeProvider.System);
        return (new KopiClient(store, _options), store);
    }

    /// <summary>Starts the job and runs it with the client's own executor, whose outcome is stored through <paramref name="executor"/>.</summary>
    private async Task<TestWorkResult> RunAsync(KopiClient client, IKopiExecutor executor, long id, CancellationToken cancellationToken)
    {
        var job = await StartAsync(executor, id, cancellationToken).ConfigureAwait(false);
        var recorder = new Recorder(executor, _options.ErrorHandler);
        await client.CreateExecutor(_workers, recorder, recorder).ExecuteAsync(job, cancellationToken).ConfigureAwait(false);
        return recorder.Result!;
    }

    private async Task<JobRow> StartAsync(IKopiExecutor executor, long id, CancellationToken cancellationToken)
    {
        var start = new JobStartParams { Id = id, ClientId = _clientId };
        if (await executor.JobStartAsync(start, cancellationToken).ConfigureAwait(false) is { } started)
        {
            return started;
        }

        var current = await executor.JobGetByIdAsync(id, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Job {id} does not exist, or the transaction cannot see it.");
        if (current.State == JobState.Retryable)
        {
            await executor.JobRetryAsync(id, cancellationToken).ConfigureAwait(false);
            if (await executor.JobStartAsync(start, cancellationToken).ConfigureAwait(false) is { } retried)
            {
                return retried;
            }
        }

        throw new InvalidOperationException($"Job {id} is {current.State}. Only an available, scheduled or retryable job can run.");
    }

    /// <summary>Stores the outcome at once, and keeps it with the exception that the error handler is told about.</summary>
    private sealed class Recorder(IKopiExecutor executor, IJobErrorHandler? handler) : IJobCompleter, IJobErrorHandler
    {
        private Exception? _exception;

        public TestWorkResult? Result { get; private set; }

        public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
        {
            _exception = context.Exception;
            return handler is null ? ValueTask.FromResult<JobErrorResult?>(null) : handler.HandleErrorAsync(context, cancellationToken);
        }

        public async ValueTask CompleteAsync(JobCompletion completion, CancellationToken cancellationToken)
        {
            IReadOnlyList<JobRow> rows;
            try
            {
                rows = await executor.JobSetStateIfRunningManyAsync([JobCompleter.ToParams(completion)], cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (_exception is not null)
            {
                // Often the cause, when the worker shares the transaction: PostgreSQL aborts it at the first failed statement.
                throw new InvalidOperationException(
                    $"The attempt failed ({_exception.Message}), and its outcome could not be stored ({e.Message}).", new AggregateException(_exception, e));
            }

            var row = rows.Count == 1
                ? rows[0]
                : throw new InvalidOperationException($"Job {completion.Job.Id} was deleted while it ran, so its outcome could not be stored.");
            var outcome = EventHub.EventKindFor(completion, row) switch
            {
                KopiEventKind.JobCompleted => TestWorkOutcome.Completed,
                KopiEventKind.JobFailed => TestWorkOutcome.Failed,
                KopiEventKind.JobCancelled => TestWorkOutcome.Cancelled,
                KopiEventKind.JobSnoozed => TestWorkOutcome.Snoozed,
                _ when completion is { State: JobState.Available, Error: null } && row.State == JobState.Available => TestWorkOutcome.Interrupted,
                _ => throw new InvalidOperationException($"Job {row.Id} changed to {row.State} while it ran, so its outcome could not be stored."),
            };
            Result = new TestWorkResult(outcome, row, _exception);
        }
    }
}

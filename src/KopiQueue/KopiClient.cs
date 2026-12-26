using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using KopiQueue.Serialization;
using Microsoft.Extensions.Logging;

namespace KopiQueue;

/// <summary>
/// Inserts jobs, manages jobs and queues, and subscribes to the client's events. <see cref="KopiClient"/> implements it.
/// </summary>
/// <remarks>
/// <para>
/// Every call that changes data has an overload that takes the caller's <see cref="DbTransaction"/>. The transaction is
/// required there, and <c>null</c> is refused, so a missing transaction can't commit the change on its own.
/// </para>
/// <para>
/// A method added after 1.0 has a default implementation that throws <see cref="NotSupportedException"/>, so other
/// implementations of this interface, such as test doubles, keep working.
/// </para>
/// </remarks>
#pragma warning disable RS0026 // Overloads with optional parameters: they differ by a required DbTransaction (design §6.3).
public interface IKopiClient
{
    /// <summary>
    /// Inserts a job on a connection the client takes from its pool, and commits it.
    /// Listening producers of the job's queue are notified when it commits.
    /// </summary>
    /// <typeparam name="TArgs">The job's args type, with a <see cref="JobKindAttribute"/>.</typeparam>
    /// <param name="args">The job's arguments.</param>
    /// <param name="options">Insert options. <c>null</c> uses the defaults (<see cref="InsertDefaults"/>).</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>The inserted job.</returns>
    /// <exception cref="ArgumentException">An insert option is not valid.</exception>
    /// <exception cref="KopiQueueConfigurationException"><typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>.</exception>
    /// <exception cref="NotSupportedException">The args serialiser has no JSON metadata for <typeparamref name="TArgs"/>.</exception>
    Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, InsertOptions? options = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs;

    /// <summary>
    /// Inserts a job inside the caller's transaction: the job commits or rolls back with it, and listening
    /// producers are notified only if it commits. The caller keeps ownership of the transaction.
    /// </summary>
    /// <typeparam name="TArgs">The job's args type, with a <see cref="JobKindAttribute"/>.</typeparam>
    /// <param name="args">The job's arguments.</param>
    /// <param name="transaction">
    /// The caller's transaction, of the configured driver's database client: an <c>NpgsqlTransaction</c> for PostgreSQL.
    /// </param>
    /// <param name="options">Insert options. <c>null</c> uses the defaults (<see cref="InsertDefaults"/>).</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>The inserted job, visible to others once the transaction commits.</returns>
    /// <exception cref="ArgumentException">
    /// An insert option is not valid, or <paramref name="transaction"/> belongs to another database client.
    /// </exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has already completed.</exception>
    /// <exception cref="KopiQueueConfigurationException"><typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>.</exception>
    Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, DbTransaction transaction, InsertOptions? options = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs;

    /// <summary>
    /// Inserts several jobs and returns them as stored, in the order given. All are inserted or none, in a
    /// transaction of the client's own. Listening producers are notified once per queue when it commits.
    /// </summary>
    /// <param name="jobs">The jobs. Each one's kind is read from its args' runtime type.</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>One result per job, in input order. An empty input returns an empty list without touching the database.</returns>
    /// <exception cref="ArgumentException">A job or its options are not valid; the message names the job's index. Nothing is inserted.</exception>
    /// <exception cref="KopiQueueConfigurationException">An args type has no valid <see cref="JobKindAttribute"/>.</exception>
    Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts several jobs inside the caller's transaction, as
    /// <see cref="InsertManyAsync(IEnumerable{InsertRequest}, CancellationToken)"/> does: they commit or roll
    /// back with it, and producers are notified only if it commits. The caller keeps ownership of the transaction.
    /// </summary>
    /// <param name="jobs">The jobs. Each one's kind is read from its args' runtime type.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>
    /// One result per job, in input order, visible to others once the transaction commits. An empty input returns an
    /// empty list without touching the database.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// A job or its options are not valid (the message names the job's index), or <paramref name="transaction"/> belongs
    /// to another database client. Nothing is inserted.
    /// </exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has already completed.</exception>
    /// <exception cref="KopiQueueConfigurationException">An args type has no valid <see cref="JobKindAttribute"/>.</exception>
    Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts several jobs on the database's fastest path and returns how many were inserted, without reading them back:
    /// binary <c>COPY</c> on PostgreSQL. Atomicity, validation and notifications are as for
    /// <see cref="InsertManyAsync(IEnumerable{InsertRequest}, CancellationToken)"/>.
    /// </summary>
    /// <param name="jobs">The jobs. Each one's kind is read from its args' runtime type.</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>The number of jobs inserted.</returns>
    /// <exception cref="ArgumentException">A job or its options are not valid; the message names the job's index. Nothing is inserted.</exception>
    /// <exception cref="KopiQueueConfigurationException">An args type has no valid <see cref="JobKindAttribute"/>.</exception>
    /// <exception cref="NotSupportedException">A job is unique. Nothing is inserted.</exception>
    Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts several jobs on the database's fastest path, inside the caller's transaction, as
    /// <see cref="InsertManyFastAsync(IEnumerable{InsertRequest}, CancellationToken)"/> does: they commit or
    /// roll back with it, and producers are notified only if it commits. The caller keeps ownership of the transaction.
    /// </summary>
    /// <param name="jobs">The jobs. Each one's kind is read from its args' runtime type.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the insert.</param>
    /// <returns>The number of jobs inserted, visible to others once the transaction commits.</returns>
    /// <exception cref="ArgumentException">
    /// A job or its options are not valid (the message names the job's index), or <paramref name="transaction"/> belongs
    /// to another database client. Nothing is inserted.
    /// </exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has already completed.</exception>
    /// <exception cref="KopiQueueConfigurationException">An args type has no valid <see cref="JobKindAttribute"/>.</exception>
    /// <exception cref="NotSupportedException">A job is unique. Nothing is inserted.</exception>
    Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>
    /// Cancels a job, on a connection the client takes from its pool.
    /// <list type="bullet">
    /// <item>A job that has not started (available, scheduled, retryable, pending) is cancelled at once and never runs.</item>
    /// <item>
    /// A running job is asked to stop: the client running it cancels the worker's <see cref="CancellationToken"/>, at once
    /// through a notification, or by polling without notifications. If the worker then throws, the cancelled
    /// token's <see cref="OperationCanceledException"/> included, the job is cancelled for good, whatever attempts are
    /// left, with that exception as its error; if it returns, the job is completed. An attempt that ended before the
    /// request arrived keeps its outcome, except that a retry or a snooze becomes a cancel. A worker that ignores its
    /// token runs on until it finishes or is rescued.
    /// </item>
    /// <item>A finalised job (completed, cancelled, discarded) is left as it is, without error.</item>
    /// </list>
    /// </summary>
    /// <remarks>
    /// <para>
    /// By polling, a cancel reaches the client running the job within its <see cref="KopiClientOptions.FetchPollInterval"/>
    /// plus the time of its polling reads before and after it. That takes longer if the database is slow, a read fails,
    /// the client hasn't started the job yet or, on SQL Server, another transaction has the job's row locked.
    /// </para>
    /// <para>
    /// If a callback registered on the worker's token throws when the client cancels it, the client logs the error and
    /// doesn't throw it, here or anywhere else: the token is cancelled all the same, and its other callbacks run.
    /// </para>
    /// </remarks>
    /// <param name="id">The job's ID.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The job as it is after the call: running is still <see cref="JobState.Running"/>.</returns>
    /// <exception cref="KopiNotFoundException">No job has that ID.</exception>
    Task<JobRow> JobCancelAsync(long id, CancellationToken cancellationToken = default);

    /// <summary>
    /// Cancels a job inside the caller's transaction, as <see cref="JobCancelAsync(long, CancellationToken)"/>
    /// does: the change commits or rolls back with the transaction, and the client running the job learns of it only if
    /// it commits. The caller keeps ownership of the transaction.
    /// </summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The job as it is after the call, visible to others once the transaction commits.</returns>
    /// <exception cref="KopiNotFoundException">No job has that ID.</exception>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    Task<JobRow> JobCancelAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>Reads a job.</summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The job, or <c>null</c> if no job has that ID.</returns>
    Task<JobRow?> JobGetAsync(long id, CancellationToken cancellationToken = default);

    /// <summary>
    /// Lists jobs, a page at a time: those that pass every filter of <paramref name="parameters"/>, sorted by
    /// <see cref="JobListParams.OrderBy"/> and then by ID. Pages are keyset pages: pass
    /// <see cref="JobListResult.NextCursor"/> as <see cref="JobListParams.After"/> to get the next one. Takes no locks.
    /// </summary>
    /// <param name="parameters">The filters, the sort, the page size and where to start. <c>null</c> returns the first 100 jobs by ID.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The page, and the cursor of the next one if there is more.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="JobListParams.Limit"/> is not from 1 to 10,000, or <see cref="JobListParams.OrderBy"/> is unknown.</exception>
    /// <exception cref="ArgumentException">
    /// A filter holds a value no job can have, or <see cref="JobListParams.After"/> is not a cursor from this method for
    /// the same sort and direction.
    /// </exception>
    Task<JobListResult> JobListAsync(JobListParams? parameters = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a job, in any state but running, on a connection the client takes from its pool. Cancel a
    /// running job first (<see cref="JobCancelAsync(long, CancellationToken)"/>), and delete it once it has stopped.
    /// </summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The deleted job as it was, or <c>null</c> if no job has that ID.</returns>
    /// <exception cref="KopiQueueJobRunningException">The job is running; it is not deleted.</exception>
    Task<JobRow?> JobDeleteAsync(long id, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a job inside the caller's transaction, as <see cref="JobDeleteAsync(long, CancellationToken)"/>
    /// does: the delete commits or rolls back with the transaction. The caller keeps ownership of the transaction.
    /// </summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The deleted job as it was, or <c>null</c> if no job has that ID.</returns>
    /// <exception cref="KopiQueueJobRunningException">The job is running; it is not deleted.</exception>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    Task<JobRow?> JobDeleteAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes up to <see cref="JobDeleteManyParams.Limit"/> jobs that pass every filter of
    /// <paramref name="parameters"/>, in ID order, in one statement. Running jobs are never deleted, and jobs
    /// being fetched or changed at that moment are skipped rather than waited for. Call it again until it returns
    /// nothing to delete every match.
    /// </summary>
    /// <param name="parameters">Which jobs, and the most to delete.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The deleted jobs as they were, in ascending ID order.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="JobDeleteManyParams.Limit"/> is not from 1 to 10,000.</exception>
    /// <exception cref="ArgumentException">
    /// No filter is set and <see cref="JobDeleteManyParams.AllJobs"/> is <c>false</c>, a filter holds a value no job can
    /// have, or <see cref="JobFilter.States"/> includes <see cref="JobState.Running"/>.
    /// </exception>
    Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams parameters, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes jobs inside the caller's transaction, as
    /// <see cref="JobDeleteManyAsync(JobDeleteManyParams, CancellationToken)"/> does. The caller keeps ownership of the
    /// transaction.
    /// </summary>
    /// <param name="parameters">Which jobs, and the most to delete.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The deleted jobs as they were, in ascending ID order.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="JobDeleteManyParams.Limit"/> is not from 1 to 10,000.</exception>
    /// <exception cref="ArgumentException">
    /// No filter is set and <see cref="JobDeleteManyParams.AllJobs"/> is <c>false</c>, a filter holds a value no job can
    /// have, <see cref="JobFilter.States"/> includes <see cref="JobState.Running"/>, or <paramref name="transaction"/>
    /// belongs to another database client.
    /// </exception>
    Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams parameters, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>
    /// Makes a job available now, on a connection the client takes from its pool, and wakes the producers of
    /// its queue.
    /// <list type="bullet">
    /// <item>
    /// A scheduled or retryable job, or a finalised one (completed, cancelled, discarded), becomes available at once. It
    /// keeps its attempt count and errors, so a job whose attempts were used up gets one more; a cancel asked of an
    /// earlier attempt no longer applies.
    /// </item>
    /// <item>An available, pending or running job is left as it is, without error.</item>
    /// </list>
    /// </summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The job as it is after the call.</returns>
    /// <exception cref="KopiNotFoundException">No job has that ID.</exception>
    /// <exception cref="InvalidOperationException">
    /// The job is unique, and another job holds its unique key in a state its uniqueness covers. Nothing changes.
    /// </exception>
    Task<JobRow> JobRetryAsync(long id, CancellationToken cancellationToken = default);

    /// <summary>
    /// Makes a job available inside the caller's transaction, as
    /// <see cref="JobRetryAsync(long, CancellationToken)"/> does: the change commits or rolls back with the transaction,
    /// and producers learn of it only if it commits. The caller keeps ownership of the transaction.
    /// </summary>
    /// <param name="id">The job's ID.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The job as it is after the call, visible to others once the transaction commits.</returns>
    /// <exception cref="KopiNotFoundException">No job has that ID.</exception>
    /// <exception cref="InvalidOperationException">
    /// The job is unique, and another job holds its unique key in a state its uniqueness covers. On PostgreSQL the
    /// transaction is then aborted, as after any failed statement.
    /// </exception>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    Task<JobRow> JobRetryAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>Reads a queue.</summary>
    /// <param name="name">The queue.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The queue, or <c>null</c> if it does not exist.</returns>
    Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken = default);

    /// <summary>Lists queues in name order, a page at a time.</summary>
    /// <param name="parameters">The page size and where to start. <c>null</c> returns the first 100.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The page, and where the next one starts if there is one.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="QueueListParams.Limit"/> is not from 1 to 10,000.</exception>
    Task<QueueListResult> QueueListAsync(QueueListParams? parameters = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Pauses a queue, or every queue for <c>"*"</c>: once a client has applied the pause, it starts no new
    /// fetches for the queue until it is resumed, and jobs already running finish. Everywhere by default: the pause is
    /// stored, every client working the queue learns of it at once through a notification, or by polling without
    /// notifications, and River clients sharing the schema obey it too. With
    /// <see cref="QueuePauseOptions.LocalOnly"/>, only this client stops. Pausing a paused queue changes nothing.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is not a strict cutoff, even for a local pause. A fetch already in progress may still take up to one batch of
    /// jobs on each client, including jobs inserted after this call returns, and they run.
    /// </para>
    /// <para>
    /// By polling, a pause reaches another client within its <see cref="KopiClientOptions.FetchPollInterval"/> plus the
    /// time of its polling reads before and after it. That takes longer if the database is slow or a read fails.
    /// </para>
    /// </remarks>
    /// <param name="name">The queue, or <c>"*"</c> for all.</param>
    /// <param name="options">Where the pause applies. <c>null</c>: everywhere.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="KopiNotFoundException">
    /// The queue does not exist (no client has worked it yet), or, locally, this client does not work it.
    /// </exception>
    Task QueuePauseAsync(string name, QueuePauseOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Pauses a queue everywhere, or every queue for <c>"*"</c>, inside the caller's transaction, as
    /// <see cref="QueuePauseAsync(string, QueuePauseOptions?, CancellationToken)"/> does: clients learn of the pause only
    /// if the transaction commits. The caller keeps ownership of the transaction.
    /// </summary>
    /// <param name="name">The queue, or <c>"*"</c> for all.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="KopiNotFoundException">The queue does not exist.</exception>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    Task QueuePauseAsync(string name, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>
    /// Resumes a queue, or every queue for <c>"*"</c>: the reverse of <see cref="QueuePauseAsync(string, QueuePauseOptions?, CancellationToken)"/>, which applies the
    /// same way. A local resume does not undo a pause everywhere, nor the other way round.
    /// </summary>
    /// <param name="name">The queue, or <c>"*"</c> for all.</param>
    /// <param name="options">Where the resume applies. <c>null</c>: everywhere.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="KopiNotFoundException">
    /// The queue does not exist, or, locally, this client does not work it.
    /// </exception>
    Task QueueResumeAsync(string name, QueuePauseOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Resumes a queue everywhere, or every queue for <c>"*"</c>, inside the caller's transaction: the reverse
    /// of <see cref="QueuePauseAsync(string, DbTransaction, CancellationToken)"/>.
    /// </summary>
    /// <param name="name">The queue, or <c>"*"</c> for all.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <exception cref="KopiNotFoundException">The queue does not exist.</exception>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    Task QueueResumeAsync(string name, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>Replaces a queue's metadata.</summary>
    /// <param name="name">The queue.</param>
    /// <param name="metadata">The new metadata, which replaces the old.</param>
    /// <param name="cancellationToken">Cancels the update.</param>
    /// <returns>The updated queue.</returns>
    /// <exception cref="KopiNotFoundException">The queue does not exist.</exception>
    Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, CancellationToken cancellationToken = default);

    /// <summary>Replaces a queue's metadata inside the caller's transaction. The caller keeps ownership of the transaction.</summary>
    /// <param name="name">The queue.</param>
    /// <param name="metadata">The new metadata, which replaces the old.</param>
    /// <param name="transaction">The caller's transaction, of the configured driver's database client.</param>
    /// <param name="cancellationToken">Cancels the update.</param>
    /// <returns>The updated queue, visible to others once the transaction commits.</returns>
    /// <exception cref="KopiNotFoundException">The queue does not exist.</exception>
    /// <exception cref="ArgumentException"><paramref name="transaction"/> belongs to another database client.</exception>
    Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, DbTransaction transaction, CancellationToken cancellationToken = default);

    /// <summary>
    /// Subscribes to this client's events of <paramref name="kinds"/>, with room for 100 events; see
    /// <see cref="KopiEventSubscription"/>.
    /// </summary>
    /// <param name="kinds">The kinds of event to deliver; at least one.</param>
    /// <returns>The subscription. Dispose it when done.</returns>
    /// <exception cref="ArgumentException"><paramref name="kinds"/> is empty.</exception>
    KopiEventSubscription Subscribe(params KopiEventKind[] kinds);

    /// <summary>Subscribes to this client's events as <paramref name="options"/> say; see <see cref="KopiEventSubscription"/>.</summary>
    /// <param name="options">The kinds of event and the buffer's capacity.</param>
    /// <returns>The subscription. Dispose it when done.</returns>
    /// <exception cref="ArgumentException">No kinds are given, or the capacity is out of range.</exception>
    KopiEventSubscription Subscribe(KopiSubscriptionOptions options);
}
#pragma warning restore RS0026

/// <summary>One job of a bulk insert (<see cref="IKopiClient.InsertManyAsync(IEnumerable{InsertRequest}, CancellationToken)"/>).</summary>
/// <example>
/// <code>
/// await client.InsertManyAsync([new(new SendEmailArgs("a@example.com", "welcome")), new(new ResizeImageArgs(42), new() { Queue = "images" })]);
/// </code>
/// </example>
public sealed class InsertRequest
{
    /// <summary>Creates a request.</summary>
    /// <param name="args">The job's arguments. The kind comes from its runtime type's <see cref="JobKindAttribute"/>.</param>
    /// <param name="options">Insert options. <c>null</c> uses the defaults (<see cref="InsertDefaults"/>).</param>
    public InsertRequest(IJobArgs args, InsertOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(args);
        Args = args;
        Options = options;
    }

    /// <summary>The job's arguments.</summary>
    public IJobArgs Args { get; }

    /// <summary>The job's insert options, or <c>null</c> for the defaults.</summary>
    public InsertOptions? Options { get; }
}

/// <summary>The outcome of inserting one job.</summary>
public class InsertResult
{
    internal InsertResult(JobRow job, bool uniqueSkippedAsDuplicate)
    {
        Job = job;
        UniqueSkippedAsDuplicate = uniqueSkippedAsDuplicate;
    }

    /// <summary>The job as stored. When <see cref="UniqueSkippedAsDuplicate"/> is <c>true</c>, the existing job.</summary>
    public JobRow Job { get; }

    /// <summary>Whether no job was inserted because a unique job with the same key exists.</summary>
    public bool UniqueSkippedAsDuplicate { get; }
}

/// <summary>The outcome of inserting one job, with its typed arguments.</summary>
/// <typeparam name="TArgs">The job's args type.</typeparam>
public sealed class InsertResult<TArgs> : InsertResult
    where TArgs : IJobArgs
{
    internal InsertResult(JobRow job, bool uniqueSkippedAsDuplicate, TArgs args)
        : base(job, uniqueSkippedAsDuplicate)
    {
        Args = args;
    }

    /// <summary>The arguments that were inserted.</summary>
    public TArgs Args { get; }
}

/// <summary>Options for <see cref="KopiClient"/>. Every option has a default.</summary>
public sealed class KopiClientOptions
{
    /// <summary>
    /// Serialises job args. Default: <see cref="SystemTextJsonArgsSerializer.Default"/>, which uses reflection.
    /// Trimmed and Native AOT apps set a <see cref="SystemTextJsonArgsSerializer"/> created from their
    /// <c>JsonSerializerContext</c>.
    /// </summary>
    /// <remarks>
    /// A client that works jobs does not start if a <see cref="SystemTextJsonArgsSerializer"/> has no JSON metadata for
    /// a worker's args type. Other implementations are not checked.
    /// </remarks>
    public IJobArgsSerializer? ArgsSerializer { get; init; }

    /// <summary>
    /// The clock: whether <see cref="InsertOptions.ScheduledAt"/> is in the future, timeouts, retry times and polling.
    /// Default: the system clock.
    /// </summary>
    public TimeProvider? TimeProvider { get; init; }

    /// <summary>
    /// The queues this client works, by name, each with its concurrency. Empty (the default) makes an
    /// insert-only client, which <see cref="KopiClient.StartAsync"/> leaves idle.
    /// </summary>
    public IReadOnlyDictionary<string, QueueOptions>? Queues { get; init; }

    /// <summary>The workers, one per job kind. Required when <see cref="Queues"/> is set.</summary>
    public WorkerRegistry? Workers { get; init; }

    /// <summary>
    /// Resolves workers and their dependencies, in a new scope per job. Default: none; workers are then
    /// created with their public constructor, or registered as instances.
    /// </summary>
    public IServiceProvider? Services { get; init; }

    /// <summary>Creates the client's loggers. Default: none.</summary>
    public ILoggerFactory? LoggerFactory { get; init; }

    /// <summary>
    /// Creates the meter for the client's metrics (<see cref="KopiQueueDiagnostics.MeterName"/>). Default: one
    /// meter that the process shares. A hosted client uses the application's, if it has one.
    /// </summary>
    public IMeterFactory? MeterFactory { get; init; }

    /// <summary>
    /// This client's name, recorded in each job it fetches (<c>attempted_by</c>) and in the leader lease: at most 127
    /// characters. Default: the machine name, the process ID and a random suffix.
    /// </summary>
    public string? ClientId { get; init; }

    /// <summary>
    /// How long a job may run unless its worker says. Default: 1 minute; at most 49 days, or
    /// <see cref="Timeout.InfiniteTimeSpan"/> for no limit.
    /// </summary>
    public TimeSpan JobTimeout { get; init; } = TimeSpan.FromMinutes(1);

    /// <summary>When a failed job runs again, unless its worker says. Default: <see cref="DefaultRetryPolicy"/>.</summary>
    public IRetryPolicy? RetryPolicy { get; init; }

    /// <summary>
    /// Middleware around every insert through this client, the first outermost (see
    /// <see cref="IJobInsertMiddleware"/>). Default: none.
    /// </summary>
    public IReadOnlyList<IJobInsertMiddleware>? InsertMiddleware { get; init; }

    /// <summary>
    /// Middleware around every attempt this client works, the first outermost (see
    /// <see cref="IWorkerMiddleware"/>). Default: none.
    /// </summary>
    public IReadOnlyList<IWorkerMiddleware>? WorkerMiddleware { get; init; }

    /// <summary>
    /// Hears about every failed attempt this client works, and may cancel the job instead of retrying it (see
    /// <see cref="IJobErrorHandler"/>). Default: none; failures are logged either way.
    /// </summary>
    public IJobErrorHandler? ErrorHandler { get; init; }

    /// <summary>
    /// Keeps exception messages and stack traces out of the job table and out of KopiQueue's spans, for apps whose
    /// exceptions may hold personal or secret data. Default: <c>false</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// When <c>true</c>, a failed attempt records the exception's type name in the job's <c>errors</c>, with no message of
    /// its own and no stack trace, and its span reports the same. An <see cref="ErrorHandler"/> still gets the exception,
    /// and what it returns in <see cref="JobErrorResult.Error"/> or <see cref="JobErrorResult.Trace"/> is recorded; what
    /// it leaves out stays withheld. The spans of inserts and of maintenance work that fail also report only the
    /// exception's type.
    /// </para>
    /// <para>
    /// It does not cover text your app gives KopiQueue on purpose (a cancel's reason), log events that carry an
    /// exception (your logging pipeline decides what they keep), or spans and logs your own code writes.
    /// </para>
    /// </remarks>
    public bool RedactErrors { get; init; }

    /// <summary>
    /// How often each queue looks for jobs when nothing wakes it, unless it has its own
    /// <see cref="QueueOptions.FetchPollInterval"/>. Default: 1 s; at most 49 days. In poll-only mode this bounds
    /// how long a job inserted by another process waits. Polling for pauses and cancels always uses this value.
    /// </summary>
    public TimeSpan FetchPollInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The least time between two fetches of a queue, which coalesces bursts of inserts, unless the queue has its own
    /// <see cref="QueueOptions.FetchCooldown"/>. Default: 100 ms; at most 49 days.
    /// </summary>
    public TimeSpan FetchCooldown { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>The most jobs one fetch takes. Default: 1,000.</summary>
    public int FetchBatchMax { get; init; } = 1_000;

    /// <summary>Whether fetching listens for insert notifications or only polls. Default: <see cref="KopiQueue.NotificationMode.Auto"/>.</summary>
    public NotificationMode NotificationMode { get; init; } = NotificationMode.Auto;

    /// <summary>How finished jobs are written. Default: <see cref="KopiQueue.CompleterMode.Batch"/>.</summary>
    public CompleterMode CompleterMode { get; init; } = CompleterMode.Batch;

    /// <summary>
    /// How long <see cref="KopiClient.StopAsync"/> waits for running jobs before it cancels them. Default:
    /// <c>null</c>, which waits until the stop's token fires; otherwise at most 49 days.
    /// </summary>
    public TimeSpan? SoftStopTimeout { get; init; }

    /// <summary>
    /// After a hard stop cancels the running jobs, how long to wait for them to finish, and then for their outcomes to be
    /// written. Default: 5 s; at most 49 days.
    /// </summary>
    public TimeSpan HardStopGrace { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How often a client that works jobs tries to become leader, and how often the leader renews its lease.
    /// Default: 5 s; at most 37 days.
    /// </summary>
    public TimeSpan ElectInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long a leader's lease lasts after each renewal: at least twice <see cref="ElectInterval"/>. A leader that cannot
    /// renew steps down when a third of it is left; a crashed leader is replaced once it expires. Default: 15 s;
    /// at most 74 days.
    /// </summary>
    public TimeSpan LeaderTtl { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// How long the leader keeps a queue's row after no client has worked the queue. The row holds the
    /// queue's pause state and metadata; its jobs are never deleted with it. Clients mark the queues they work every
    /// minute, so it must be at least 5 minutes. Default: 24 hours; <c>null</c> keeps queue rows forever.
    /// At most the database's limit: 24,855 days on SQL Server, 2,191,500 days on PostgreSQL.
    /// </summary>
    public TimeSpan? QueueRetention { get; init; } = TimeSpan.FromHours(24);

    /// <summary>
    /// How often the leader's scheduler makes due scheduled and retryable jobs available,
    /// with ±10% jitter. While a client leads, a job is therefore eligible within this interval plus 10% after its due
    /// time, plus the time one pass takes (FR-SCH-02). A retry or snooze
    /// due within one interval is made available at once instead. Default: 5 s; at most 45 days.
    /// </summary>
    public TimeSpan SchedulerInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long a job may be <c>running</c> before the leader's rescuer takes it for stuck, for example because the client
    /// running it crashed, and retries or discards it. A job whose worker's timeout
    /// is longer gets at least that long; a job with no timeout (<see cref="Timeout.InfiniteTimeSpan"/>, from its worker or
    /// from <see cref="JobTimeout"/>) is never rescued by age. Delivery is at least once: a rescued attempt may still be
    /// running somewhere, so this is also an upper bound on how long a job may run. Must be greater than
    /// <see cref="JobTimeout"/>. Default: <c>null</c>, which is <see cref="JobTimeout"/> plus 1 hour (1 hour when
    /// <see cref="JobTimeout"/> is infinite).
    /// At most the database's limit: 24,855 days on SQL Server, 2,191,500 days on PostgreSQL.
    /// </summary>
    public TimeSpan? RescueStuckJobsAfter { get; init; }

    /// <summary>
    /// How long the leader keeps a completed job after it finished, before the job cleaner deletes it.
    /// A completed unique job holds its unique slot until then. Default: 24 hours; <c>null</c> keeps
    /// completed jobs forever.
    /// At most the database's limit: 24,855 days on SQL Server, 2,191,500 days on PostgreSQL.
    /// </summary>
    public TimeSpan? CompletedJobRetention { get; init; } = TimeSpan.FromHours(24);

    /// <summary>
    /// How long the leader keeps a cancelled job after it was cancelled, before the job cleaner deletes it.
    /// Default: 24 hours; <c>null</c> keeps cancelled jobs forever.
    /// At most the database's limit: 24,855 days on SQL Server, 2,191,500 days on PostgreSQL.
    /// </summary>
    public TimeSpan? CancelledJobRetention { get; init; } = TimeSpan.FromHours(24);

    /// <summary>
    /// How long the leader keeps a discarded job (one that ran out of attempts) after it was discarded, before the job
    /// cleaner deletes it. Default: 7 days; <c>null</c> keeps discarded jobs forever.
    /// At most the database's limit: 24,855 days on SQL Server, 2,191,500 days on PostgreSQL.
    /// </summary>
    public TimeSpan? DiscardedJobRetention { get; init; } = TimeSpan.FromDays(7);

    /// <summary>
    /// How the args of unique jobs are written into their unique keys. Default:
    /// <see cref="UniqueArgsEncoding.GoCompatible"/>, which gives River's key for the same values however the args were
    /// serialised.
    /// </summary>
    public UniqueArgsEncoding UniqueArgsEncoding { get; init; } = UniqueArgsEncoding.GoCompatible;

    /// <summary>
    /// Jobs the leader inserts on a schedule. Give every client that can lead the same list. They can change
    /// at runtime through <see cref="KopiClient.PeriodicJobs"/>. An insert-only client never inserts them. Default: none.
    /// </summary>
    public IReadOnlyList<PeriodicJob>? PeriodicJobs { get; init; }
}

/// <summary>Settings of one queue.</summary>
public sealed class QueueOptions
{
    /// <summary>The most jobs of the queue this client runs at once: 1 to 10,000.</summary>
    public required int MaxWorkers { get; init; }

    /// <summary>
    /// How often this queue looks for jobs when nothing wakes it; positive, and at most 49 days. <c>null</c> (the
    /// default): the client's <see cref="KopiClientOptions.FetchPollInterval"/>.
    /// </summary>
    /// <remarks>
    /// It doesn't change how soon the queue's pauses and cancels arrive by polling. That always depends on the
    /// client's <see cref="KopiClientOptions.FetchPollInterval"/>.
    /// </remarks>
    public TimeSpan? FetchPollInterval { get; init; }

    /// <summary>
    /// The least time between two fetches of this queue; zero or more, and at most 49 days. <c>null</c> (the default):
    /// the client's <see cref="KopiClientOptions.FetchCooldown"/>.
    /// </summary>
    public TimeSpan? FetchCooldown { get; init; }
}

/// <summary>How a client learns about new jobs.</summary>
public enum NotificationMode
{
    /// <summary>Listen when the driver can (PostgreSQL), otherwise poll.</summary>
    Auto,

    /// <summary>Listen; starting fails if the driver cannot.</summary>
    ListenNotify,

    /// <summary>Only poll, for example behind PgBouncer in transaction mode.</summary>
    PollOnly,
}

/// <summary>How a client writes finished jobs.</summary>
public enum CompleterMode
{
    /// <summary>In batches of up to 2,000 every 50 ms: the fewest writes.</summary>
    Batch,

    /// <summary>Each on its own, up to 100 at once.</summary>
    Async,

    /// <summary>Each before the job's slot is freed; mainly for tests.</summary>
    Inline,
}

/// <summary>The KopiQueue client.</summary>
/// <example>
/// <code>
/// var client = new KopiClient(new NpgsqlDriver(dataSource));
/// await client.InsertAsync(new SendEmailArgs("a@example.com", "welcome"), new InsertOptions { Queue = "email" });
/// </code>
/// </example>
/// <remarks>
/// <para>
/// Thread-safe. Args are serialised by <see cref="KopiClientOptions.ArgsSerializer"/>: <c>System.Text.Json</c> with its web
/// defaults (camel-case names) unless configured, for example with a <c>JsonSerializerContext</c> for Native AOT.
/// </para>
/// <para>
/// Inserting needs no queues, workers or start step, so the client suits insert-only processes such as web
/// front-ends. It holds no connection of its own and runs no background work: each insert borrows a pooled connection
/// from the driver and returns it. One client can be shared by any number of concurrent callers, and creating one per
/// request is cheap; there is nothing to dispose.
/// </para>
/// <para>
/// To work jobs, configure <see cref="KopiClientOptions.Queues"/> and <see cref="KopiClientOptions.Workers"/>, call
/// <see cref="StartAsync"/>, and call <see cref="StopAsync"/> before the process exits. Hosting does both
/// with the application.
/// </para>
/// </remarks>
public sealed partial class KopiClient : IKopiClient
{
    private readonly IKopiDriver _driver;
    private readonly IJobArgsSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly KopiClientOptions _options;
    private readonly IJobInsertMiddleware[] _insertMiddleware;
    private readonly KopiMetrics _metrics;
    private readonly KopiTracing _tracing;
    private readonly ConcurrentDictionary<Type, IReadOnlySet<string>> _uniqueMembers = new();

    /// <summary>Creates a client on <paramref name="driver"/>.</summary>
    /// <param name="driver">The database driver, for example <c>new NpgsqlDriver(dataSource)</c>.</param>
    /// <param name="options">Serialiser, clock, and the queues and workers to work. <c>null</c> uses the defaults.</param>
    public KopiClient(IKopiDriver driver, KopiClientOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(driver);
        _driver = driver;
        _options = options ?? new KopiClientOptions();
        _serializer = _options.ArgsSerializer ?? SystemTextJsonArgsSerializer.Default;
        _timeProvider = _options.TimeProvider ?? TimeProvider.System;
        _insertMiddleware = MiddlewarePipeline.Validate(_options.InsertMiddleware, nameof(KopiClientOptions.InsertMiddleware));
        _ = MiddlewarePipeline.Validate(_options.WorkerMiddleware, nameof(KopiClientOptions.WorkerMiddleware)); // fail at construction, not at start
        if (!Enum.IsDefined(_options.UniqueArgsEncoding))
        {
            throw new ArgumentOutOfRangeException(
                nameof(options), _options.UniqueArgsEncoding, $"{nameof(KopiClientOptions.UniqueArgsEncoding)} is not a defined value.");
        }

        _metrics = new KopiMetrics(_options.MeterFactory, driver.Capabilities.DatabaseSystem);
        _tracing = new KopiTracing(driver.Capabilities.DatabaseSystem, _options.RedactErrors);
        ClientId = _options.ClientId ?? DefaultClientId();
        PeriodicJobs = new PeriodicJobBundle();
        if (_options.PeriodicJobs is { Count: > 0 } periodic)
        {
            PeriodicJobs.AddMany(periodic);
        }
    }

    /// <summary>
    /// This client's periodic jobs: those in <see cref="KopiClientOptions.PeriodicJobs"/>, and any added since.
    /// While this client leads, changes take effect at once; apply them on every client that can lead.
    /// </summary>
    public PeriodicJobBundle PeriodicJobs { get; }

    /// <summary>This client's name, recorded in the jobs it fetches.</summary>
    public string ClientId { get; }

    /// <summary>
    /// Wakes this client's producers after its own pooled inserts, whose commit it knows about (design §3, FR-DB-04).
    /// Inserts in a caller's transaction wake them only when a commit hook reports the commit (<see cref="TransactionWakes"/>).
    /// </summary>
    internal LocalWaker LocalWaker { get; } = new();

    /// <summary>The subscriptions to this client's events (FR-OBS-01).</summary>
    internal EventHub Events { get; } = new();

    /// <inheritdoc />
    public KopiEventSubscription Subscribe(params KopiEventKind[] kinds)
    {
        ArgumentNullException.ThrowIfNull(kinds);
        return Events.Subscribe(new KopiSubscriptionOptions { Kinds = kinds });
    }

    /// <inheritdoc />
    public KopiEventSubscription Subscribe(KopiSubscriptionOptions options) => Events.Subscribe(options);

    /// <summary>What reads and writes this client's job args, for the test assertions (FR-TST-01).</summary>
    internal IJobArgsSerializer ArgsSerializer => _serializer;

    /// <summary>The client's driver, for migrate-on-startup (FR-MIG-07).</summary>
    internal IKopiDriver Driver => _driver;

    /// <summary>The client's options, as given (for tests of how they are mapped).</summary>
    internal KopiClientOptions Options => _options;

#pragma warning disable RS0026 // See IKopiClient.
    /// <inheritdoc />
    public Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, InsertOptions? options = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs =>
        InsertAsync(_driver.GetExecutor(), transaction: null, args, options, cancellationToken);

    /// <inheritdoc />
    public Task<InsertResult<TArgs>> InsertAsync<TArgs>(TArgs args, DbTransaction transaction, InsertOptions? options = null, CancellationToken cancellationToken = default)
        where TArgs : IJobArgs
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return InsertAsync(_driver.GetExecutor(transaction), transaction, args, options, cancellationToken);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, CancellationToken cancellationToken = default) =>
        InsertManyInAsync(jobs, transaction: null, cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<InsertResult>> InsertManyAsync(IEnumerable<InsertRequest> jobs, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return InsertManyInAsync(jobs, transaction, cancellationToken);
    }

    /// <inheritdoc />
    public Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, CancellationToken cancellationToken = default) =>
        InsertManyFastInAsync(jobs, transaction: null, cancellationToken);

    /// <inheritdoc />
    public Task<long> InsertManyFastAsync(IEnumerable<InsertRequest> jobs, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return InsertManyFastInAsync(jobs, transaction, cancellationToken);
    }
#pragma warning restore RS0026

    private async Task<IReadOnlyList<InsertResult>> InsertManyInAsync(IEnumerable<InsertRequest> jobs, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        var requests = Requests(jobs);
        if (requests.Count == 0)
        {
            return [];
        }

        if (_insertMiddleware.Length == 0)
        {
            return await InsertManyCoreAsync(Prepare(requests), transaction, cancellationToken).ConfigureAwait(false);
        }

        var context = new InsertContext(Inserting(requests), transaction, isFast: false);
        await RunInsertMiddlewareAsync(
            context,
            async ct => context.Results = await InsertManyCoreAsync(Prepare(context.Jobs), transaction, ct).ConfigureAwait(false),
            cancellationToken).ConfigureAwait(false);
        return context.Results!;
    }

    private async Task<long> InsertManyFastInAsync(IEnumerable<InsertRequest> jobs, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        var requests = Requests(jobs);
        if (requests.Count == 0)
        {
            return 0;
        }

        if (_insertMiddleware.Length == 0)
        {
            return await InsertFastCoreAsync(Prepare(requests), transaction, cancellationToken).ConfigureAwait(false);
        }

        var context = new InsertContext(Inserting(requests), transaction, isFast: true);
        var count = 0L;
        await RunInsertMiddlewareAsync(
            context,
            async ct => count = await InsertFastCoreAsync(Prepare(context.Jobs), transaction, ct).ConfigureAwait(false),
            cancellationToken).ConfigureAwait(false);
        return count;
    }

    private async Task<IReadOnlyList<InsertResult>> InsertManyCoreAsync(JobInsertParams[] inserts, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        var results = await _tracing
            .InsertAsync(inserts, jobs => Executor(transaction).JobInsertManyAsync(jobs, cancellationToken)).ConfigureAwait(false);
        if (results.Count != inserts.Length)
        {
            throw new InvalidOperationException($"The driver returned {results.Count} rows for {inserts.Length} inserts.");
        }

        _metrics.Inserted(results);
        WakeAfterCommit(transaction, results.Where(r => r.Job.State == JobState.Available && !r.UniqueSkippedAsDuplicate).Select(r => r.Job.Queue));
        return [.. results.Select(r => new InsertResult(r.Job, r.UniqueSkippedAsDuplicate))];
    }

    private async Task<long> InsertFastCoreAsync(JobInsertParams[] inserts, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        var unique = Array.FindIndex(inserts, i => i.UniqueKey is not null);
        if (unique >= 0)
        {
            throw new NotSupportedException(
                $"Job {unique} is unique, which the fast insert does not support: it cannot return or skip duplicates. Use InsertManyAsync.");
        }

        var count = await _tracing
            .InsertAsync(inserts, jobs => Executor(transaction).JobInsertFastAsync(jobs, cancellationToken)).ConfigureAwait(false);
        _metrics.Inserted(inserts);
        WakeAfterCommit(transaction, inserts.Where(i => i.State == JobState.Available).Select(i => i.Queue));
        return count;
    }

#pragma warning disable RS0026 // See IKopiClient.
    /// <inheritdoc/>
    public async Task<JobRow> JobCancelAsync(long id, CancellationToken cancellationToken = default)
    {
        var job = await CancelAsync(_driver.GetExecutor(), id, cancellationToken).ConfigureAwait(false);
        QueueMaintainer?.CancelRunning(job); // here at once, without waiting for the notification or the poll
        return job;
    }

    /// <inheritdoc/>
    public Task<JobRow> JobCancelAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return CancelAsync(_driver.GetExecutor(transaction), id, cancellationToken);
    }

    /// <inheritdoc/>
    public Task<JobRow?> JobGetAsync(long id, CancellationToken cancellationToken = default) =>
        _driver.GetExecutor().JobGetByIdAsync(id, cancellationToken);

    /// <inheritdoc/>
    public Task<JobListResult> JobListAsync(JobListParams? parameters = null, CancellationToken cancellationToken = default) =>
        ListJobsAsync(parameters, transaction: null, cancellationToken);

    /// <summary>
    /// <see cref="JobListAsync"/>, inside the caller's transaction when there is one, so it also sees that transaction's
    /// own changes: for the test assertions (FR-TST-01).
    /// </summary>
    internal async Task<JobListResult> ListJobsAsync(JobListParams? parameters, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        parameters ??= new JobListParams();
        ArgumentOutOfRangeException.ThrowIfLessThan(parameters.Limit, 1, nameof(parameters));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(parameters.Limit, 10_000, nameof(parameters));
        if (!Enum.IsDefined(parameters.OrderBy))
        {
            throw new ArgumentOutOfRangeException(nameof(parameters), parameters.OrderBy, "OrderBy is not a known order.");
        }

        parameters.Validate(nameof(parameters));
        var after = parameters.After is null
            ? null
            : JobListCursor.Decode(parameters.After, parameters.OrderBy, parameters.Descending, nameof(parameters));
        if (parameters.MatchesNothing)
        {
            return new JobListResult { Jobs = [] };
        }

        // One more than the page, to know whether a next page exists without a second query.
        var rows = await Executor(transaction).JobListAsync(
            new JobListQuery { Filter = parameters, OrderBy = parameters.OrderBy, Descending = parameters.Descending, After = after, Max = parameters.Limit + 1 },
            cancellationToken).ConfigureAwait(false);
        if (rows.Count <= parameters.Limit)
        {
            return new JobListResult { Jobs = rows };
        }

        JobRow[] page = [.. rows.Take(parameters.Limit)];
        return new JobListResult { Jobs = page, NextCursor = JobListCursor.Encode(parameters.OrderBy, parameters.Descending, page[^1]) };
    }

    /// <inheritdoc/>
    public Task<JobRow?> JobDeleteAsync(long id, CancellationToken cancellationToken = default) =>
        DeleteAsync(_driver.GetExecutor(), id, cancellationToken);

    /// <inheritdoc/>
    public Task<JobRow?> JobDeleteAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return DeleteAsync(_driver.GetExecutor(transaction), id, cancellationToken);
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams parameters, CancellationToken cancellationToken = default)
    {
        CheckDeleteMany(parameters);
        return DeleteManyAsync(_driver.GetExecutor(), parameters, cancellationToken);
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyParams parameters, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        CheckDeleteMany(parameters);
        ArgumentNullException.ThrowIfNull(transaction);
        return DeleteManyAsync(_driver.GetExecutor(transaction), parameters, cancellationToken);
    }

    /// <inheritdoc/>
    public async Task<JobRow> JobRetryAsync(long id, CancellationToken cancellationToken = default)
    {
        var job = await RetryAsync(_driver.GetExecutor(), id, cancellationToken).ConfigureAwait(false);
        if (job.State == JobState.Available)
        {
            LocalWaker.Wake([job.Queue]); // here at once, without waiting for the notification or the poll
        }

        return job;
    }

    /// <inheritdoc/>
    public async Task<JobRow> JobRetryAsync(long id, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var job = await RetryAsync(_driver.GetExecutor(transaction), id, cancellationToken).ConfigureAwait(false);
        if (job.State == JobState.Available)
        {
            TransactionWakes.Add(transaction, LocalWaker, [job.Queue]);
        }

        return job;
    }

    /// <inheritdoc/>
    public Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return _driver.GetExecutor().QueueGetAsync(name, cancellationToken);
    }

    /// <inheritdoc/>
    public async Task<QueueListResult> QueueListAsync(QueueListParams? parameters = null, CancellationToken cancellationToken = default)
    {
        parameters ??= new QueueListParams();
        ArgumentOutOfRangeException.ThrowIfLessThan(parameters.Limit, 1, nameof(parameters));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(parameters.Limit, 10_000, nameof(parameters));

        // One more than the page, to know whether a next page exists without a second query.
        var rows = await _driver.GetExecutor()
            .QueueListAsync(new QueueListQuery { Max = parameters.Limit + 1, After = parameters.After }, cancellationToken)
            .ConfigureAwait(false);
        if (rows.Count <= parameters.Limit)
        {
            return new QueueListResult { Queues = rows };
        }

        QueueRow[] page = [.. rows.Take(parameters.Limit)];
        return new QueueListResult { Queues = page, NextCursor = page[^1].Name };
    }

    /// <inheritdoc/>
    public Task QueuePauseAsync(string name, QueuePauseOptions? options = null, CancellationToken cancellationToken = default) =>
        SetPausedAsync(name, paused: true, options, cancellationToken);

    /// <inheritdoc/>
    public Task QueueResumeAsync(string name, QueuePauseOptions? options = null, CancellationToken cancellationToken = default) =>
        SetPausedAsync(name, paused: false, options, cancellationToken);

    /// <inheritdoc/>
    public Task QueuePauseAsync(string name, DbTransaction transaction, CancellationToken cancellationToken = default) =>
        SetPausedInAsync(name, paused: true, transaction, cancellationToken);

    /// <inheritdoc/>
    public Task QueueResumeAsync(string name, DbTransaction transaction, CancellationToken cancellationToken = default) =>
        SetPausedInAsync(name, paused: false, transaction, cancellationToken);

    /// <inheritdoc/>
    public Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(metadata);
        return UpdateQueueAsync(_driver.GetExecutor(), name, metadata, cancellationToken);
    }

    /// <inheritdoc/>
    public Task<QueueRow> QueueUpdateAsync(string name, JsonObject metadata, DbTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(transaction);
        return UpdateQueueAsync(_driver.GetExecutor(transaction), name, metadata, cancellationToken);
    }

#pragma warning restore RS0026

    private static async Task<QueueRow> UpdateQueueAsync(IKopiExecutor executor, string name, JsonObject metadata, CancellationToken cancellationToken)
    {
        var row = await executor
            .QueueUpdateAsync(new QueueUpdateParams { Name = name, MetadataJson = metadata.ToJsonString() }, cancellationToken)
            .ConfigureAwait(false);
        return row ?? throw new KopiNotFoundException($"Queue '{name}' does not exist.");
    }

    /// <summary>Pauses or resumes everywhere, in the caller's transaction: clients apply it through the notification or the poll, once it commits.</summary>
    private async Task SetPausedInAsync(string name, bool paused, DbTransaction transaction, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(transaction);
        var executor = _driver.GetExecutor(transaction);
        var found = paused
            ? await executor.QueuePauseAsync(name, cancellationToken).ConfigureAwait(false)
            : await executor.QueueResumeAsync(name, cancellationToken).ConfigureAwait(false);
        if (!found)
        {
            throw new KopiNotFoundException($"Queue '{name}' does not exist.");
        }
    }

    private async Task SetPausedAsync(string name, bool paused, QueuePauseOptions? options, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        var queues = QueueMaintainer;
        if (options?.LocalOnly == true)
        {
            if (queues is null || !queues.Apply(name, paused, locally: true))
            {
                throw new KopiNotFoundException($"This client does not work queue '{name}'.");
            }

            return;
        }

        var executor = _driver.GetExecutor();
        var found = paused
            ? await executor.QueuePauseAsync(name, cancellationToken).ConfigureAwait(false)
            : await executor.QueueResumeAsync(name, cancellationToken).ConfigureAwait(false);
        if (!found)
        {
            throw new KopiNotFoundException($"Queue '{name}' does not exist.");
        }

        queues?.Apply(name, paused, locally: false); // here at once, without waiting for the notification or the poll
    }

    private static async Task<JobRow> CancelAsync(IKopiExecutor executor, long id, CancellationToken cancellationToken) =>
        await executor.JobCancelAsync(id, cancellationToken).ConfigureAwait(false)
        ?? throw new KopiNotFoundException($"Job {id} does not exist.");

    private static async Task<JobRow> RetryAsync(IKopiExecutor executor, long id, CancellationToken cancellationToken) =>
        await executor.JobRetryAsync(id, cancellationToken).ConfigureAwait(false)
        ?? throw new KopiNotFoundException($"Job {id} does not exist.");

    private static async Task<JobRow?> DeleteAsync(IKopiExecutor executor, long id, CancellationToken cancellationToken)
    {
        var result = await executor.JobDeleteAsync(id, cancellationToken).ConfigureAwait(false);
        return result switch
        {
            null => null,
            { Deleted: true } => result.Job,
            _ => throw new KopiQueueJobRunningException($"Job {id} is running, so it cannot be deleted. Cancel it, and delete it once it has stopped."),
        };
    }

    /// <summary>Checks a delete-many before any SQL runs.</summary>
    private static void CheckDeleteMany(JobDeleteManyParams parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        ArgumentOutOfRangeException.ThrowIfLessThan(parameters.Limit, 1, nameof(parameters));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(parameters.Limit, 10_000, nameof(parameters));
        if (!parameters.AllJobs && !parameters.HasFilter)
        {
            throw new ArgumentException("No filter is set, so every job would match. Set a filter, or AllJobs = true if that is what you want.", nameof(parameters));
        }

        parameters.Validate(nameof(parameters));
        if (parameters.States?.Contains(JobState.Running) == true)
        {
            throw new ArgumentException("States includes Running, but running jobs cannot be deleted: cancel them, and delete them once they have stopped.", nameof(parameters));
        }
    }

    private static async Task<IReadOnlyList<JobRow>> DeleteManyAsync(IKopiExecutor executor, JobDeleteManyParams parameters, CancellationToken cancellationToken) =>
        parameters.MatchesNothing
            ? []
            : await executor.JobDeleteManyAsync(new JobDeleteManyQuery { Filter = parameters, Max = parameters.Limit }, cancellationToken).ConfigureAwait(false);

    /// <summary>How unique keys are built for args of <paramref name="argsType"/>; their marked members are looked up once.</summary>
    private JobValidation.UniqueContext Unique(Type argsType) =>
        new(() => _uniqueMembers.GetOrAdd(argsType, _serializer.GetUniqueMemberNames), _options.UniqueArgsEncoding);

    /// <summary>
    /// Wakes this client's producers of the queues that got available jobs: now after a pooled insert, or when a commit
    /// hook reports that the caller's transaction committed.
    /// </summary>
    private void WakeAfterCommit(DbTransaction? transaction, IEnumerable<string> queues)
    {
        if (transaction is null)
        {
            LocalWaker.Wake(queues);
        }
        else
        {
            TransactionWakes.Add(transaction, LocalWaker, queues);
        }
    }

    internal IKopiExecutor Executor(DbTransaction? transaction) =>
        transaction is null ? _driver.GetExecutor() : _driver.GetExecutor(transaction);

    /// <summary>Validates and resolves one request, as an insert does: for the periodic enqueuer.</summary>
    internal JobInsertParams Prepare(InsertRequest request, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(request);
        var type = request.Args.GetType();
        return ToParams(request.Args, type, JobKindRegistry.GetKind(type), InsertOptions.Resolve(request.Options, request.Args), now, index: null);
    }

    /// <summary>The requests of a bulk insert, checked for nulls.</summary>
    private static IReadOnlyList<InsertRequest> Requests(IEnumerable<InsertRequest> jobs)
    {
        ArgumentNullException.ThrowIfNull(jobs);
        var requests = jobs as IReadOnlyList<InsertRequest> ?? [.. jobs];
        for (var i = 0; i < requests.Count; i++)
        {
            if (requests[i] is null)
            {
                throw new ArgumentException($"Job {i} is null.", nameof(jobs));
            }
        }

        return requests;
    }

    /// <summary>Validates and resolves every request before any SQL runs, so an invalid job inserts nothing.</summary>
    private JobInsertParams[] Prepare(IReadOnlyList<InsertRequest> requests)
    {
        var now = _timeProvider.GetUtcNow();
        var inserts = new JobInsertParams[requests.Count];
        for (var i = 0; i < inserts.Length; i++)
        {
            var request = requests[i];
            var type = request.Args.GetType();
            inserts[i] = ToParams(request.Args, type, JobKindRegistry.GetKind(type), InsertOptions.Resolve(request.Options, request.Args), now, i);
        }

        return inserts;
    }

    /// <summary>Validates and resolves the jobs as the insert middleware left them; <paramref name="bulk"/> numbers them in messages.</summary>
    private JobInsertParams[] Prepare(IReadOnlyList<InsertingJob> jobs, bool bulk = true) => Prepare(jobs, _timeProvider.GetUtcNow(), bulk);

    private JobInsertParams[] Prepare(IReadOnlyList<InsertingJob> jobs, DateTimeOffset now, bool bulk)
    {
        var inserts = new JobInsertParams[jobs.Count];
        for (var i = 0; i < inserts.Length; i++)
        {
            var job = jobs[i];
            inserts[i] = ToParams(job.Args, job.ArgsType, job.Kind, job.ToOptions(), now, bulk ? i : null);
        }

        return inserts;
    }

    /// <summary>The insert middleware's view of a bulk insert's requests.</summary>
    private static InsertingJob[] Inserting(IReadOnlyList<InsertRequest> requests)
    {
        var jobs = new InsertingJob[requests.Count];
        for (var i = 0; i < jobs.Length; i++)
        {
            var request = requests[i];
            var type = request.Args.GetType();
            jobs[i] = new InsertingJob(request.Args, type, JobKindRegistry.GetKind(type), InsertOptions.Resolve(request.Options, request.Args));
        }

        return jobs;
    }

    /// <summary>
    /// Validates one job and builds its insert. <paramref name="index"/> is its place in a bulk insert, for messages, or
    /// <c>null</c> for a single insert.
    /// </summary>
    private JobInsertParams ToParams(IJobArgs args, Type type, string kind, InsertOptions? options, DateTimeOffset now, int? index) =>
        index is { } i
            ? JobValidation.ToInsertParams(kind, _serializer.Serialize(args, type), options, now, $"Job {i}: ", "jobs", Unique(type))
            : JobValidation.ToInsertParams(kind, _serializer.Serialize(args, type), options, now, unique: Unique(type));

    /// <summary>
    /// Runs the insert middleware around <paramref name="insert"/>, which validates and inserts the jobs as the middleware
    /// left them.
    /// </summary>
    /// <exception cref="InvalidOperationException">A middleware returned without calling <c>next</c>.</exception>
    private async Task RunInsertMiddlewareAsync(InsertContext context, Func<CancellationToken, Task> insert, CancellationToken cancellationToken)
    {
        await MiddlewarePipeline.RunAsync(
            _insertMiddleware,
            context,
            static (middleware, c, next, ct) => middleware.InvokeAsync(c, next, ct),
            async ct =>
            {
                await insert(ct).ConfigureAwait(false);
                context.Inserted = true;
            },
            cancellationToken).ConfigureAwait(false);
        if (!context.Inserted)
        {
            throw new InvalidOperationException("An insert middleware returned without calling next, so nothing was inserted.");
        }
    }

    /// <summary>The insert middleware around the periodic enqueuer's batches (DQ-9), or <c>null</c> when there is none.</summary>
    internal PeriodicInsertPipeline? PeriodicPipeline => _insertMiddleware.Length == 0 ? null : InsertPeriodicAsync;

    private async Task InsertPeriodicAsync(
        IReadOnlyList<InsertRequest> requests,
        DateTimeOffset now,
        Func<IReadOnlyList<JobInsertParams>, CancellationToken, Task<IReadOnlyList<JobInsertResult>>> insert,
        CancellationToken cancellationToken)
    {
        var jobs = Inserting(requests);
        foreach (var job in jobs)
        {
            job.Metadata["periodic"] = true; // as it will be stored
        }

        var context = new InsertContext(jobs, transaction: null, isFast: false, isPeriodic: true);
        await RunInsertMiddlewareAsync(
            context,
            async ct =>
            {
                var results = await insert(Prepare(context.Jobs, now, bulk: true), ct).ConfigureAwait(false);
                context.Results = [.. results.Select(r => new InsertResult(r.Job, r.UniqueSkippedAsDuplicate))];
            },
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<InsertResult<TArgs>> InsertAsync<TArgs>(IKopiExecutor executor, DbTransaction? transaction, TArgs args, InsertOptions? options, CancellationToken cancellationToken)
        where TArgs : IJobArgs
    {
        ArgumentNullException.ThrowIfNull(args);
        var kind = JobKindRegistry.GetKind<TArgs>();
        if (_insertMiddleware.Length == 0)
        {
            var insert = ToParams(args, typeof(TArgs), kind, InsertOptions.Resolve(options, args), _timeProvider.GetUtcNow(), index: null);
            return await InsertOneCoreAsync(executor, transaction, args, insert, cancellationToken).ConfigureAwait(false);
        }

        var context = new InsertContext([new InsertingJob(args, typeof(TArgs), kind, InsertOptions.Resolve(options, args))], transaction, isFast: false);
        InsertResult<TArgs>? result = null;
        await RunInsertMiddlewareAsync(
            context,
            async ct =>
            {
                result = await InsertOneCoreAsync(executor, transaction, args, Prepare(context.Jobs, bulk: false)[0], ct).ConfigureAwait(false);
                context.Results = [result];
            },
            cancellationToken).ConfigureAwait(false);
        return result!;
    }

    private async Task<InsertResult<TArgs>> InsertOneCoreAsync<TArgs>(IKopiExecutor executor, DbTransaction? transaction, TArgs args, JobInsertParams insert, CancellationToken cancellationToken)
        where TArgs : IJobArgs
    {
        var results = await _tracing
            .InsertAsync([insert], jobs => executor.JobInsertManyAsync(jobs, cancellationToken)).ConfigureAwait(false);
        var result = results.Count == 1
            ? results[0]
            : throw new InvalidOperationException($"The driver returned {results.Count} rows for one insert.");
        _metrics.Inserted(results);
        if (result.Job.State == JobState.Available && !result.UniqueSkippedAsDuplicate)
        {
            WakeAfterCommit(transaction, [result.Job.Queue]);
        }

        return new InsertResult<TArgs>(result.Job, result.UniqueSkippedAsDuplicate, args);
    }
}

using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using KopiQueue.Migrations;
using Microsoft.Extensions.Logging;

namespace KopiQueue.Drivers;

/// <summary>
/// A database driver: everything database-specific that the rest of KopiQueue needs.
/// The packages <c>KopiQueue.Npgsql</c> and <c>KopiQueue.SqlServer</c> provide one each.
/// </summary>
/// <remarks>
/// Experimental (<c>KQ0001</c>) until 2.0: operations are added as features land, so implementing this interface
/// outside KopiQueue is not supported yet. Applications pass a driver to KopiQueue and normally never call it.
/// </remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public interface IKopiDriver
{
    /// <summary>What the database supports, so the core can adapt without branching on the driver type.</summary>
    DriverCapabilities Capabilities { get; }

    /// <summary>An executor that runs each operation on its own pooled connection.</summary>
    IKopiExecutor GetExecutor();

    /// <summary>
    /// An executor that runs operations on the connection and inside the transaction of <paramref name="transaction"/>,
    /// so they commit or roll back with it.
    /// </summary>
    /// <remarks>
    /// The caller owns the transaction: the executor never commits, rolls back or disposes it. Once it has completed,
    /// the executor's operations throw <see cref="InvalidOperationException"/>.
    /// </remarks>
    /// <exception cref="ArgumentException">The transaction belongs to another database client, for example a <c>SqlTransaction</c> passed to the PostgreSQL driver.</exception>
    IKopiExecutor GetExecutor(DbTransaction transaction);

    /// <summary>Creates a migrator for the driver's schema.</summary>
    /// <param name="loggerFactory">Logs each migration. <c>null</c> disables logging.</param>
    KopiMigrator CreateMigrator(ILoggerFactory? loggerFactory = null);

    /// <summary>
    /// Creates the listener that the client's notifier connects through, or returns <c>null</c>
    /// when the database cannot notify other processes, so the client polls. Returns <c>null</c> exactly
    /// when <see cref="DriverCapabilities.ListenNotify"/> is <c>false</c>.
    /// </summary>
    IKopiListener? CreateListener();

    /// <summary>
    /// What kind of error <paramref name="exception"/> is, when a write to the database threw it. The completer asks,
    /// so that it never gives up an outcome over an error that passes (<see cref="DriverErrorKind.Transient"/>), and
    /// finds an outcome the database can never store (<see cref="DriverErrorKind.Data"/>) without waiting.
    /// </summary>
    /// <remarks>
    /// The default knows no database: <see cref="DbException.IsTransient"/> and <see cref="TimeoutException"/> are
    /// <see cref="DriverErrorKind.Transient"/>, and everything else is <see cref="DriverErrorKind.Unknown"/>. A driver
    /// should name its database's error codes. When in doubt, <see cref="DriverErrorKind.Unknown"/> is the safe answer,
    /// and <see cref="DriverErrorKind.Data"/> the one to be sure of. Must not throw.
    /// </remarks>
    DriverErrorKind ClassifyError(Exception exception) =>
        exception is DbException { IsTransient: true } or TimeoutException ? DriverErrorKind.Transient : DriverErrorKind.Unknown;
}

/// <summary>What kind of error a write to the database failed with (<see cref="IKopiDriver.ClassifyError"/>).</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public enum DriverErrorKind
{
    /// <summary>The driver cannot tell. The write is tried again, and the caller finds out another way whether it can ever succeed.</summary>
    Unknown = 0,

    /// <summary>
    /// The same write can succeed later: a deadlock, a lock or statement timeout, a lost connection, a server that is
    /// stopping or read-only, or one that is out of disk space or memory.
    /// </summary>
    Transient = 1,

    /// <summary>
    /// The database refuses the data itself, so the same write fails every time: a value it cannot store, or one that
    /// breaks a constraint.
    /// </summary>
    Data = 2,
}

/// <summary>Database operations, typed: no SQL reaches the core.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public interface IKopiExecutor
{
    /// <summary>
    /// Inserts jobs and returns them as stored, in the order given. All jobs are inserted or none: in the caller's
    /// transaction, or in the driver's own. A driver with <see cref="DriverCapabilities.MaxRowsPerStatement"/>
    /// splits larger batches into several statements itself.
    /// </summary>
    /// <remarks>
    /// On a driver with <see cref="DriverCapabilities.ListenNotify"/>, the insert also notifies each queue that received
    /// <see cref="JobState.Available"/> jobs, once, in the same transaction, so the notification is delivered only if the
    /// insert commits.
    /// </remarks>
    /// <exception cref="ArgumentException">A job is malformed in a way the database cannot represent, for example a tag containing a comma.</exception>
    /// <exception cref="NotSupportedException">A job has a unique key: unique jobs are not supported yet.</exception>
    Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken);

    /// <summary>
    /// Inserts jobs on the fastest path the database has and returns how many were inserted, without reading them back:
    /// binary <c>COPY</c> when <see cref="DriverCapabilities.BulkCopy"/> is set, batched inserts otherwise.
    /// All jobs are inserted or none, and notifications follow the same rules as <see cref="JobInsertManyAsync"/>.
    /// </summary>
    /// <exception cref="ArgumentException">A job is malformed in a way the database cannot represent.</exception>
    /// <exception cref="NotSupportedException">A job has a unique key: unique jobs are not supported yet.</exception>
    Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken);

    /// <summary>Reads a job by ID, or returns <c>null</c> if there is none.</summary>
    Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken);

    /// <summary>
    /// Locks and starts up to <see cref="JobGetAvailableParams.Max"/> jobs of one queue for one client:
    /// jobs that are <see cref="JobState.Available"/> and due by the database's clock, in the order
    /// <c>priority, scheduled_at, id</c>. Each returned job is <see cref="JobState.Running"/>, its
    /// <see cref="JobRow.Attempt"/> is one higher, <see cref="JobRow.AttemptedAt"/> is the database's now, and the client
    /// ID is appended to <see cref="JobRow.AttemptedBy"/>, which keeps the newest
    /// <see cref="JobGetAvailableParams.MaxAttemptedBy"/> entries. Jobs locked by another transaction are skipped, so
    /// concurrent fetchers never get the same job.
    /// </summary>
    /// <returns>The started jobs, in fetch order. Empty when nothing is due.</returns>
    Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Starts job <see cref="JobStartParams.Id"/> in one statement, whatever its queue and priority and whether or not it
    /// is due, for the worker test harness: clients fetch with <see cref="JobGetAvailableAsync"/>. A job that is
    /// <see cref="JobState.Available"/> or <see cref="JobState.Scheduled"/> changes as if it had been fetched; its
    /// <see cref="JobRow.ScheduledAt"/> is kept. A job in any other state is left as it is. A row that another
    /// transaction holds is waited for.
    /// </summary>
    /// <returns>The started job, or <c>null</c> if no job has that ID or its state does not allow it.</returns>
    Task<JobRow?> JobStartAsync(JobStartParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Records the outcomes of finished attempts in one statement, as River's
    /// <c>JobSetStateIfRunningMany</c>. Only a job that is still <see cref="JobState.Running"/> changes; a job that was
    /// rescued, cancelled or deleted meanwhile keeps its row, except that <see cref="JobSetStateParams.MetadataUpdates"/>
    /// is merged either way. An outcome with <see cref="JobSetStateParams.RanAttempt"/> or
    /// <see cref="JobSetStateParams.RanAttemptedAt"/> changes nothing at all, metadata included, once the job is on another
    /// attempt or another run of it: it was fetched again meanwhile. A running job whose cancellation was asked for (<c>cancel_attempted_at</c> in its metadata)
    /// and whose outcome would run it again is <see cref="JobState.Cancelled"/> instead, finalised now, keeping its
    /// attempt and schedule, with the error still appended.
    /// </summary>
    /// <returns>Every given job that exists, changed or not, in ID order. A job that does not exist is left out.</returns>
    Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken);

    /// <summary>
    /// The scheduler's batch, in one statement: makes up to
    /// <see cref="JobScheduleParams.Max"/> <see cref="JobState.Scheduled"/> and <see cref="JobState.Retryable"/> jobs that
    /// are due by the database's clock <see cref="JobState.Available"/>, most overdue first. Nothing else about them
    /// changes. Jobs locked by another transaction are skipped; the statement never waits for them.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A unique job whose unique states leave out <see cref="JobState.Retryable"/> may find its slot taken by
    /// a duplicate inserted while it waited, or by another due duplicate in the same batch: the oldest due one keeps the
    /// slot if it is free. Each job that would conflict is <see cref="JobState.Discarded"/> instead, finalised at the
    /// database's now with <see cref="JobScheduleParams.UniqueConflictError"/> appended to its errors, and the rest of the
    /// batch still goes ahead. A conflicting job whose unique states include <see cref="JobState.Discarded"/> cannot be
    /// discarded without conflicting either, so it stays <see cref="JobState.Retryable"/> until the slot is free.
    /// </para>
    /// <para>
    /// On a driver with <see cref="DriverCapabilities.ListenNotify"/>, each queue that got an available job is notified once,
    /// in the same transaction, so the notification is delivered only on commit.
    /// </para>
    /// </remarks>
    /// <returns>The jobs the batch changed, in ID order: promoted and discarded.</returns>
    Task<IReadOnlyList<JobScheduleResult>> JobScheduleAsync(JobScheduleParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// The rescuer's candidates: up to <see cref="JobListStuckParams.Max"/> jobs that are
    /// <see cref="JobState.Running"/> and whose <see cref="JobRow.AttemptedAt"/> is more than
    /// <see cref="JobListStuckParams.StuckAfter"/> before the database's now, oldest attempt first (by
    /// <see cref="JobRow.AttemptedAt"/>, then <see cref="JobRow.Id"/>). With
    /// <see cref="JobListStuckParams.AfterAttemptedAt"/>, only the jobs that follow that one in this order, so a caller
    /// can read every candidate in pages. Nothing is locked or changed.
    /// </summary>
    /// <returns>The candidates, and the database's now that they were judged by.</returns>
    Task<JobListStuckResult> JobListStuckAsync(JobListStuckParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Rescues stuck jobs in one statement. A job changes only if it is still
    /// <see cref="JobState.Running"/> with the <see cref="JobRow.AttemptedAt"/> the rescuer read
    /// (<see cref="JobRescueParams.AttemptedAt"/>), so a job that finished or was fetched again since is left alone; a job
    /// another transaction holds is skipped, never waited for. A changed job gets its new state, its
    /// <see cref="JobRescueParams.ScheduledAt"/> if given, and <see cref="JobRescueParams.Error"/> appended to its errors;
    /// a <see cref="JobState.Discarded"/> one is finalised at the database's now. Its attempt is kept.
    /// </summary>
    /// <remarks>
    /// On a driver with <see cref="DriverCapabilities.ListenNotify"/>, each queue that got an
    /// <see cref="JobState.Available"/> job is notified once, in the same transaction, so only on commit.
    /// </remarks>
    /// <returns>The jobs that changed, as stored afterwards, in ID order.</returns>
    /// <exception cref="ArgumentException">A rescue sets a state other than available, retryable or discarded.</exception>
    Task<IReadOnlyList<JobRow>> JobRescueManyAsync(IReadOnlyList<JobRescueParams> jobs, CancellationToken cancellationToken);

    /// <summary>
    /// The job cleaner's batch, in one statement: deletes up to
    /// <see cref="JobDeleteFinalizedParams.Max"/> jobs that are <see cref="JobState.Completed"/>,
    /// <see cref="JobState.Cancelled"/> or <see cref="JobState.Discarded"/> and whose <see cref="JobRow.FinalizedAt"/> is
    /// older than that state's retention by the database's clock, oldest first. A state without a retention is kept, and
    /// jobs in any other state are never deleted. Rows another transaction holds are skipped, never waited for, and the
    /// state and cutoff are checked again as each row is deleted, so a job that left its finalised state meanwhile stays.
    /// Nothing else is touched and nothing is notified.
    /// </summary>
    /// <returns>The IDs of the deleted jobs, in ascending order.</returns>
    Task<IReadOnlyList<long>> JobDeleteFinalizedAsync(JobDeleteFinalizedParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Cancels job <paramref name="id"/> from outside, in one statement. A job that has not
    /// started (<see cref="JobState.Available"/>, <see cref="JobState.Scheduled"/>, <see cref="JobState.Retryable"/>,
    /// <see cref="JobState.Pending"/>) becomes <see cref="JobState.Cancelled"/> at once, finalised at the database's now,
    /// with no error appended. A <see cref="JobState.Running"/> job stays running: <c>metadata.cancel_attempted_at</c> is
    /// set to the database's now, and the control notification <c>{"action": "cancel", "job_id": …, "queue": …}</c> is
    /// sent, delivered when the transaction commits; how it ends is then up to its worker and
    /// <see cref="JobSetStateIfRunningManyAsync"/>'s guard. A finalised job is left as it is.
    /// </summary>
    /// <returns>The job as it is after the call, or <c>null</c> if no job has that ID.</returns>
    Task<JobRow?> JobCancelAsync(long id, CancellationToken cancellationToken);

    /// <summary>
    /// For external cancel without notifications: which of <paramref name="ids"/> are still
    /// <see cref="JobState.Running"/> and carry <c>metadata.cancel_attempted_at</c>. Takes no locks.
    /// </summary>
    /// <returns>Their IDs, in ascending order.</returns>
    Task<IReadOnlyList<long>> JobListCancelAttemptedAsync(IReadOnlyList<long> ids, CancellationToken cancellationToken);

    /// <summary>
    /// Lists jobs that pass <see cref="JobListQuery.Filter"/>, sorted by <see cref="JobListQuery.OrderBy"/> and then by
    /// ID, in the direction asked for, starting after <see cref="JobListQuery.After"/>. A time that is
    /// <c>null</c> sorts after every other, so last ascending and first descending. Takes no locks.
    /// </summary>
    /// <returns>Up to <see cref="JobListQuery.Max"/> jobs, in order.</returns>
    Task<IReadOnlyList<JobRow>> JobListAsync(JobListQuery query, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes job <paramref name="id"/> unless it is <see cref="JobState.Running"/>, in one statement. A
    /// job that starts running while the statement runs is not deleted.
    /// </summary>
    /// <returns>
    /// The job as it was, and whether it was deleted; or <c>null</c> if no job has that ID. A job that was not deleted is
    /// running, although the returned row can show the state it had just before it started.
    /// </returns>
    Task<JobDeleteResult?> JobDeleteAsync(long id, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes up to <see cref="JobDeleteManyQuery.Max"/> jobs that pass <see cref="JobDeleteManyQuery.Filter"/>, in ID
    /// order, in one statement. Running jobs are never deleted, and jobs another transaction holds are
    /// skipped rather than waited for.
    /// </summary>
    /// <returns>The deleted jobs, as they were, in ascending ID order.</returns>
    Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyQuery query, CancellationToken cancellationToken);

    /// <summary>
    /// Makes job <paramref name="id"/> available now, in one statement, if it is
    /// <see cref="JobState.Scheduled"/>, <see cref="JobState.Retryable"/>, <see cref="JobState.Completed"/>,
    /// <see cref="JobState.Cancelled"/> or <see cref="JobState.Discarded"/>: its state becomes
    /// <see cref="JobState.Available"/>, <see cref="JobRow.ScheduledAt"/> the database's now,
    /// <see cref="JobRow.FinalizedAt"/> <c>null</c>, and <c>metadata.cancel_attempted_at</c> is removed, so a cancel asked
    /// of an earlier attempt does not cancel the next. Its attempt count, maximum and errors are kept. A job in another
    /// state is left as it is. On a driver with <see cref="DriverCapabilities.ListenNotify"/>, the job's queue is
    /// notified as for an insert, in the same transaction.
    /// </summary>
    /// <returns>The job as it is after the call, or <c>null</c> if no job has that ID.</returns>
    /// <exception cref="InvalidOperationException">
    /// The job is unique, and another job holds its unique key in a state its uniqueness covers, so it cannot become
    /// available. Nothing changes.
    /// </exception>
    Task<JobRow?> JobRetryAsync(long id, CancellationToken cancellationToken);

    /// <summary>
    /// Tries to win the leader lease: takes it when nobody holds it, when its holder's lease has
    /// expired by the database's clock, or when <see cref="LeaderElectParams.LeaderId"/> already holds it, in which case
    /// the lease is extended and its election time kept. A won lease expires <see cref="LeaderElectParams.Ttl"/> after the
    /// database's now. Winning sends no notification. A driver whose lease can vanish when the server crashes, as in
    /// PostgreSQL's unlogged table, grants no lease while there is none until the server has been up for
    /// <see cref="LeaderElectParams.Ttl"/>, so that a leader from before the crash has stepped down (design §5.5).
    /// </summary>
    /// <returns><c>true</c> when the client holds the lease afterwards.</returns>
    Task<bool> LeaderAttemptElectAsync(LeaderElectParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Extends the lease of a leader to <see cref="LeaderElectParams.Ttl"/> after the database's now, if
    /// <see cref="LeaderElectParams.LeaderId"/> still holds it. A lease that has expired, or was given up, is not held.
    /// </summary>
    /// <returns><c>true</c> when the lease was extended; <c>false</c> when another client holds it or nobody does.</returns>
    Task<bool> LeaderAttemptReelectAsync(LeaderElectParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Gives up the lease of <paramref name="leaderId"/>, if it holds it, so that another client
    /// can win at once. A driver may expire the lease rather than delete it, as PostgreSQL's does, so that an empty table
    /// is known to mean a crash or a new table (<see cref="LeaderAttemptElectAsync"/>). On a driver with <see cref="DriverCapabilities.ListenNotify"/> it also announces the resignation on
    /// the leadership topic, in the same statement, as River does: <c>{"leader_id": "...", "action": "resigned"}</c>.
    /// </summary>
    /// <returns><c>true</c> when the client held the lease; nothing is announced otherwise.</returns>
    Task<bool> LeaderResignAsync(string leaderId, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes up to <see cref="QueueDeleteExpiredParams.Max"/> queues whose row was not updated within
    /// <see cref="QueueDeleteExpiredParams.Retention"/>, by the database's clock. Rows locked by another
    /// transaction are skipped. Jobs are not touched.
    /// </summary>
    /// <returns>The names of the deleted queues.</returns>
    Task<IReadOnlyList<string>> QueueDeleteExpiredAsync(QueueDeleteExpiredParams parameters, CancellationToken cancellationToken);

    /// <summary>
    /// Creates the rows of <paramref name="names"/> that do not exist, and sets <see cref="QueueRow.UpdatedAt"/> of the
    /// others to the database's now: a client working the queues runs it when it starts and then regularly, so
    /// the queue cleaner keeps them. Rows are locked in name order, so clients refreshing the same queues cannot deadlock.
    /// </summary>
    /// <param name="names">The queues: not empty, without duplicates.</param>
    /// <param name="cancellationToken">Cancels the statement.</param>
    /// <returns>The rows, with their pause state, in no particular order.</returns>
    Task<IReadOnlyList<QueueRow>> QueueCreateOrSetUpdatedAtManyAsync(IReadOnlyList<string> names, CancellationToken cancellationToken);

    /// <summary>Reads a queue.</summary>
    /// <returns>The queue, or <c>null</c> if it does not exist.</returns>
    Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken);

    /// <summary>Lists queues in name order, as the database sorts them.</summary>
    Task<IReadOnlyList<QueueRow>> QueueListAsync(QueueListQuery query, CancellationToken cancellationToken);

    /// <summary>
    /// Pauses queue <paramref name="name"/>, or every queue for <c>"*"</c>, as River does: a queue not yet
    /// paused gets <see cref="QueueRow.PausedAt"/> and <see cref="QueueRow.UpdatedAt"/> set to now; one already paused
    /// keeps both. Drivers that can notify then announce <c>{"action": "pause", "queue": name}</c> on the control topic,
    /// even when nothing changed, so every client applies it.
    /// </summary>
    /// <returns><c>false</c> if the named queue does not exist; always <c>true</c> for <c>"*"</c>.</returns>
    Task<bool> QueuePauseAsync(string name, CancellationToken cancellationToken);

    /// <summary>
    /// Resumes queue <paramref name="name"/>, or every queue for <c>"*"</c>: the mirror of <see cref="QueuePauseAsync"/>,
    /// announcing <c>{"action": "resume", "queue": name}</c>.
    /// </summary>
    /// <returns><c>false</c> if the named queue does not exist; always <c>true</c> for <c>"*"</c>.</returns>
    Task<bool> QueueResumeAsync(string name, CancellationToken cancellationToken);

    /// <summary>
    /// Replaces a queue's metadata and sets its <see cref="QueueRow.UpdatedAt"/> to now, as River does.
    /// Drivers that can notify announce <c>{"action": "metadata_changed", "metadata": ..., "queue": name}</c> on the
    /// control topic.
    /// </summary>
    /// <returns>The updated queue, or <c>null</c> if it does not exist.</returns>
    Task<QueueRow?> QueueUpdateAsync(QueueUpdateParams parameters, CancellationToken cancellationToken);
}

/// <summary>What a database supports. The core reads these instead of checking the driver type.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class DriverCapabilities
{
    /// <summary>
    /// Whether the database can notify other processes of inserts and control messages (PostgreSQL LISTEN/NOTIFY).
    /// When <c>false</c>, other processes find work by polling and the client wakes only its own producers.
    /// </summary>
    public required bool ListenNotify { get; init; }

    /// <summary>
    /// Whether the database has a bulk-load path for <c>InsertManyFastAsync</c> that skips returning rows
    /// (PostgreSQL <c>COPY</c>). When <c>false</c>, the fast path uses batched inserts.
    /// </summary>
    public required bool BulkCopy { get; init; }

    /// <summary>
    /// The most rows one statement may touch, or <c>null</c> for no limit. Executors split larger batches themselves, in
    /// one transaction, so a batch stays all-or-nothing; the core uses the value to cap its own batch sizes, such as
    /// <c>FetchBatchMax</c>. SQL Server uses 1,000: its batched insert statement size, safely below the
    /// 2,000-row lock-escalation cap.
    /// </summary>
    public int? MaxRowsPerStatement { get; init; }

    /// <summary>
    /// The database's name in telemetry: OpenTelemetry's value for <c>db.system.name</c>, such as
    /// <c>postgresql</c> or <c>microsoft.sql_server</c>. <c>null</c> leaves the attribute out.
    /// </summary>
    public string? DatabaseSystem { get; init; }

    /// <summary>
    /// The longest retention or rescue time the database takes, or <c>null</c> for no limit. A client that works jobs
    /// rejects a longer <c>RescueStuckJobsAfter</c>, <c>QueueRetention</c> or job retention when it starts. PostgreSQL takes
    /// 2,191,500 days (6,000 years) and SQL Server 24,855 days (about 68 years).
    /// </summary>
    public TimeSpan? MaxDuration { get; init; }
}

/// <summary>One outcome for <see cref="IKopiExecutor.JobSetStateIfRunningManyAsync"/>; a <c>null</c> field leaves its column as it is.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobSetStateParams
{
    /// <summary>The job.</summary>
    public required long Id { get; init; }

    /// <summary>
    /// The new state: any but <see cref="JobState.Running"/> and <see cref="JobState.Pending"/>.
    /// </summary>
    public required JobState State { get; init; }

    /// <summary>The attempt number to store, for an attempt that does not count.</summary>
    public int? Attempt { get; init; }

    /// <summary>
    /// The attempt that finished, as the job had it when it was fetched. When given, the outcome applies only while the job
    /// is still on that attempt. One that arrives after the job was rescued and fetched again, for example once the
    /// database is back from an outage, changes nothing, so it can't make a running job available a second time.
    /// <c>null</c>: only the state is checked.
    /// </summary>
    public int? RanAttempt { get; init; }

    /// <summary>
    /// When the attempt that finished started, as the job had <see cref="JobRow.AttemptedAt"/> when it was fetched. When
    /// given, the outcome applies only while the job still has that value. Every fetch sets it anew, so this tells one run
    /// from the next where <see cref="RanAttempt"/> can't: a snoozed or interrupted attempt doesn't count, so the next fetch
    /// gives the job the same attempt number again. An outcome written twice (its first write committed, but the reply
    /// was lost and the completer tried again) then changes nothing once the job runs again.
    /// <c>null</c>: not checked.
    /// </summary>
    public DateTimeOffset? RanAttemptedAt { get; init; }

    /// <summary>An error to append to the job's errors.</summary>
    public AttemptError? Error { get; init; }

    /// <summary>When the job was finalised.</summary>
    public DateTimeOffset? FinalizedAt { get; init; }

    /// <summary>A JSON object merged into the job's metadata at the top level.</summary>
    public string? MetadataUpdates { get; init; }

    /// <summary>When the job is due again.</summary>
    public DateTimeOffset? ScheduledAt { get; init; }
}

/// <summary>What <see cref="IKopiExecutor.JobGetAvailableAsync"/> fetches.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobGetAvailableParams
{
    /// <summary>The queue to fetch from.</summary>
    public required string Queue { get; init; }

    /// <summary>The most jobs to fetch: at least 1, and no more than <see cref="DriverCapabilities.MaxRowsPerStatement"/>.</summary>
    public required int Max { get; init; }

    /// <summary>The fetching client, recorded in <see cref="JobRow.AttemptedBy"/>.</summary>
    public required string ClientId { get; init; }

    /// <summary>How many entries <see cref="JobRow.AttemptedBy"/> keeps, newest last. Default: 100, as River.</summary>
    public int MaxAttemptedBy { get; init; } = 100;
}

/// <summary>What <see cref="IKopiExecutor.JobStartAsync"/> starts.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobStartParams
{
    /// <summary>The job.</summary>
    public required long Id { get; init; }

    /// <summary>The client that runs it, recorded in <see cref="JobRow.AttemptedBy"/>.</summary>
    public required string ClientId { get; init; }

    /// <summary>How many entries <see cref="JobRow.AttemptedBy"/> keeps, newest last. Default: 100, as for a fetch.</summary>
    public int MaxAttemptedBy { get; init; } = 100;
}

/// <summary>What one batch of <see cref="IKopiExecutor.JobScheduleAsync"/> does.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobScheduleParams
{
    /// <summary>The message KopiQueue records on a job discarded for a unique conflict.</summary>
    public const string DefaultUniqueConflictError =
        "Discarded by the scheduler: another job with the same unique key holds its unique slot, so this job cannot be retried.";

    /// <summary>The most jobs to change: at least 1.</summary>
    public required int Max { get; init; }

    /// <summary>The message of the error appended to a job discarded for a unique conflict. Default: <see cref="DefaultUniqueConflictError"/>.</summary>
    public string UniqueConflictError { get; init; } = DefaultUniqueConflictError;
}

/// <summary>A job that <see cref="IKopiExecutor.JobScheduleAsync"/> changed.</summary>
/// <param name="Id">The job.</param>
/// <param name="Queue">Its queue.</param>
/// <param name="State">Its new state: <see cref="JobState.Available"/>, or <see cref="JobState.Discarded"/> after a unique conflict.</param>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed record JobScheduleResult(long Id, string Queue, JobState State);

/// <summary>Which jobs <see cref="IKopiExecutor.JobListStuckAsync"/> lists.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobListStuckParams
{
    /// <summary>How long ago, by the database's clock, a running job's attempt must have started. Positive.</summary>
    public required TimeSpan StuckAfter { get; init; }

    /// <summary>The most jobs to list: at least 1.</summary>
    public required int Max { get; init; }

    /// <summary>
    /// The <see cref="JobRow.AttemptedAt"/> of the last job of the page before, to list the jobs after it; with
    /// <see cref="AfterId"/>. <c>null</c>, the default, lists from the oldest attempt.
    /// </summary>
    public DateTimeOffset? AfterAttemptedAt { get; init; }

    /// <summary>The <see cref="JobRow.Id"/> of the last job of the page before. Used only with <see cref="AfterAttemptedAt"/>.</summary>
    public long AfterId { get; init; }
}

/// <summary>What <see cref="IKopiExecutor.JobListStuckAsync"/> found.</summary>
/// <param name="Now">The database's now, by which the jobs were judged.</param>
/// <param name="Jobs">The candidates, oldest attempt first.</param>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed record JobListStuckResult(DateTimeOffset Now, IReadOnlyList<JobRow> Jobs);

/// <summary>One rescue for <see cref="IKopiExecutor.JobRescueManyAsync"/>.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobRescueParams
{
    /// <summary>The job.</summary>
    public required long Id { get; init; }

    /// <summary>The job's <see cref="JobRow.AttemptedAt"/> as the rescuer read it; the job changes only if it still has it.</summary>
    public required DateTimeOffset AttemptedAt { get; init; }

    /// <summary>The new state: <see cref="JobState.Available"/>, <see cref="JobState.Retryable"/> or <see cref="JobState.Discarded"/>.</summary>
    public required JobState State { get; init; }

    /// <summary>When the job is due again, for a job that is retried; <c>null</c> leaves it as it is.</summary>
    public DateTimeOffset? ScheduledAt { get; init; }

    /// <summary>The error to append, saying the job was rescued.</summary>
    public required AttemptError Error { get; init; }
}

/// <summary>Which jobs <see cref="IKopiExecutor.JobDeleteFinalizedAsync"/> deletes.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobDeleteFinalizedParams
{
    /// <summary>How long completed jobs are kept after they were finalised, or <c>null</c> to keep them. Positive.</summary>
    public TimeSpan? CompletedRetention { get; init; }

    /// <summary>How long cancelled jobs are kept after they were finalised, or <c>null</c> to keep them. Positive.</summary>
    public TimeSpan? CancelledRetention { get; init; }

    /// <summary>How long discarded jobs are kept after they were finalised, or <c>null</c> to keep them. Positive.</summary>
    public TimeSpan? DiscardedRetention { get; init; }

    /// <summary>The most jobs to delete: at least 1.</summary>
    public required int Max { get; init; }
}

/// <summary>A client asking for the leader lease (<see cref="IKopiExecutor.LeaderAttemptElectAsync"/>, <see cref="IKopiExecutor.LeaderAttemptReelectAsync"/>).</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class LeaderElectParams
{
    /// <summary>The client's ID: 1 to 127 characters.</summary>
    public required string LeaderId { get; init; }

    /// <summary>How long the lease lasts after it is won or extended. Positive.</summary>
    public required TimeSpan Ttl { get; init; }
}

/// <summary>Which jobs <see cref="IKopiExecutor.JobListAsync"/> returns.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobListQuery
{
    /// <summary>Which jobs: none of its lists is empty.</summary>
    public required JobFilter Filter { get; init; }

    /// <summary>What to sort by, before the ID.</summary>
    public JobListOrderBy OrderBy { get; init; }

    /// <summary>Sorts from the highest value down.</summary>
    public bool Descending { get; init; }

    /// <summary>Only jobs that sort after this position, or <c>null</c> to start from the first.</summary>
    public JobListPosition? After { get; init; }

    /// <summary>The most jobs to return: at least 1.</summary>
    public required int Max { get; init; }
}

/// <summary>A position in a job list: the sort value and ID of the job it follows (<see cref="JobListQuery.After"/>).</summary>
/// <param name="Id">The job's ID.</param>
/// <param name="Value">
/// Its value of <see cref="JobListQuery.OrderBy"/>, or <c>null</c> when that time is <c>null</c>; not used when sorting
/// by ID.
/// </param>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed record JobListPosition(long Id, DateTimeOffset? Value);

/// <summary>Which jobs <see cref="IKopiExecutor.JobDeleteManyAsync"/> deletes.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobDeleteManyQuery
{
    /// <summary>Which jobs: none of its lists is empty, and its states do not include <see cref="JobState.Running"/>.</summary>
    public required JobFilter Filter { get; init; }

    /// <summary>The most jobs to delete: at least 1.</summary>
    public required int Max { get; init; }
}

/// <summary>What <see cref="IKopiExecutor.JobDeleteAsync"/> did.</summary>
/// <param name="Job">The job as it was.</param>
/// <param name="Deleted"><c>false</c> when the job was running, so it was kept.</param>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed record JobDeleteResult(JobRow Job, bool Deleted);

/// <summary>Which queues <see cref="IKopiExecutor.QueueListAsync"/> returns.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class QueueListQuery
{
    /// <summary>The most queues to return: at least 1.</summary>
    public required int Max { get; init; }

    /// <summary>Only queues whose name sorts after this one, or <c>null</c> for no lower bound.</summary>
    public string? After { get; init; }

    /// <summary>Only these queues, or <c>null</c> for any.</summary>
    public IReadOnlyList<string>? Names { get; init; }
}

/// <summary>A change of a queue by <see cref="IKopiExecutor.QueueUpdateAsync"/>.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class QueueUpdateParams
{
    /// <summary>The queue.</summary>
    public required string Name { get; init; }

    /// <summary>The queue's new metadata: a JSON object, which replaces the old one.</summary>
    public required string MetadataJson { get; init; }
}

/// <summary>Which queues <see cref="IKopiExecutor.QueueDeleteExpiredAsync"/> deletes.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class QueueDeleteExpiredParams
{
    /// <summary>How long a queue is kept after its row was last updated. Positive.</summary>
    public required TimeSpan Retention { get; init; }

    /// <summary>The most queues to delete: at least 1.</summary>
    public required int Max { get; init; }
}

/// <summary>A job to insert, already serialised and validated by the core.</summary>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed class JobInsertParams
{
    /// <summary>The job's kind.</summary>
    public required string Kind { get; init; }

    /// <summary>The job's arguments as a JSON value.</summary>
    public required string ArgsJson { get; init; }

    /// <summary>The queue to run on.</summary>
    public required string Queue { get; init; }

    /// <summary>The initial state: usually <see cref="JobState.Available"/>, or <see cref="JobState.Scheduled"/> for a future <see cref="ScheduledAt"/>.</summary>
    public required JobState State { get; init; }

    /// <summary>Priority from 1 (highest) to 4.</summary>
    public required int Priority { get; init; }

    /// <summary>How many attempts the job gets.</summary>
    public required int MaxAttempts { get; init; }

    /// <summary>When the job is due, or <c>null</c> for the database's current time.</summary>
    public DateTimeOffset? ScheduledAt { get; init; }

    /// <summary>The job's metadata as a JSON object. Default: <c>{}</c>.</summary>
    public string MetadataJson { get; init; } = "{}";

    /// <summary>The job's tags. Default: none.</summary>
    public IReadOnlyList<string> Tags { get; init; } = [];

    /// <summary>The job's unique key, or <c>null</c> if the job is not unique.</summary>
    public byte[]? UniqueKey { get; init; }

    /// <summary>The states in which <see cref="UniqueKey"/> is enforced, as a bitmask.</summary>
    public byte? UniqueStates { get; init; }
}

/// <summary>A job as inserted.</summary>
/// <param name="Job">The stored row.</param>
/// <param name="UniqueSkippedAsDuplicate">
/// Whether no row was inserted because a job with the same unique key exists; <see cref="Job"/> is then that job.
/// </param>
/// <remarks>Experimental (<c>KQ0001</c>): see <see cref="IKopiDriver"/>.</remarks>
[Experimental(DiagnosticIds.ExperimentalDriver)]
public sealed record JobInsertResult(JobRow Job, bool UniqueSkippedAsDuplicate);

/// <summary>Diagnostic IDs used by KopiQueue.</summary>
public static class DiagnosticIds
{
    /// <summary>Use of the experimental driver API (<see cref="IKopiDriver"/> and related types).</summary>
    public const string ExperimentalDriver = "KQ0001";
}

using System.Data.Common;
using System.Text.Json.Nodes;

namespace KopiQueue;

/// <summary>
/// Wraps each insert through a client (FR-INS-10, design §6.4), for example to add tracing context or a tenant to the
/// jobs' metadata. Register it with <see cref="KopiClientOptions.InsertMiddleware"/> or <c>AddInsertMiddleware</c>.
/// </summary>
/// <remarks>
/// <para>
/// A middleware sees the whole batch: <c>InsertAsync</c> is a batch of one, and <c>InsertManyAsync</c> and
/// <c>InsertManyFastAsync</c> pass every job at once. It may change each job's options (<see cref="InsertingJob"/>),
/// then calls <c>next</c> once to insert them. The jobs are validated, serialised and given their unique keys after
/// every middleware has run, so an invalid change fails the insert as invalid options would.
/// </para>
/// <para>
/// The first middleware registered is the outermost. One that returns without calling <c>next</c> inserts nothing, and
/// the insert throws <see cref="InvalidOperationException"/>; one that throws fails the insert with its exception. In a
/// caller's transaction, a failure after <c>next</c> leaves the jobs in that transaction, for the caller to roll back.
/// </para>
/// <para>
/// Middleware runs for inserts through <see cref="IKopiClient"/>, the EF Core extensions included, and for the jobs the
/// leader inserts for <see cref="KopiClientOptions.PeriodicJobs"/> (<see cref="InsertContext.IsPeriodic"/>). One
/// instance serves every insert of the client, concurrently, so it must be thread-safe.
/// </para>
/// <para>
/// Periodic jobs that are due together are one batch, with no caller: ambient state such as the current request's is
/// not there. They run through the middleware of whichever client leads, so register the same middleware on every
/// client. A tick stays unique whatever the middleware changes, unless it sets <see cref="InsertingJob.Unique"/>, which
/// replaces the tick's uniqueness. If the middleware throws, makes a job invalid or does not call <c>next</c>, none of
/// the batch is inserted, the error is logged, and the batch is tried again, middleware included, after a few seconds.
/// Once the batch is inserted, an exception is only logged.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// public sealed class TenantInsertMiddleware(ITenantAccessor tenants) : IJobInsertMiddleware
/// {
///     public Task InvokeAsync(InsertContext context, Func&lt;CancellationToken, Task&gt; next, CancellationToken cancellationToken)
///     {
///         foreach (var job in context.Jobs)
///         {
///             job.Metadata["tenant"] = tenants.Current;
///         }
///
///         return next(cancellationToken);
///     }
/// }
/// </code>
/// </example>
public interface IJobInsertMiddleware
{
    /// <summary>Handles one insert of <see cref="InsertContext.Jobs"/>.</summary>
    /// <param name="context">The jobs being inserted, and how.</param>
    /// <param name="next">Runs the next middleware, and finally the insert. Call it once.</param>
    /// <param name="cancellationToken">The insert's cancellation token.</param>
    /// <returns>A task that completes when the insert is done.</returns>
#pragma warning disable CA1716 // "next" is the conventional name of a middleware's continuation in .NET.
    Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken);
#pragma warning restore CA1716
}

/// <summary>
/// Wraps each attempt to work a job (FR-EXE-09, design §5.2 and §6.4), for example for a logging scope, a tenant
/// context or metrics. Register it with <see cref="KopiClientOptions.WorkerMiddleware"/> or <c>AddWorkerMiddleware</c>.
/// </summary>
/// <remarks>
/// <para>
/// The pipeline runs in the job's DI scope, after its args are deserialised and its worker is created, and within the
/// job's timeout: <c>cancellationToken</c> is the worker's. <c>next</c> runs the next middleware, and finally the
/// worker. A middleware may pass it another token, for example one linked to its own.
/// </para>
/// <para>
/// The first middleware registered is the outermost. What a middleware throws counts as the worker's: an error to
/// retry, or <see cref="JobControl.Cancel"/> and <see cref="JobControl.Snooze"/> as usual. One that returns without
/// calling <c>next</c> skips the worker, and the job completes. Calling <c>next</c> twice throws
/// <see cref="InvalidOperationException"/>.
/// </para>
/// <para>
/// Middleware does not run when the job's args cannot be deserialised, its worker cannot be created, or no worker is
/// registered for its kind: those attempts fail before the pipeline. One instance serves every job of the client,
/// concurrently, so it must be thread-safe; scoped services come from <see cref="JobContext.Services"/>.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// public sealed class LoggingScopeMiddleware(ILogger&lt;LoggingScopeMiddleware&gt; logger) : IWorkerMiddleware
/// {
///     public async Task InvokeAsync(JobContext context, Func&lt;CancellationToken, Task&gt; next, CancellationToken cancellationToken)
///     {
///         using (logger.BeginScope(new Dictionary&lt;string, object&gt; { ["JobId"] = context.Job.Id, ["JobKind"] = context.Job.Kind }))
///         {
///             await next(cancellationToken);
///         }
///     }
/// }
/// </code>
/// </example>
public interface IWorkerMiddleware
{
    /// <summary>Handles one attempt of <see cref="JobContext.Job"/>.</summary>
    /// <param name="context">The job and its scope.</param>
    /// <param name="next">Runs the next middleware, and finally the worker. Call it at most once.</param>
    /// <param name="cancellationToken">The worker's token: cancelled by the job's timeout, an external cancel or a hard stop.</param>
    /// <returns>A task that completes when the attempt is done.</returns>
#pragma warning disable CA1716 // "next" is the conventional name of a middleware's continuation in .NET.
    Task InvokeAsync(JobContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken);
#pragma warning restore CA1716
}

/// <summary>One insert, as insert middleware sees it (<see cref="IJobInsertMiddleware"/>).</summary>
public sealed class InsertContext
{
    internal InsertContext(IReadOnlyList<InsertingJob> jobs, DbTransaction? transaction, bool isFast, bool isPeriodic = false)
    {
        Jobs = jobs;
        Transaction = transaction;
        IsFast = isFast;
        IsPeriodic = isPeriodic;
    }

    /// <summary>The jobs, in the order they were given. Middleware may change their options, not the list.</summary>
    public IReadOnlyList<InsertingJob> Jobs { get; }

    /// <summary>The caller's transaction, or <c>null</c> when the client inserts on a connection of its own.</summary>
    public DbTransaction? Transaction { get; }

    /// <summary>Whether this is <see cref="IKopiClient.InsertManyFastAsync"/>, which returns a count instead of rows.</summary>
    public bool IsFast { get; }

    /// <summary>
    /// Whether the leader is inserting periodic jobs (<see cref="KopiClientOptions.PeriodicJobs"/>), so there is no
    /// caller. A tick that was already inserted is a duplicate in <see cref="Results"/>.
    /// </summary>
    public bool IsPeriodic { get; }

    /// <summary>
    /// The stored jobs, in the order of <see cref="Jobs"/>, once <c>next</c> has returned; <c>null</c> before then, and
    /// always for a fast insert.
    /// </summary>
    public IReadOnlyList<InsertResult>? Results { get; internal set; }

    /// <summary>Whether the insert ran: <c>next</c> reached the database and returned.</summary>
    internal bool Inserted { get; set; }
}

/// <summary>
/// A job about to be inserted, as insert middleware sees it (<see cref="IJobInsertMiddleware"/>): its args, and its
/// options with the defaults and the args' own defaults (<see cref="IJobArgsWithInsertOptions"/>) applied.
/// </summary>
/// <remarks>
/// Changes are validated when the job is inserted, as <see cref="InsertOptions"/> are. <see cref="Metadata"/> and
/// <see cref="Tags"/> are this job's own copies, so changing them changes nothing the caller passed in.
/// </remarks>
public sealed class InsertingJob
{
    internal InsertingJob(IJobArgs args, Type argsType, string kind, InsertOptions? options)
    {
        Args = args;
        ArgsType = argsType;
        Kind = kind;
        Queue = options?.Queue ?? InsertDefaults.Queue;
        Priority = options?.Priority ?? InsertDefaults.Priority;
        ScheduledAt = options?.ScheduledAt;
        MaxAttempts = options?.MaxAttempts ?? InsertDefaults.MaxAttempts;
        Tags = [.. options?.Tags ?? []];
        Metadata = options?.Metadata?.DeepClone() as JsonObject ?? [];
        Unique = options?.Unique;
    }

    /// <summary>The job's args. They are serialised after every middleware has run.</summary>
    public IJobArgs Args { get; }

    /// <summary>The job's kind, from its args type.</summary>
    public string Kind { get; }

    /// <summary>The queue (<see cref="InsertOptions.Queue"/>).</summary>
    public string Queue { get; set; }

    /// <summary>The priority, from 1 (highest) to 4 (<see cref="InsertOptions.Priority"/>).</summary>
    public int Priority { get; set; }

    /// <summary>When the job is due, or <c>null</c> for now (<see cref="InsertOptions.ScheduledAt"/>).</summary>
    public DateTimeOffset? ScheduledAt { get; set; }

    /// <summary>How many attempts the job gets (<see cref="InsertOptions.MaxAttempts"/>).</summary>
    public int MaxAttempts { get; set; }

    /// <summary>The tags (<see cref="InsertOptions.Tags"/>).</summary>
    public IList<string> Tags { get; }

    /// <summary>The metadata (<see cref="InsertOptions.Metadata"/>).</summary>
    public JsonObject Metadata { get; }

    /// <summary>
    /// How the job is unique, or <c>null</c> (<see cref="InsertOptions.Unique"/>). The key is computed from the final
    /// options, so a changed <see cref="Queue"/> is part of a key that includes the queue.
    /// </summary>
    public UniqueOptions? Unique { get; set; }

    /// <summary>The type the args are serialised as: <c>TArgs</c> for a single insert, the runtime type in a bulk one.</summary>
    internal Type ArgsType { get; }

    /// <summary>The options to validate and insert.</summary>
    internal InsertOptions ToOptions() => new()
    {
        Queue = Queue,
        Priority = Priority,
        ScheduledAt = ScheduledAt,
        MaxAttempts = MaxAttempts,
        Tags = [.. Tags],
        Metadata = Metadata,
        Unique = Unique,
    };
}

/// <summary>One attempt of a job, as worker middleware sees it (<see cref="IWorkerMiddleware"/>).</summary>
public sealed class JobContext
{
    internal JobContext(JobRow job, IJobArgs args, Type workerType, IServiceProvider services)
    {
        Job = job;
        Args = args;
        WorkerType = workerType;
        Services = services;
    }

    /// <summary>The job as fetched for this attempt: running, with <see cref="JobRow.Attempt"/> counting it.</summary>
    public JobRow Job { get; }

    /// <summary>The job's deserialised args, the same instance the worker gets.</summary>
    public IJobArgs Args { get; }

    /// <summary>The type of the worker that runs the job.</summary>
    public Type WorkerType { get; }

    /// <summary>The job's DI scope, which the worker was created from; an empty provider for a client without DI.</summary>
    public IServiceProvider Services { get; }
}

/// <summary>Builds middleware pipelines.</summary>
internal static class MiddlewarePipeline
{
    /// <summary>
    /// Runs <paramref name="middleware"/> around <paramref name="terminal"/>, the first outermost. Each <c>next</c> runs
    /// once: a second call throws.
    /// </summary>
    public static Task RunAsync<TContext, TMiddleware>(
        IReadOnlyList<TMiddleware> middleware,
        TContext context,
        Func<TMiddleware, TContext, Func<CancellationToken, Task>, CancellationToken, Task> invoke,
        Func<CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        var next = terminal;
        for (var i = middleware.Count - 1; i >= 0; i--)
        {
            var current = middleware[i];
            var inner = Once(next, current!.GetType());
            next = ct => invoke(current, context, inner, ct) ?? throw new InvalidOperationException($"Middleware {current.GetType().FullName} returned a null task.");
        }

        return next(cancellationToken);
    }

    /// <summary>Checks a list of middleware from the options: no null entries.</summary>
    public static TMiddleware[] Validate<TMiddleware>(IReadOnlyList<TMiddleware>? middleware, string name)
        where TMiddleware : class
    {
        if (middleware is null || middleware.Count == 0)
        {
            return [];
        }

        var copy = middleware.ToArray();
        var missing = Array.IndexOf(copy, null);
        return missing < 0 ? copy : throw new ArgumentException($"{name}[{missing}] is null.", name);
    }

    private static Func<CancellationToken, Task> Once(Func<CancellationToken, Task> next, Type caller)
    {
        var called = 0;
        return ct => Interlocked.Exchange(ref called, 1) == 0
            ? next(ct)
            : throw new InvalidOperationException($"Middleware {caller.FullName} called next more than once.");
    }
}

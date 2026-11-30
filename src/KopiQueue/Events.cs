using System.Threading.Channels;
using KopiQueue.Execution;

namespace KopiQueue;

/// <summary>What happened (<see cref="KopiEvent.Kind"/>; FR-OBS-01).</summary>
public enum KopiEventKind
{
    /// <summary>A job this client worked completed.</summary>
    JobCompleted,

    /// <summary>
    /// An attempt of a job this client worked failed. The job's <see cref="JobRow.State"/> says what happens next:
    /// <see cref="JobState.Retryable"/> or <see cref="JobState.Available"/> to run again, or
    /// <see cref="JobState.Discarded"/> when no attempts are left.
    /// </summary>
    JobFailed,

    /// <summary>
    /// A job this client worked was cancelled: by its worker (<see cref="JobControl.Cancel"/>), by the error handler, or
    /// from outside while it ran.
    /// </summary>
    JobCancelled,

    /// <summary>A job this client worked was snoozed (<see cref="JobControl.Snooze"/>).</summary>
    JobSnoozed,

    /// <summary>One of this client's queues paused: it fetches no more jobs.</summary>
    QueuePaused,

    /// <summary>One of this client's queues resumed fetching.</summary>
    QueueResumed,
}

/// <summary>Something that happened in a client, as a subscription delivers it (<see cref="IKopiClient.Subscribe(KopiEventKind[])"/>).</summary>
public sealed class KopiEvent
{
    private KopiEvent(KopiEventKind kind, string queue, JobRow? job, JobStatistics? statistics)
    {
        Kind = kind;
        Queue = queue;
        Job = job;
        Statistics = statistics;
    }

    /// <summary>What happened. A subscription delivers only the kinds it asked for.</summary>
    public KopiEventKind Kind { get; }

    /// <summary>The queue: the job's for a job event, the one that paused or resumed for a queue event.</summary>
    public string Queue { get; }

    /// <summary>For a job event, the job as stored after the attempt; <c>null</c> for a queue event.</summary>
    public JobRow? Job { get; }

    /// <summary>For a job event, how long the attempt waited, ran and took to store; <c>null</c> for a queue event.</summary>
    public JobStatistics? Statistics { get; }

    internal static KopiEvent ForJob(KopiEventKind kind, JobRow job, JobStatistics stats) => new(kind, job.Queue, job, stats);

    internal static KopiEvent ForQueue(KopiEventKind kind, string queue) => new(kind, queue, null, null);
}

/// <summary>Timing of one attempt of a job (<see cref="KopiEvent.Statistics"/>).</summary>
public sealed class JobStatistics
{
    internal JobStatistics(TimeSpan queueWaitDuration, TimeSpan runDuration, TimeSpan completeDuration)
    {
        QueueWaitDuration = queueWaitDuration;
        RunDuration = runDuration;
        CompleteDuration = completeDuration;
    }

    /// <summary>
    /// How long the job waited between being due (its <see cref="JobRow.ScheduledAt"/>) and being fetched for this attempt,
    /// by the database's clock. Zero when it was fetched as soon as it was due.
    /// </summary>
    public TimeSpan QueueWaitDuration { get; }

    /// <summary>How long the attempt ran: the worker and its middleware, measured by this client.</summary>
    public TimeSpan RunDuration { get; }

    /// <summary>How long the outcome took to be stored, from the attempt's end to the write's commit.</summary>
    public TimeSpan CompleteDuration { get; }

    /// <summary>How long a fetched job had been due, by the database's clock; zero when it was fetched early.</summary>
    internal static TimeSpan QueueWait(JobRow job) =>
        job.AttemptedAt is { } attemptedAt && attemptedAt > job.ScheduledAt ? attemptedAt - job.ScheduledAt : TimeSpan.Zero;
}

/// <summary>Settings for <see cref="IKopiClient.Subscribe(KopiSubscriptionOptions)"/>.</summary>
public sealed class KopiSubscriptionOptions
{
    /// <summary>The largest <see cref="Capacity"/>.</summary>
    public const int MaxCapacity = 100_000;

    /// <summary>The kinds of event to deliver; at least one. Subscribe to the kinds you handle, so new kinds change nothing.</summary>
    public IReadOnlyList<KopiEventKind> Kinds { get; init; } = [];

    /// <summary>
    /// How many events the subscription holds before it drops new ones (<see cref="KopiEventSubscription.Dropped"/>):
    /// 1 to <see cref="MaxCapacity"/>. Default: 100.
    /// </summary>
    public int Capacity { get; init; } = 100;
}

/// <summary>
/// A subscription to a client's events (FR-OBS-01, design §3.1). Read <see cref="Reader"/>, and dispose the subscription
/// when done.
/// </summary>
/// <remarks>
/// <para>
/// Events are for observing work, such as logging and metrics, not for business events that must arrive: the buffer is
/// bounded, and when it is full a new event is dropped and counted in <see cref="Dropped"/>, so a slow reader never
/// slows the client. Insert a job when something must happen reliably.
/// </para>
/// <para>
/// A subscription sees only the jobs this client works, after their outcome is stored, and only this client's queues.
/// To observe a cluster, subscribe on every client. Subscribe before <see cref="KopiClient.StartAsync"/> to see the first
/// jobs. The reader completes when the subscription is disposed or the client stops working; events already buffered
/// can still be read.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// using var events = client.Subscribe(KopiEventKind.JobCompleted, KopiEventKind.JobFailed);
/// await foreach (var e in events.Reader.ReadAllAsync(stoppingToken))
/// {
///     logger.LogInformation("{Kind}: job {Id} ran for {Run}", e.Kind, e.Job!.Id, e.Statistics!.RunDuration);
/// }
/// </code>
/// </example>
public sealed class KopiEventSubscription : IDisposable
{
    private readonly Channel<KopiEvent> _channel;
    private readonly EventHub _hub;
    private readonly bool[] _wanted;
    private long _dropped;

    internal KopiEventSubscription(EventHub hub, IReadOnlyList<KopiEventKind> kinds, int capacity)
    {
        _hub = hub;
        Kinds = [.. kinds.Distinct()];
        _wanted = new bool[Enum.GetValues<KopiEventKind>().Length];
        foreach (var kind in Kinds)
        {
            _wanted[(int)kind] = true;
        }

        _channel = Channel.CreateBounded<KopiEvent>(
            new BoundedChannelOptions(capacity) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = false, SingleWriter = false },
            _ => Interlocked.Increment(ref _dropped));
    }

    /// <summary>The events, in the order the client published them.</summary>
    public ChannelReader<KopiEvent> Reader => _channel.Reader;

    /// <summary>The kinds this subscription delivers.</summary>
    public IReadOnlyList<KopiEventKind> Kinds { get; }

    /// <summary>How many events were dropped because the buffer was full.</summary>
    public long Dropped => Interlocked.Read(ref _dropped);

    /// <summary>Ends the subscription: the reader completes once the buffered events are read.</summary>
    public void Dispose()
    {
        _hub.Remove(this);
        Complete();
    }

    internal void Publish(KopiEvent e)
    {
        if (_wanted[(int)e.Kind])
        {
            _channel.Writer.TryWrite(e); // never waits: a full buffer drops the event and counts it
        }
    }

    internal void Complete() => _channel.Writer.TryComplete();
}

/// <summary>A client's subscriptions, and the events it publishes to them (design §3.1, "Event bus").</summary>
internal sealed class EventHub
{
    private readonly object _lock = new();
    private KopiEventSubscription[] _subscriptions = [];
    private bool _closed;

    /// <summary>Whether anyone listens: publishers skip building events when not.</summary>
    public bool HasSubscribers => Volatile.Read(ref _subscriptions).Length > 0;

    public KopiEventSubscription Subscribe(KopiSubscriptionOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Kinds, nameof(options));
        if (options.Kinds.Count == 0)
        {
            throw new ArgumentException("Subscribe to at least one kind of event.", nameof(options));
        }

        foreach (var kind in options.Kinds)
        {
            if (!Enum.IsDefined(kind))
            {
                throw new ArgumentOutOfRangeException(nameof(options), kind, "Not a defined event kind.");
            }
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(options.Capacity, 1, nameof(options));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.Capacity, KopiSubscriptionOptions.MaxCapacity, nameof(options));
        var subscription = new KopiEventSubscription(this, options.Kinds, options.Capacity);
        lock (_lock)
        {
            if (_closed)
            {
                subscription.Complete(); // the client has stopped: nothing more will come
            }
            else
            {
                _subscriptions = [.. _subscriptions, subscription];
            }
        }

        return subscription;
    }

    public void Remove(KopiEventSubscription subscription)
    {
        lock (_lock)
        {
            _subscriptions = [.. _subscriptions.Where(s => !ReferenceEquals(s, subscription))];
        }
    }

    public void Publish(KopiEvent e)
    {
        foreach (var subscription in Volatile.Read(ref _subscriptions))
        {
            subscription.Publish(e);
        }
    }

    /// <summary>Publishes the events of a batch of stored completions (NFR-REL-03: only after the write committed).</summary>
    public void PublishCompleted(IReadOnlyList<CompletedJob> completed, TimeProvider time)
    {
        if (!HasSubscribers)
        {
            return;
        }

        foreach (var (completion, row) in completed)
        {
            if (row is not null && EventKindFor(completion, row) is { } kind)
            {
                var store = completion.CompletingTimestamp == 0 ? TimeSpan.Zero : time.GetElapsedTime(completion.CompletingTimestamp);
                Publish(KopiEvent.ForJob(kind, row, new JobStatistics(JobStatistics.QueueWait(completion.Job), completion.Duration, store)));
            }
        }
    }

    /// <summary>Ends every subscription: the client has stopped working. Later subscriptions end at once.</summary>
    public void Close()
    {
        KopiEventSubscription[] subscriptions;
        lock (_lock)
        {
            _closed = true;
            subscriptions = _subscriptions;
            _subscriptions = [];
        }

        foreach (var subscription in subscriptions)
        {
            subscription.Complete();
        }
    }

    /// <summary>
    /// The event for a stored completion, from the row as written: a job cancelled from outside while it ran is
    /// <see cref="KopiEventKind.JobCancelled"/> whatever its worker did. <c>null</c> when there is none: an interrupted
    /// attempt, or a row that the write did not change because the job was no longer running.
    /// </summary>
    internal static KopiEventKind? EventKindFor(JobCompletion completion, JobRow row)
    {
        if (row.State == JobState.Cancelled)
        {
            return KopiEventKind.JobCancelled;
        }

        // The executor's outcomes (design §5.2): only a failure carries an error without cancelling, only a snooze
        // updates the metadata without one, and an interrupted attempt does neither.
        return completion switch
        {
            { State: JobState.Completed } when row.State == JobState.Completed => KopiEventKind.JobCompleted,
            { Error: not null } when row.State is JobState.Retryable or JobState.Available or JobState.Discarded => KopiEventKind.JobFailed,
            { Error: null, MetadataUpdates: not null } when row.State is JobState.Scheduled or JobState.Available => KopiEventKind.JobSnoozed,
            _ => null,
        };
    }
}

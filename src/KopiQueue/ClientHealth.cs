namespace KopiQueue;

/// <summary>What a client is doing, for the health checks (FR-OBS-05).</summary>
internal enum ClientState
{
    /// <summary>It has no queues and no workers, so it never works jobs.</summary>
    InsertOnly,

    /// <summary>It has queues and workers, but has not started working.</summary>
    NotStarted,

    /// <summary>It is working jobs.</summary>
    Working,

    /// <summary>It is stopping: it fetches nothing more, and waits for its running jobs.</summary>
    Stopping,

    /// <summary>It has stopped for good.</summary>
    Stopped,
}

/// <summary>A client's health at one moment (FR-OBS-05, design §10).</summary>
/// <param name="State">What the client is doing.</param>
/// <param name="Producers">Its producers, by queue. Empty unless it is working.</param>
/// <param name="Notifier">Its notifier, or <c>null</c> when it only polls, or is not working.</param>
/// <param name="Completer">Its completer, or <c>null</c> when it is not working.</param>
internal sealed record ClientHealth(
    ClientState State,
    IReadOnlyList<ProducerHealth> Producers,
    NotifierHealth? Notifier,
    CompleterHealth? Completer = null);

/// <summary>A completer's health at one moment: the outcomes of finished attempts that it has not stored yet.</summary>
/// <param name="Pending">How many outcomes it has taken and not yet stored or given up.</param>
/// <param name="OldestPendingAge">How long the oldest of them has waited; zero when there is none.</param>
/// <param name="FailedWrites">How many writes have failed since the last one that succeeded.</param>
/// <param name="LastError">Why the last of them failed.</param>
internal sealed record CompleterHealth(int Pending, TimeSpan OldestPendingAge, int FailedWrites, Exception? LastError);

/// <summary>A producer's health at one moment.</summary>
/// <param name="Queue">The queue.</param>
/// <param name="Running">How many jobs are running.</param>
/// <param name="MaxWorkers">The most jobs that may run at once.</param>
/// <param name="IsPaused">Whether the queue is paused here, so nothing is fetched.</param>
/// <param name="HasEnded">Whether the fetch loop ended, so nothing is fetched any more.</param>
/// <param name="FailedFetches">How many fetches have failed since the last one that succeeded.</param>
/// <param name="LastError">Why the last of them failed.</param>
/// <param name="FetchingFor">How long the fetch in progress has been running, or <c>null</c> when there is none.</param>
internal sealed record ProducerHealth(
    string Queue,
    int Running,
    int MaxWorkers,
    bool IsPaused,
    bool HasEnded,
    int FailedFetches,
    Exception? LastError,
    TimeSpan? FetchingFor);

/// <summary>A notifier's health at one moment (NFR-REL-04a).</summary>
/// <param name="IsConnected">Whether its connection is open, as far as it knows: a silently dead one counts until it is detected.</param>
/// <param name="IsDisabled">Whether it gave up for good after a configuration error, so the client only polls.</param>
/// <param name="Reconnects">How many times it has connected again after its first connection.</param>
/// <param name="LastReconnectAt">When it last did, or <c>null</c> if it never has.</param>
internal sealed record NotifierHealth(bool IsConnected, bool IsDisabled, int Reconnects, DateTimeOffset? LastReconnectAt);

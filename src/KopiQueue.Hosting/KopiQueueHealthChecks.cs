using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace KopiQueue.Hosting;

/// <summary>Whether the client can read its tables (FR-OBS-05, NFR-REL-04).</summary>
internal sealed class KopiQueueDatabaseHealthCheck(KopiClient client) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            await client.PingAsync(cancellationToken).ConfigureAwait(false);
            return HealthCheckResult.Healthy("The database answers.");
        }
#pragma warning disable CA1031 // Whatever makes the read fail makes the database unhealthy.
        catch (Exception e)
#pragma warning restore CA1031
        {
            // A provider can report a cancelled command as its own error (SqlClient: a SqlException). The health check
            // service reports a timeout only for a cancellation.
            cancellationToken.ThrowIfCancellationRequested();
            return new HealthCheckResult(context.Registration.FailureStatus, "KopiQueue's tables could not be read.", e);
        }
    }
}

/// <summary>Whether the client's producers fetch jobs (FR-OBS-05, NFR-REL-04).</summary>
internal sealed class KopiQueueProducersHealthCheck(KopiClient client) : IHealthCheck
{
    /// <summary>A fetch that runs for longer than this counts as stuck. The drivers' commands time out after 30 s by default.</summary>
    internal static readonly TimeSpan StuckAfter = TimeSpan.FromMinutes(1);

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(Check(client.GetHealth(), context.Registration.FailureStatus));

    internal static HealthCheckResult Check(ClientHealth health, HealthStatus failure)
    {
        switch (health.State)
        {
            case ClientState.InsertOnly:
                return HealthCheckResult.Healthy("The client only inserts jobs.");
            case ClientState.NotStarted:
                return new HealthCheckResult(failure, "The client has not started working jobs.");
            case ClientState.Stopping:
                return HealthCheckResult.Degraded("The client is stopping, and fetches no more jobs.");
            case ClientState.Stopped:
                return new HealthCheckResult(failure, "The client has stopped.");
        }

        var problems = new List<string>();
        var data = new Dictionary<string, object>(StringComparer.Ordinal);
        foreach (var producer in health.Producers)
        {
            data[producer.Queue + ".running"] = producer.Running;
            data[producer.Queue + ".maxWorkers"] = producer.MaxWorkers;
            data[producer.Queue + ".paused"] = producer.IsPaused;
            data[producer.Queue + ".failedFetches"] = producer.FailedFetches;
            if (Problem(producer) is { } problem)
            {
                problems.Add($"Queue '{producer.Queue}' {problem}.");
            }
        }

        return problems.Count == 0
            ? HealthCheckResult.Healthy("Every queue's producer is running.", data)
            : new HealthCheckResult(failure, string.Join(' ', problems), health.Producers.FirstOrDefault(p => Problem(p) is not null)?.LastError, data);
    }

    private static string? Problem(ProducerHealth producer) => producer switch
    {
        { HasEnded: true } => "stopped fetching unexpectedly",
        { FetchingFor: { } time } when time > StuckAfter => "has been waiting for a fetch for more than a minute",
        { IsPaused: true } => null, // it does not fetch, so an earlier failure says nothing about now
        { FailedFetches: > 0 } => "could not fetch jobs",
        _ => null,
    };
}

/// <summary>
/// Whether the client stores the outcomes of finished attempts (FR-OBS-05, NFR-REL-04). The database can answer reads
/// while it takes no outcomes: it is read-only after a failover, its disk is full, or the client may not write.
/// </summary>
internal sealed class KopiQueueCompleterHealthCheck(KopiClient client) : IHealthCheck
{
    /// <summary>
    /// An outcome that has waited for longer than this counts as stuck. A write takes milliseconds, and the drivers'
    /// commands time out after 30 s by default, so only writes that fail again and again keep one for this long.
    /// </summary>
    internal static readonly TimeSpan StuckAfter = TimeSpan.FromMinutes(1);

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(Check(client.GetHealth(), context.Registration.FailureStatus));

    internal static HealthCheckResult Check(ClientHealth health, HealthStatus failure)
    {
        if (health.Completer is not { } completer)
        {
            return HealthCheckResult.Healthy("The client is not working jobs, so it has no outcomes to store.");
        }

        var data = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            ["pending"] = completer.Pending,
            ["oldestPendingSeconds"] = completer.OldestPendingAge.TotalSeconds,
            ["failedWrites"] = completer.FailedWrites,
        };
        return completer.OldestPendingAge > StuckAfter
            ? new HealthCheckResult(
                failure,
                $"{completer.Pending} outcomes of finished attempts are not stored, the oldest for more than a minute. Their jobs stay running until they are.",
                completer.LastError,
                data)
            : HealthCheckResult.Healthy("Outcomes are stored as jobs finish.", data);
    }
}

/// <summary>
/// Whether the client gets notifications (FR-OBS-05, NFR-REL-04a). Without them it still polls, so its registration's
/// failure status is <see cref="HealthStatus.Degraded"/>.
/// </summary>
internal sealed class KopiQueueNotifierHealthCheck(KopiClient client) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(Check(client.GetHealth(), context.Registration.FailureStatus));

    internal static HealthCheckResult Check(ClientHealth health, HealthStatus failure)
    {
        if (health.State != ClientState.Working)
        {
            return HealthCheckResult.Healthy("The client is not working jobs, so it needs no notifications.");
        }

        if (health.Notifier is not { } notifier)
        {
            return HealthCheckResult.Healthy("The client only polls.");
        }

        var data = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            ["connected"] = notifier.IsConnected,
            ["reconnects"] = notifier.Reconnects,
        };
        if (notifier.LastReconnectAt is { } at)
        {
            data["lastReconnectAt"] = at;
        }

        return notifier switch
        {
            { IsDisabled: true } => new HealthCheckResult(
                failure,
                "Notifications are disabled by a configuration error, so the client only polls. Fix the error in the log, or use NotificationMode.PollOnly.",
                data: data),
            { IsConnected: false } => new HealthCheckResult(failure, "The notifier is not connected. The client polls until it is.", data: data),
            _ => HealthCheckResult.Healthy("The notifier is connected.", data),
        };
    }
}

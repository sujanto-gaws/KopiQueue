using KopiQueue;
using KopiQueue.Hosting;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Registers KopiQueue's health checks.</summary>
public static class KopiQueueHealthChecksBuilderExtensions
{
    /// <summary>
    /// Adds four health checks for the client that <c>AddKopiQueue</c> registers:
    /// <list type="bullet">
    /// <item><description><c>kopiqueue-database</c>: unhealthy when KopiQueue's tables cannot be read.</description></item>
    /// <item><description>
    /// <c>kopiqueue-producers</c>: unhealthy when a queue's jobs cannot be fetched, or when the client has queues and
    /// workers but has not started or has stopped; degraded while it stops. Paused queues and insert-only clients are healthy.
    /// </description></item>
    /// <item><description>
    /// <c>kopiqueue-completer</c>: unhealthy when the outcome of a finished attempt has not been stored for more than a
    /// minute, as when the database answers reads but takes no writes. Its data has <c>pending</c>,
    /// <c>oldestPendingSeconds</c> and <c>failedWrites</c>.
    /// </description></item>
    /// <item><description>
    /// <c>kopiqueue-notifier</c>: degraded while the notifier is not connected, since the client still polls. Its data
    /// has <c>connected</c>, <c>reconnects</c> and, after the first one, <c>lastReconnectAt</c>. Clients that only poll,
    /// such as every client on SQL Server, are healthy.
    /// </description></item>
    /// </list>
    /// </summary>
    /// <remarks>
    /// Only the database check uses the database. A result's exception can contain details such as the server's name, so
    /// do not write exceptions to a public endpoint; the default response does not. To report another status on failure,
    /// change the registration's <see cref="HealthCheckRegistration.FailureStatus"/> in <see cref="HealthCheckServiceOptions"/>.
    /// </remarks>
    /// <example>
    /// <code>
    /// builder.Services.AddHealthChecks().AddKopiQueue(tags: ["ready"], timeout: TimeSpan.FromSeconds(5));
    /// </code>
    /// </example>
    /// <param name="builder">The health checks builder.</param>
    /// <param name="tags">Tags for all four checks, to filter them by.</param>
    /// <param name="timeout">
    /// How long each check may take. <c>null</c> sets no limit, so when the server does not respond, the database check
    /// takes as long as the driver's own timeouts.
    /// </param>
    /// <returns>The builder.</returns>
    public static IHealthChecksBuilder AddKopiQueue(this IHealthChecksBuilder builder, IEnumerable<string>? tags = null, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        string[] all = [.. tags ?? []];
        return builder
            .Add(new HealthCheckRegistration(
                "kopiqueue-database", sp => new KopiQueueDatabaseHealthCheck(sp.GetRequiredService<KopiClient>()), HealthStatus.Unhealthy, all, timeout))
            .Add(new HealthCheckRegistration(
                "kopiqueue-producers", sp => new KopiQueueProducersHealthCheck(sp.GetRequiredService<KopiClient>()), HealthStatus.Unhealthy, all, timeout))
            .Add(new HealthCheckRegistration(
                "kopiqueue-completer", sp => new KopiQueueCompleterHealthCheck(sp.GetRequiredService<KopiClient>()), HealthStatus.Unhealthy, all, timeout))
            .Add(new HealthCheckRegistration(
                "kopiqueue-notifier", sp => new KopiQueueNotifierHealthCheck(sp.GetRequiredService<KopiClient>()), HealthStatus.Degraded, all, timeout));
    }
}

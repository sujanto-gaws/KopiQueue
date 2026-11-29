using System.Diagnostics;
using Xunit;

namespace KopiQueue.TestInfrastructure;

/// <summary>Waits for what clients are doing, so a test does not have to guess how long it takes.</summary>
public static class ClientWaits
{
    /// <summary>
    /// Waits until the queue of every client is paused there and none of them is fetching, so none can take a job inserted
    /// after this. Each client must work one queue.
    /// </summary>
    /// <remarks>
    /// A pause stops new fetches only. On SQL Server 2025, one sent before its client saw the pause took 0.9 s and took
    /// jobs inserted after it. <c>QueueMaintainerTests</c> checks the poll interval itself with a fake clock. The limit for
    /// the pause allows for slow reads, but is far below the one-minute refresh, which also reads the pause.
    /// </remarks>
    public static async Task UntilPausedAndNotFetchingAsync(CancellationToken cancellationToken, params KopiClient[] clients)
    {
        ArgumentNullException.ThrowIfNull(clients);
        await UntilAsync(clients, p => p.IsPaused, TimeSpan.FromSeconds(5), "had not seen the pause", cancellationToken);

        // A fetch loop that checked for a pause just before it arrived may be about to fetch: let that fetch start. Only then
        // look for fetches, as one reading of the health can be from before such a fetch and after the pause.
        await Task.Delay(200, cancellationToken);
        await UntilAsync(clients, p => p.FetchingFor is null, TimeSpan.FromSeconds(15), "was still fetching", cancellationToken);
    }

    private static async Task UntilAsync(
        KopiClient[] clients, Func<ProducerHealth, bool> condition, TimeSpan limit, string problem, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        foreach (var client in clients)
        {
            while (!condition(Assert.Single(client.GetHealth().Producers)))
            {
                Assert.True(Stopwatch.GetElapsedTime(started) < limit, $"Client {client.ClientId} {problem} after {limit.TotalSeconds} s.");
                await Task.Delay(20, cancellationToken);
            }
        }
    }
}

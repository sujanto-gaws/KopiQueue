namespace KopiQueue.TestInfrastructure;

/// <summary>Stops clients at the end of a test.</summary>
public static class ClientStops
{
    /// <summary>How long <see cref="StopWithinLimitAsync"/> waits for running jobs before it cancels them.</summary>
    public static readonly TimeSpan SoftStopLimit = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Stops the client, and cancels the jobs still running after <see cref="SoftStopLimit"/> (a hard stop). A test that
    /// failed early can leave a job that only ends when the test releases or cancels it. A soft stop without a limit then
    /// waits for it until the test run is cancelled, and the run hangs instead of reporting the failure (#195).
    /// </summary>
    public static async Task StopWithinLimitAsync(this KopiClient client, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(client);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(SoftStopLimit);
        await client.StopAsync(limit.Token);
    }
}

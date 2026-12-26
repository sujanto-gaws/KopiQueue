using System.Collections.Concurrent;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// Drops the test databases of a run after its last test, one after another, for the fixtures that ask for it. Register
/// it in a test project with <c>[assembly: AssemblyFixture(typeof(DeferredDatabaseDrops))]</c>.
/// </summary>
/// <remarks>
/// A fixture that drops its database when its class finishes does so while other classes still run. On PostgreSQL a
/// <c>DROP DATABASE</c> forces a checkpoint, and on a Windows server each took 3 to 7 seconds, during which statements
/// of the other tests stalled for seconds; tests that bound how long a notification or a cancel takes then failed at
/// random. Without the registration a fixture drops its database at once, as before.
/// </remarks>
public sealed class DeferredDatabaseDrops : IAsyncDisposable
{
    private static readonly ConcurrentQueue<Func<CancellationToken, Task>> Drops = new();
    private static int _registered;

    public DeferredDatabaseDrops() => Interlocked.Increment(ref _registered);

    /// <summary>Whether a test project registered this fixture, so that drops can wait for the end of the run.</summary>
    public static bool IsRegistered => Volatile.Read(ref _registered) > 0;

    /// <summary>Adds a drop to run after the last test.</summary>
    public static void Add(Func<CancellationToken, Task> drop)
    {
        ArgumentNullException.ThrowIfNull(drop);
        Drops.Enqueue(drop);
    }

    public async ValueTask DisposeAsync()
    {
        Interlocked.Decrement(ref _registered);
        while (Drops.TryDequeue(out var drop))
        {
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
                await drop(cts.Token);
            }
#pragma warning disable CA1031 // A database that can't be dropped must not fail the run or keep the others.
            catch (Exception)
#pragma warning restore CA1031
            {
            }
        }
    }
}

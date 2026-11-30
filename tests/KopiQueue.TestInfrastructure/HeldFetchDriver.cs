using System.Reflection;
using KopiQueue.Drivers;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// A real driver whose next fetch that takes jobs can be held after the database has marked them running and before the
/// client gets them, as a slow network or a busy process can do. Everything else goes straight to the driver.
/// </summary>
public sealed class HeldFetchDriver
{
    private readonly TaskCompletionSource<IReadOnlyList<JobRow>> _taken = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public HeldFetchDriver(IKopiDriver driver)
    {
        ArgumentNullException.ThrowIfNull(driver);
        Driver = DispatchProxy.Create<IKopiDriver, Forwarder>();
        ((Forwarder)(object)Driver).Set(driver, this);
    }

    /// <summary>The driver to give to the client.</summary>
    public IKopiDriver Driver { get; }

    /// <summary>The jobs that the held fetch took, once it has: they are running in the database, but not at the client.</summary>
    public Task<IReadOnlyList<JobRow>> Taken => _taken.Task;

    /// <summary>Lets the client have the jobs.</summary>
    public void Release() => _released.TrySetResult();

    private async Task<IReadOnlyList<JobRow>> HoldAsync(Task<IReadOnlyList<JobRow>> fetch)
    {
        var jobs = await fetch;
        if (jobs.Count > 0 && _taken.TrySetResult(jobs))
        {
            await _released.Task;
        }

        return jobs;
    }

#pragma warning disable CA1852 // DispatchProxy derives from it, so it cannot be sealed.
    private class Forwarder : DispatchProxy
#pragma warning restore CA1852
    {
        private object _target = null!;
        private HeldFetchDriver _owner = null!;

        public void Set(object target, HeldFetchDriver owner) => (_target, _owner) = (target, owner);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            var result = targetMethod!.Invoke(_target, BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
            switch (result)
            {
                case IKopiExecutor executor:
                    var proxy = Create<IKopiExecutor, Forwarder>();
                    ((Forwarder)(object)proxy).Set(executor, _owner);
                    return proxy;
                case Task<IReadOnlyList<JobRow>> fetch when targetMethod.Name == nameof(IKopiExecutor.JobGetAvailableAsync):
                    return _owner.HoldAsync(fetch);
                default:
                    return result;
            }
        }
    }
}

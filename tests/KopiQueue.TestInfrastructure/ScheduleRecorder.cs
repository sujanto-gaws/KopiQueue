using System.Collections.Concurrent;
using System.Reflection;
using KopiQueue.Drivers;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// A real driver that records the scheduler's passes and the leader elections it wins, with when each started and ended,
/// so a test can check the scheduler's timing apart from how long the database takes. Everything goes straight to the
/// driver.
/// </summary>
public sealed class ScheduleRecorder
{
    private readonly ConcurrentQueue<SchedulePass> _passes = new();
    private readonly ConcurrentQueue<DateTimeOffset> _elections = new();

    public ScheduleRecorder(IKopiDriver driver)
    {
        ArgumentNullException.ThrowIfNull(driver);
        Driver = DispatchProxy.Create<IKopiDriver, Forwarder>();
        ((Forwarder)(object)Driver).Set(driver, this);
    }

    /// <summary>The driver to give to the client.</summary>
    public IKopiDriver Driver { get; }

    /// <summary>The passes that have ended, in the order they started.</summary>
    public IReadOnlyList<SchedulePass> Passes => [.. _passes.OrderBy(p => p.Started)];

    /// <summary>When each election that the client won ended, in order: a new term's maintenance starts after it.</summary>
    public IReadOnlyList<DateTimeOffset> Elections => [.. _elections.Order()];

    private async Task<IReadOnlyList<JobScheduleResult>> RecordPassAsync(Task<IReadOnlyList<JobScheduleResult>> pass, DateTimeOffset started)
    {
        try
        {
            var changed = await pass;
            _passes.Enqueue(new SchedulePass(started, DateTimeOffset.UtcNow, [.. changed.Select(c => c.Id)]));
            return changed;
        }
        catch
        {
            _passes.Enqueue(new SchedulePass(started, DateTimeOffset.UtcNow, Changed: null));
            throw;
        }
    }

    private async Task<bool> RecordElectionAsync(Task<bool> election)
    {
        var won = await election;
        if (won)
        {
            _elections.Enqueue(DateTimeOffset.UtcNow);
        }

        return won;
    }

#pragma warning disable CA1852 // DispatchProxy derives from it, so it cannot be sealed.
    private class Forwarder : DispatchProxy
#pragma warning restore CA1852
    {
        private object _target = null!;
        private ScheduleRecorder _owner = null!;

        public void Set(object target, ScheduleRecorder owner) => (_target, _owner) = (target, owner);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            var started = DateTimeOffset.UtcNow;
            var result = targetMethod!.Invoke(_target, BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
            switch (result)
            {
                case IKopiExecutor executor:
                    var proxy = Create<IKopiExecutor, Forwarder>();
                    ((Forwarder)(object)proxy).Set(executor, _owner);
                    return proxy;
                case Task<IReadOnlyList<JobScheduleResult>> pass when targetMethod.Name == nameof(IKopiExecutor.JobScheduleAsync):
                    return _owner.RecordPassAsync(pass, started);
                case Task<bool> election when targetMethod.Name == nameof(IKopiExecutor.LeaderAttemptElectAsync):
                    return _owner.RecordElectionAsync(election);
                default:
                    return result;
            }
        }
    }
}

/// <summary>One scheduler pass: when it started and ended, and the jobs it changed, or <c>null</c> if it failed.</summary>
public sealed record SchedulePass(DateTimeOffset Started, DateTimeOffset Ended, IReadOnlyList<long>? Changed);

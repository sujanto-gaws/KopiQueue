using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>
/// A fake clock whose time of day can move without its timers, as when a computer's clock is corrected. Its timers have
/// the same limit as real ones, which <see cref="FakeTimeProvider"/>'s don't, and can be made to fail (#202).
/// </summary>
internal sealed class MovableClock : FakeTimeProvider
{
    private long _back;
    private int _timers;

    /// <summary>How far the time of day has moved back. Negative: forward. Timers and timestamps aren't affected.</summary>
    public TimeSpan Back
    {
        get => new(Interlocked.Read(ref _back));
        set => Interlocked.Exchange(ref _back, value.Ticks);
    }

    /// <summary>Which timers can't be started, counted from 1 in the order they're asked for. Set before the clock is used.</summary>
    public IReadOnlyCollection<int> FailingTimers { get; init; } = [];

    /// <summary>How many timers were asked for, including those that failed.</summary>
    public int Timers => Volatile.Read(ref _timers);

    public override DateTimeOffset GetUtcNow() => base.GetUtcNow() - Back;

    /// <summary>Not the base's, which reads <see cref="GetUtcNow"/> and so would move back too.</summary>
    public override long GetTimestamp() => base.GetUtcNow().Ticks;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(dueTime.TotalMilliseconds, uint.MaxValue - 1d, nameof(dueTime));
        var number = Volatile.Read(ref _timers) + 1;
        var timer = FailingTimers.Contains(number) ? null : base.CreateTimer(callback, state, dueTime, period);
        Interlocked.Increment(ref _timers); // last: once it's counted, advancing the clock fires it
        return timer ?? throw new InvalidOperationException("The timer could not be started.");
    }
}

/// <summary>The tests about clock changes only show something if their clock behaves like a real one.</summary>
public sealed class MovableClockTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(-1)]
    [InlineData(60 * 24)]
    public void Moving_the_time_of_day_moves_neither_timestamps_nor_timers(int hoursBack)
    {
        var clock = new MovableClock();
        var (time, timestamp, fired) = (clock.GetUtcNow(), clock.GetTimestamp(), new List<string>());
        using var before = clock.CreateTimer(_ => fired.Add("before"), null, TimeSpan.FromSeconds(2), Timeout.InfiniteTimeSpan);

        clock.Back = TimeSpan.FromHours(hoursBack);
        using var after = clock.CreateTimer(_ => fired.Add("after"), null, TimeSpan.FromSeconds(3), Timeout.InfiniteTimeSpan);
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Empty(fired);
        Assert.Equal(TimeSpan.FromSeconds(1), clock.GetElapsedTime(timestamp));
        Assert.Equal(TimeSpan.FromSeconds(1) - TimeSpan.FromHours(hoursBack), clock.GetUtcNow() - time);

        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(["before"], fired);
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(["before", "after"], fired);
    }
}

/// <summary>The real clock, until it's told to fail.</summary>
internal sealed class FailingClock : TimeProvider
{
    /// <summary>Whether no timer can be started.</summary>
    public volatile bool TimersFail;

    /// <summary>Whether the time can't be read.</summary>
    public volatile bool ReadsFail;

    public override DateTimeOffset GetUtcNow() => ReadsFail ? throw new InvalidOperationException("The time could not be read.") : base.GetUtcNow();

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
        TimersFail ? throw new InvalidOperationException("The timer could not be started.") : base.CreateTimer(callback, state, dueTime, period);
}

/// <summary>Records what is logged, and throws for the events in <see cref="FailsOn"/> after recording them.</summary>
internal sealed class TestLog : ILoggerFactory, ILogger
{
    /// <summary>The IDs of the events whose logging fails.</summary>
    public IReadOnlyCollection<int> FailsOn { get; init; } = [];

    /// <summary>The events in order. <c>At</c> is a <see cref="TimeProvider.System"/> timestamp.</summary>
    public ConcurrentQueue<(int Id, LogLevel Level, string Message, Exception? Error, long At)> Events { get; } = new();

    public int Count(int id) => Events.Count(e => e.Id == id);

    /// <summary>The real time between each event <paramref name="id"/> and the next.</summary>
    public TimeSpan[] Gaps(int id)
    {
        long[] at = [.. Events.Where(e => e.Id == id).Select(e => e.At)];
        return [.. at.Zip(at.Skip(1), (a, b) => TimeProvider.System.GetElapsedTime(a, b))];
    }

    public ILogger<T> For<T>() => new Logger<T>(this);

    public ILogger CreateLogger(string categoryName) => this;

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public void Dispose()
    {
    }

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    /// <summary>Whether asking if a level is enabled fails.</summary>
    public volatile bool IsEnabledFails;

    public bool IsEnabled(LogLevel logLevel) => IsEnabledFails ? throw new InvalidOperationException("The log is closed.") : true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (Events.Count < 10_000) // a loop that never waits would fill the memory, and its test would hang instead of failing
        {
            Events.Enqueue((eventId.Id, logLevel, formatter(state, exception), exception, TimeProvider.System.GetTimestamp()));
        }

        if (FailsOn.Contains(eventId.Id))
        {
            throw new InvalidOperationException("The log is full.");
        }
    }
}

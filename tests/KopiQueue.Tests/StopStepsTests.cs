using KopiQueue.Execution;
using Microsoft.Extensions.Time.Testing;

namespace KopiQueue.Tests;

/// <summary>The steps of a stop: a failed step does not keep the later ones from running (#202).</summary>
public sealed class StopStepsTests
{
    private static readonly InvalidOperationException First = new("first");
    private static readonly InvalidOperationException Second = new("second");

    [Fact]
    public async Task Steps_that_succeed_throw_nothing()
    {
        var steps = new StopSteps();

        Assert.True(steps.Try(() => { }));
        Assert.True(await steps.TryAsync(() => Task.CompletedTask));

        steps.ThrowIfFailed();
    }

    [Fact]
    public async Task One_failed_step_throws_its_own_error()
    {
        var (steps, failed) = Steps();

        Assert.False(await steps.TryAsync(() => Task.FromException(First), "one"));
        Assert.True(steps.Try(() => { }, "two"));

        Assert.Same(First, Assert.Throws<InvalidOperationException>(steps.ThrowIfFailed));
        Assert.Equal(["one: first"], failed);
    }

    [Fact]
    public async Task Several_failed_steps_throw_all_their_errors()
    {
        var (steps, failed) = Steps();

        steps.Try(() => throw First, "one");
        await steps.TryAsync(() => throw Second, "two");

        Assert.Equal([First, Second], Assert.Throws<AggregateException>(steps.ThrowIfFailed).InnerExceptions);
        Assert.Equal(["one: first", "two: second"], failed);
    }

    [Fact]
    public void An_error_that_is_reported_again_counts_once()
    {
        var (steps, failed) = Steps();
        var several = new AggregateException(First, Second);

        steps.Try(() => throw several, "stop");
        steps.Try(() => throw several, "stop again");
        steps.Try(() => throw Second, "close");

        Assert.Same(several, Assert.Throws<AggregateException>(steps.ThrowIfFailed));
        Assert.Single(failed);
    }

    [Fact]
    public async Task Reaching_its_limit_ends_a_step_and_is_not_an_error_but_another_cancellation_is()
    {
        var (steps, _) = Steps();
        using var other = new CancellationTokenSource();

        Assert.False(await steps.TryWithinAsync(() => throw new OperationCanceledException(), new CancellationToken(canceled: true)));
        steps.ThrowIfFailed();

        Assert.False(await steps.TryWithinAsync(() => throw new OperationCanceledException(), other.Token));
        Assert.Throws<OperationCanceledException>(steps.ThrowIfFailed);
    }

    [Fact]
    public void Failing_to_report_a_failed_step_does_not_stop_the_others()
    {
        var steps = new StopSteps((_, _) => throw Second);

        Assert.False(steps.Try(() => throw First));
        Assert.True(steps.Try(() => { }));

        Assert.Same(First, Assert.Throws<InvalidOperationException>(steps.ThrowIfFailed));
    }

    [Fact]
    public void A_limit_runs_on_the_given_clock()
    {
        var (steps, time) = (new StopSteps(), new FakeTimeProvider());

        using var limit = steps.StartLimit(TimeSpan.FromSeconds(5), time);
        time.Advance(TimeSpan.FromSeconds(4));
        var early = limit.IsCancellationRequested;
        time.Advance(TimeSpan.FromSeconds(1));

        Assert.False(early);
        Assert.True(limit.IsCancellationRequested);
        steps.ThrowIfFailed();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(60)]
    public async Task A_limit_that_cannot_start_is_reported_and_runs_on_the_systems_timers(int days)
    {
        var (steps, failed) = Steps();

        using var limit = steps.StartLimit(TimeSpan.FromDays(days) + TimeSpan.FromMilliseconds(100), new FailingClock { TimersFail = true }, "limit");
        if (days == 0)
        {
            var fired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = limit.Token.Register(() => fired.TrySetResult());
            await fired.Task.WaitAsync(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);
        }
        else
        {
            await Task.Delay(200, TestContext.Current.CancellationToken);
            Assert.False(limit.IsCancellationRequested); // 60 days are too long for the system's timers too, so it is 49
        }

        Assert.Single(failed);
        Assert.ThrowsAny<Exception>(steps.ThrowIfFailed);
    }

    private static (StopSteps Steps, List<string> Failed) Steps()
    {
        var failed = new List<string>();
        return (new StopSteps((e, step) => failed.Add($"{step}: {e.Message}")), failed);
    }
}

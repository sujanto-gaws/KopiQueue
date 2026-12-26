using KopiQueue.Execution;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace KopiQueue.Tests;

/// <summary>
/// A worker or a scoped service that throws when it is disposed (FR-EXE-08): the attempt has ended by then, so its outcome
/// is stored all the same. Before, the error escaped the executor, no outcome was stored, and the job stayed running
/// until the rescuer took it for stuck and ran it again.
/// </summary>
public sealed partial class JobExecutorTests
{
    [Fact]
    public async Task A_worker_that_throws_when_disposed_still_completes_its_job_and_the_error_is_logged()
    {
        var (completer, log) = (new RecordingCompleter(), new TestLog());
        var executor = new JobExecutor(
            new WorkerRegistry().Add<PingArgs, ThrowsOnDisposeWorker>(), Serializer, completer, logger: log.For<JobExecutor>());

        await executor.ExecuteAsync(Row("ping"), Ct);

        Assert.Equal(JobState.Completed, Assert.Single(completer.Completions).State);
        var logged = Assert.Single(log.Events, e => e.Id == 2114);
        Assert.Equal((LogLevel.Error, "The worker's disposal failed."), (logged.Level, logged.Error!.Message));
        Assert.Contains("worker", logged.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_worker_that_throws_asynchronously_when_disposed_still_completes_its_job()
    {
        var (completer, log) = (new RecordingCompleter(), new TestLog());
        var executor = new JobExecutor(
            new WorkerRegistry().Add<PingArgs, ThrowsOnDisposeAsyncWorker>(), Serializer, completer, logger: log.For<JobExecutor>());

        await executor.ExecuteAsync(Row("ping"), Ct);

        Assert.Equal(JobState.Completed, Assert.Single(completer.Completions).State);
        Assert.Equal(1, log.Count(2114));
    }

    [Fact]
    public async Task A_scope_that_throws_when_disposed_still_completes_its_job_and_the_error_is_logged()
    {
        var (completer, log) = (new RecordingCompleter(), new TestLog());
        var services = new ServiceCollection().AddScoped<ThrowsOnDisposeThing>().BuildServiceProvider();
        var executor = new JobExecutor(
            new WorkerRegistry().Add<PingArgs, ThrowingScopeWorker>(), Serializer, completer, services, logger: log.For<JobExecutor>());

        await executor.ExecuteAsync(Row("ping"), Ct);

        Assert.Equal(JobState.Completed, Assert.Single(completer.Completions).State);
        var logged = Assert.Single(log.Events, e => e.Id == 2114);
        Assert.Equal("The scope's disposal failed.", logged.Error!.Message);
        Assert.Contains("scope", logged.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_failed_attempt_keeps_its_own_error_when_the_worker_also_throws_when_disposed()
    {
        var (completer, log) = (new RecordingCompleter(), new TestLog());
        ThrowsOnDisposeWorker.Fail = true;
        try
        {
            var executor = new JobExecutor(
                new WorkerRegistry().Add<PingArgs, ThrowsOnDisposeWorker>(), Serializer, completer, logger: log.For<JobExecutor>());

            await executor.ExecuteAsync(Row("ping"), Ct);
        }
        finally
        {
            ThrowsOnDisposeWorker.Fail = false;
        }

        var completion = Assert.Single(completer.Completions);
        Assert.Equal("The work failed.", completion.Error!.Error);
        Assert.NotEqual(JobState.Completed, completion.State);
        Assert.Equal(1, log.Count(2114));
    }

    public sealed class ThrowsOnDisposeWorker : Worker<PingArgs>, IDisposable
    {
        /// <summary>Whether the work fails too.</summary>
        public static bool Fail { get; set; }

        public override Task WorkAsync(Job<PingArgs> job, CancellationToken cancellationToken) =>
            Fail ? throw new InvalidOperationException("The work failed.") : Task.CompletedTask;

        public void Dispose() => throw new InvalidOperationException("The worker's disposal failed.");
    }

    public sealed class ThrowsOnDisposeAsyncWorker : Worker<PingArgs>, IAsyncDisposable
    {
        public override Task WorkAsync(Job<PingArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;

        public async ValueTask DisposeAsync()
        {
            await Task.Yield();
            throw new InvalidOperationException("The worker's disposal failed.");
        }
    }

    public sealed class ThrowsOnDisposeThing : IDisposable
    {
        public void Dispose() => throw new InvalidOperationException("The scope's disposal failed.");
    }

    public sealed class ThrowingScopeWorker(ThrowsOnDisposeThing thing) : Worker<PingArgs>
    {
        public override Task WorkAsync(Job<PingArgs> job, CancellationToken cancellationToken) =>
            thing is null ? throw new InvalidOperationException() : Task.CompletedTask;
    }
}

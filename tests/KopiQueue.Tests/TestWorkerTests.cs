using System.Diagnostics;
using System.Text.Json.Nodes;
using KopiQueue.Serialization;
using KopiQueue.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using static KopiQueue.Tests.KopiClientTests;

namespace KopiQueue.Tests;

/// <summary>The worker test harness without a database (plan task 6.6: FR-TST-02). The shared integration suite runs it on both databases.</summary>
public sealed class TestWorkerTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 29, 8, 0, 0, TimeSpan.Zero);

    private readonly FakeTimeProvider _time = new(Now);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_job_runs_with_its_options_and_args_read_back_from_json()
    {
        Job<RebuildIndexArgs>? seen = null;
        var args = new RebuildIndexArgs("orders");
        var worker = TestWorker.Create(new DelegateWorker((job, _) => Task.FromResult(seen = job)), Options());

        var result = await worker.WorkAsync(
            args, new InsertOptions { Queue = "reports", Priority = 3, Tags = ["vip"], MaxAttempts = 4, ScheduledAt = Now.AddHours(1), Metadata = new JsonObject { ["tenant"] = 7 } }, Ct);

        Assert.Equal(TestWorkOutcome.Completed, result.Outcome);
        Assert.Null(result.Exception);
        Assert.NotNull(seen);
        Assert.Equal(args, seen.Args);
        Assert.NotSame(args, seen.Args);
        Assert.Equal((JobState.Running, 1, "reports", 3, 4), (seen.Row.State, seen.Attempt, seen.Queue, seen.Priority, seen.MaxAttempts));
        Assert.Equal((Now, Now.AddHours(1), Now), (seen.CreatedAt, seen.ScheduledAt, seen.AttemptedAt));
        Assert.Equal(["vip"], seen.Tags);
        Assert.Equal(7, seen.Metadata["tenant"]!.GetValue<int>());
        Assert.Equal((seen.Id, JobState.Completed, 1, Now), (result.Job.Id, result.Job.State, result.Job.Attempt, result.Job.FinalizedAt));
        Assert.Equal(["test-worker"], result.Job.AttemptedBy);
        Assert.Empty(result.Job.Errors);
    }

    [Fact]
    public async Task A_failure_is_a_result_and_the_next_attempt_runs_from_it_until_none_are_left()
    {
        var boom = new InvalidOperationException("boom");
        var worker = TestWorker.Create(
            new DelegateWorker((_, _) => throw boom, nextRetry: job => TimeSpan.FromMinutes(job.Attempt)), Options());

        var first = await worker.WorkAsync(new RebuildIndexArgs("a"), new InsertOptions { MaxAttempts = 2 }, Ct);
        _time.Advance(TimeSpan.FromSeconds(1));
        var second = await worker.WorkJobAsync(first.Job, Ct);
        var third = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkJobAsync(second.Job, Ct));

        Assert.Equal((TestWorkOutcome.Failed, JobState.Retryable, 1), (first.Outcome, first.Job.State, first.Job.Attempt));
        Assert.Same(boom, first.Exception);
        Assert.Equal((Now.AddMinutes(1), (DateTimeOffset?)null), (first.Job.ScheduledAt, first.Job.FinalizedAt));
        Assert.Equal(("boom", 1, Now), (first.Job.Errors[0].Error, first.Job.Errors[0].Attempt, first.Job.Errors[0].At));
        Assert.Equal((TestWorkOutcome.Failed, JobState.Discarded, 2), (second.Outcome, second.Job.State, second.Job.Attempt));
        Assert.Equal((first.Job.Id, Now.AddSeconds(1)), (second.Job.Id, second.Job.FinalizedAt));
        Assert.Equal([1, 2], second.Job.Errors.Select(e => e.Attempt));
        Assert.Single(first.Job.Errors); // the earlier result did not change
        Assert.Equal($"Job {first.Job.Id} is Discarded. Only an available, scheduled or retryable job can run.", third.Message);
    }

    [Fact]
    public async Task A_snooze_uses_no_attempt_and_is_counted()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => throw JobControl.Snooze(TimeSpan.FromHours(1))), Options());

        var first = await worker.WorkAsync(new RebuildIndexArgs("a"), new InsertOptions { Metadata = new JsonObject { ["tenant"] = 7 } }, Ct);
        var second = await worker.WorkJobAsync(first.Job, Ct);

        Assert.Equal((TestWorkOutcome.Snoozed, JobState.Scheduled, 0, Now.AddHours(1)), (first.Outcome, first.Job.State, first.Job.Attempt, first.Job.ScheduledAt));
        Assert.Null(first.Exception);
        Assert.Equal((TestWorkOutcome.Snoozed, 0), (second.Outcome, second.Job.Attempt));
        var metadata = JsonNode.Parse(second.Job.MetadataJson)!;
        Assert.Equal((2, 7), (metadata["snoozes"]!.GetValue<int>(), metadata["tenant"]!.GetValue<int>()));
    }

    [Fact]
    public async Task A_worker_can_cancel_its_job()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => throw JobControl.Cancel("no such index")), Options());

        var result = await worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Equal((TestWorkOutcome.Cancelled, JobState.Cancelled, Now), (result.Outcome, result.Job.State, result.Job.FinalizedAt));
        Assert.Null(result.Exception);
        Assert.Equal("no such index", Assert.Single(result.Job.Errors).Error);
    }

    [Fact]
    public async Task A_job_asked_to_cancel_is_cancelled_instead_of_retried()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => throw new InvalidOperationException("boom")), Options());
        var metadata = new JsonObject { ["cancel_attempted_at"] = "2026-11-29T08:00:00Z" };

        var result = await worker.WorkAsync(new RebuildIndexArgs("a"), new InsertOptions { Metadata = metadata }, Ct);

        Assert.Equal((TestWorkOutcome.Cancelled, JobState.Cancelled, 1, Now), (result.Outcome, result.Job.State, result.Job.Attempt, result.Job.FinalizedAt));
        Assert.Equal((Now, "boom"), (result.Job.ScheduledAt, Assert.Single(result.Job.Errors).Error));
    }

    [Fact]
    public async Task Insert_middleware_worker_middleware_and_services_are_those_of_the_settings()
    {
        var log = new List<string>();
        await using var services = new ServiceCollection().AddSingleton(log).AddScoped<Scoped>().BuildServiceProvider();
        var worker = TestWorker.Create<RebuildIndexArgs, InjectedWorker>(Options(o => new KopiClientOptions
        {
            ArgsSerializer = o.ArgsSerializer,
            TimeProvider = o.TimeProvider,
            Services = services,
            InsertMiddleware = [new TenantInsertMiddleware()],
            WorkerMiddleware = [new LoggingMiddleware("outer", log), new LoggingMiddleware("inner", log)],
        }));

        var result = await worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Equal(TestWorkOutcome.Completed, result.Outcome);
        Assert.Equal(["outer tenant-1", "inner tenant-1", "worker a", "inner done", "outer done", "scope disposed"], log);
    }

    [Theory]
    [InlineData(false, TestWorkOutcome.Failed, JobState.Retryable)]
    [InlineData(true, TestWorkOutcome.Cancelled, JobState.Cancelled)]
    public async Task The_error_handler_runs_and_the_exception_is_kept_either_way(bool cancel, TestWorkOutcome outcome, JobState state)
    {
        var handler = new RecordingErrorHandler(cancel);
        var boom = new InvalidOperationException("boom");
        var worker = TestWorker.Create(
            new DelegateWorker((_, _) => throw boom),
            Options(o => new KopiClientOptions { ArgsSerializer = o.ArgsSerializer, TimeProvider = o.TimeProvider, ErrorHandler = handler, RetryPolicy = new HourlyRetryPolicy() }));

        var result = await worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Equal((outcome, state), (result.Outcome, result.Job.State));
        Assert.Same(boom, result.Exception);
        Assert.Same(boom, Assert.Single(handler.Exceptions));
        Assert.Equal(cancel ? Now : Now.AddHours(1), result.Job.ScheduledAt);
    }

    [Fact]
    public async Task A_timeout_fails_the_attempt()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = TestWorker.Create(
            new DelegateWorker(async (_, ct) =>
            {
                started.SetResult();
                await Task.Delay(Timeout.Infinite, ct);
            }),
            Options());

        var working = worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);
        await started.Task.WaitAsync(Ct);
        _time.Advance(TimeSpan.FromMinutes(1));
        var result = await working;

        Assert.Equal(TestWorkOutcome.Failed, result.Outcome);
        Assert.IsType<TimeoutException>(result.Exception);
    }

    [Fact]
    public async Task Cancelling_the_call_interrupts_a_running_worker_but_ends_the_call_before_that()
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var runs = 0;
        var worker = TestWorker.Create(
            new DelegateWorker(async (_, ct) =>
            {
                runs++;
                await stop.CancelAsync();
                await Task.Delay(Timeout.Infinite, ct);
            }),
            Options());

        var result = await worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: stop.Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: stop.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WorkJobAsync(result.Job, stop.Token));

        Assert.Equal((TestWorkOutcome.Interrupted, JobState.Available, 0), (result.Outcome, result.Job.State, result.Job.Attempt));
        Assert.Null(result.Exception);
        Assert.Equal(1, runs);
    }

    [Fact]
    public async Task A_worker_that_cannot_be_created_fails_the_attempt()
    {
        var result = await TestWorker.Create<RebuildIndexArgs, InjectedWorker>(Options()).WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Equal(TestWorkOutcome.Failed, result.Outcome);
        Assert.IsType<InvalidOperationException>(result.Exception);
        Assert.Contains("Scoped", result.Exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Args_that_cannot_be_read_fail_the_attempt()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => Task.CompletedTask), Options());
        var job = (await worker.WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct)).Job;

        var result = await worker.WorkJobAsync(Row(job.Id, "rebuild_index", """{"index":5}"""), Ct);

        Assert.Equal(TestWorkOutcome.Failed, result.Outcome);
        Assert.IsType<System.Text.Json.JsonException>(result.Exception, exactMatch: false);
    }

    [Fact]
    public async Task Invalid_options_are_thrown()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => Task.CompletedTask), Options());

        await Assert.ThrowsAnyAsync<ArgumentException>(() => worker.WorkAsync(new RebuildIndexArgs("a"), new InsertOptions { Priority = 9 }, Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => worker.WorkAsync(null!, cancellationToken: Ct));
        await Assert.ThrowsAsync<ArgumentNullException>(() => worker.WorkJobAsync(null!, Ct));
        var kind = await Assert.ThrowsAsync<ArgumentException>(() => worker.WorkJobAsync(Row(1, "resize_image", "{}"), Ct));
        Assert.Contains("Job 1 has kind 'resize_image'", kind.Message, StringComparison.Ordinal);
        Assert.Throws<ArgumentNullException>(() => TestWorker.Create<RebuildIndexArgs, InjectedWorker>((IKopiClient)null!));
    }

    [Fact]
    public async Task A_transaction_needs_a_harness_created_with_a_client()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => Task.CompletedTask), Options());
        using var transaction = new FakeTransaction();

        var insert = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkAsync(new RebuildIndexArgs("a"), transaction, cancellationToken: Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => worker.WorkJobAsync(Row(1, "rebuild_index", "{}"), transaction, Ct));

        Assert.Equal("This harness has no database. Create it with a client to use a transaction.", insert.Message);
    }

    [Fact]
    public async Task Without_a_transaction_a_clients_database_is_not_used_but_its_settings_are()
    {
        var driver = new RecordingDriver();
        var client = new KopiClient(driver, new KopiClientOptions { ArgsSerializer = Options().ArgsSerializer, TimeProvider = _time, ClientId = "web-1" });

        var result = await TestWorker.Create(new DelegateWorker((_, _) => Task.CompletedTask), client).WorkAsync(new RebuildIndexArgs("a"), cancellationToken: Ct);

        Assert.Equal((TestWorkOutcome.Completed, Now), (result.Outcome, result.Job.FinalizedAt));
        Assert.Equal(["web-1"], result.Job.AttemptedBy);
        Assert.Equal(0, driver.Calls);
    }

    [Fact]
    public async Task Unique_options_never_find_a_duplicate_and_jobs_have_different_ids()
    {
        var worker = TestWorker.Create(new DelegateWorker((_, _) => Task.CompletedTask), Options());
        var unique = new InsertOptions { Unique = new UniqueOptions { ByArgs = true } };

        var first = await worker.WorkAsync(new RebuildIndexArgs("a"), unique, Ct);
        var second = await worker.WorkAsync(new RebuildIndexArgs("a"), unique, Ct);

        Assert.Equal((TestWorkOutcome.Completed, TestWorkOutcome.Completed), (first.Outcome, second.Outcome));
        Assert.NotEqual(first.Job.Id, second.Job.Id);
    }

    private KopiClientOptions Options(Func<KopiClientOptions, KopiClientOptions>? change = null)
    {
        var options = new KopiClientOptions { ArgsSerializer = new SystemTextJsonArgsSerializer(WebJsonContext.Default), TimeProvider = _time };
        return change is null ? options : change(options);
    }

    private static JobRow Row(long id, string kind, string args) => new()
    {
        Id = id, Kind = kind, Queue = "default", State = JobState.Available, Priority = 1, ArgsJson = args, MetadataJson = "{}", Tags = [],
        Attempt = 0, MaxAttempts = 25, CreatedAt = Now, ScheduledAt = Now,
    };

    private sealed class DelegateWorker(Func<Job<RebuildIndexArgs>, CancellationToken, Task> work, Func<Job<RebuildIndexArgs>, TimeSpan?>? nextRetry = null)
        : Worker<RebuildIndexArgs>
    {
        public override Task WorkAsync(Job<RebuildIndexArgs> job, CancellationToken cancellationToken) => work(job, cancellationToken);

        public override TimeSpan? NextRetry(Job<RebuildIndexArgs> job) => nextRetry?.Invoke(job);
    }

    public sealed class Scoped(List<string> log) : IDisposable
    {
        public List<string> Log => log;

        public void Dispose() => log.Add("scope disposed");
    }

    public sealed class InjectedWorker(Scoped scoped) : Worker<RebuildIndexArgs>
    {
        public override Task WorkAsync(Job<RebuildIndexArgs> job, CancellationToken cancellationToken)
        {
            scoped.Log.Add("worker " + job.Args.Index);
            return Task.CompletedTask;
        }
    }

    private sealed class TenantInsertMiddleware : IJobInsertMiddleware
    {
        public Task InvokeAsync(InsertContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            context.Jobs[0].Metadata["tenant"] = "tenant-1";
            return next(cancellationToken);
        }
    }

    private sealed class LoggingMiddleware(string name, List<string> log) : IWorkerMiddleware
    {
        public async Task InvokeAsync(JobContext context, Func<CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            log.Add($"{name} {JsonNode.Parse(context.Job.MetadataJson)!["tenant"]}");
            await next(cancellationToken);
            log.Add(name + " done");
        }
    }

    private sealed class RecordingErrorHandler(bool cancel) : IJobErrorHandler
    {
        public List<Exception> Exceptions { get; } = [];

        public ValueTask<JobErrorResult?> HandleErrorAsync(JobErrorContext context, CancellationToken cancellationToken)
        {
            Exceptions.Add(context.Exception);
            return ValueTask.FromResult(cancel ? new JobErrorResult { Cancel = true } : null);
        }
    }

    private sealed class HourlyRetryPolicy : IRetryPolicy
    {
        public DateTimeOffset NextRetry(JobRow job, DateTimeOffset now) => now.AddHours(1);
    }
}

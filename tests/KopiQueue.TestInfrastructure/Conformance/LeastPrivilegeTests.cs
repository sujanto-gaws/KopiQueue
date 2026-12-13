using KopiQueue.Drivers;
using Xunit;

namespace KopiQueue.TestInfrastructure.Conformance;

/// <summary>
/// A conformance fixture whose database users have only the permissions the user guide lists (NFR-SEC-04, plan task
/// 7.6): a migration user creates and migrates each schema, and an app user with only DML on KopiQueue's tables runs
/// every case that needs a migrated schema.
/// </summary>
/// <remarks>
/// <see cref="DriverConformanceFixture.CreateSchemaAsync"/> returns a schema for the migration user, so the migration
/// cases run as it. <see cref="DriverConformanceFixture.AfterMigrationAsync"/> grants the app user its permissions and
/// returns a schema for it.
/// </remarks>
public abstract class LeastPrivilegeConformanceFixture : DriverConformanceFixture
{
    /// <summary>Creates a table in <paramref name="schema"/>'s database schema, as the user that works in it.</summary>
    public abstract Task CreateTableAsync(ConformanceSchema schema, CancellationToken cancellationToken);

    /// <summary>Whether <paramref name="exception"/> is the database refusing a statement for lack of permission.</summary>
    public abstract bool IsPermissionDenied(Exception exception);
}

/// <summary>
/// The driver conformance suite as a least-privileged app user (NFR-SEC-04, plan task 7.6), and what such a user must
/// and must not be able to do beyond it.
/// </summary>
/// <typeparam name="TFixture">The driver's least-privilege fixture.</typeparam>
public abstract class LeastPrivilegeTests<TFixture>(TFixture fixture) : DriverConformanceTests<TFixture>(fixture)
    where TFixture : LeastPrivilegeConformanceFixture
{
    [Fact]
    public async Task The_app_user_cannot_change_the_schema()
    {
        var schema = await MigratedAsync();

        var refused = await Record.ExceptionAsync(() => Fixture.CreateTableAsync(schema, Ct));

        Assert.NotNull(refused);
        Assert.True(Fixture.IsPermissionDenied(refused), $"Expected a permission error, got: {refused}");
    }

    /// <summary>
    /// A working client as the app user: it listens for notifications where the driver has them, wins the leadership,
    /// runs the scheduler, fetches, works and completes jobs, and resigns when it stops.
    /// </summary>
    [Fact]
    public async Task A_client_leads_and_works_jobs_as_the_app_user()
    {
        Fixture.SkipIfUnavailable();
        var schema = await Fixture.CreateMigratedSchemaAsync(Ct); // a schema of its own: the leader's maintenance touches every job
        var executor = schema.Driver.GetExecutor();
        const string Queue = "least_privilege";

        // Due but retryable: only the leader's scheduler makes it available.
        var due = await executor.JobInsertManyAsync(
            [
                new JobInsertParams
                {
                    Kind = LeastPrivilegeArgs.Kind,
                    ArgsJson = "{}",
                    Queue = Queue,
                    State = JobState.Retryable,
                    Priority = 1,
                    MaxAttempts = 25,
                    ScheduledAt = DateTimeOffset.UtcNow.AddMinutes(-1),
                    MetadataJson = "{}",
                },
            ],
            Ct);
        var worker = new CountingWorker(expected: 2);
        var client = new KopiClient(schema.Driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { [Queue] = new() { MaxWorkers = 2 } },
            Workers = new WorkerRegistry().Add(worker),
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            ElectInterval = TimeSpan.FromMilliseconds(100),
            LeaderTtl = TimeSpan.FromSeconds(1),
            SchedulerInterval = TimeSpan.FromMilliseconds(100),
        });

        long inserted;
        await client.StartAsync(Ct);
        try
        {
            inserted = (await client.InsertAsync(new LeastPrivilegeArgs(), new InsertOptions { Queue = Queue }, Ct)).Job.Id;
            await worker.AllWorked.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        }
        finally
        {
            await client.StopWithinLimitAsync(Ct);
        }

        foreach (var id in new[] { due[0].Job.Id, inserted })
        {
            var job = await executor.JobGetByIdAsync(id, Ct);
            Assert.Equal(JobState.Completed, job?.State);
        }
    }

    [JobKind(Kind)]
    public sealed record LeastPrivilegeArgs : IJobArgs
    {
        public const string Kind = "least_privilege";
    }

    private sealed class CountingWorker(int expected) : Worker<LeastPrivilegeArgs>
    {
        private readonly TaskCompletionSource _all = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _worked;

        public Task AllWorked => _all.Task;

        public override Task WorkAsync(Job<LeastPrivilegeArgs> job, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _worked) == expected)
            {
                _all.TrySetResult();
            }

            return Task.CompletedTask;
        }
    }
}

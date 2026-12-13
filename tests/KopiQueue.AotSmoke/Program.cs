// A Native AOT app that uses KopiQueue as an application would (plan task 7.5, NFR-COMP-06). Run the published
// executable with KOPI_TEST_PG (or KOPI_TEST_MSSQL for the SQL Server build) set: it migrates a schema of its own, runs
// a host with workers, middleware, an error handler, a periodic job, health checks and OpenTelemetry, inserts and works
// jobs every way, uses the admin API, and exits 0 only if every check passes.
using System.Diagnostics;
using System.Text.Json.Nodes;
using KopiQueue;
using KopiQueue.AotSmoke;
using KopiQueue.Migrations;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry;
using OpenTelemetry.Trace;
#if KOPI_AOT_SQLSERVER
using KopiQueue.SqlServer;
using Microsoft.Data.SqlClient;
#else
using KopiQueue.Npgsql;
using Npgsql;
#endif

// PublishAot turns off the runtime's dynamic-code switches in every build, so tell Native AOT apart by the JIT: by now it
// has compiled methods, unless there is none.
var isNativeAot = System.Runtime.JitInfo.GetCompiledMethodCount() == 0;
Console.WriteLine(isNativeAot ? "Running as Native AOT." : "Running on the JIT: publish with PublishAot to check Native AOT.");
if (!isNativeAot && args.Contains("--require-aot"))
{
    Console.WriteLine("FAIL  --require-aot: this isn't a Native AOT executable.");
    return 1;
}

using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
var ct = timeout.Token;
var schema = "aot_" + Guid.NewGuid().ToString("N")[..12];
var checks = new Checks();

#if KOPI_AOT_SQLSERVER
const string Database = "SQL Server";
var connectionString = Environment.GetEnvironmentVariable("KOPI_TEST_MSSQL")
    ?? throw new InvalidOperationException("Set KOPI_TEST_MSSQL.");
await using (var connection = new SqlConnection(connectionString))
{
    await OpenWhenReadyAsync(connection, ct);
    await using var create = new SqlCommand($"CREATE SCHEMA {schema}", connection);
    await create.ExecuteNonQueryAsync(ct);
}

var driverOptions = new SqlServerDriverOptions { Schema = schema };
var migrationDriver = new SqlServerDriver(connectionString, driverOptions);
#else
const string Database = "PostgreSQL";
var connectionString = Environment.GetEnvironmentVariable("KOPI_TEST_PG")
    ?? throw new InvalidOperationException("Set KOPI_TEST_PG.");
await using var dataSource = NpgsqlDataSource.Create(connectionString);
await using (var connection = dataSource.CreateConnection())
{
    await OpenWhenReadyAsync(connection, ct);
    await using var create = new NpgsqlCommand($"CREATE SCHEMA {schema}", connection);
    await create.ExecuteNonQueryAsync(ct);
}

var driverOptions = new NpgsqlDriverOptions { Schema = schema };
var migrationDriver = new NpgsqlDriver(dataSource, driverOptions);
#endif

Console.WriteLine($"{Database}, schema {schema}.");
try
{
    await checks.RunAsync("migrate up", async () =>
    {
        var result = await migrationDriver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: ct);
        Checks.True(result.VersionAfter > 0, $"version after is {result.VersionAfter}");
    });

    var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
    builder.Logging.AddSimpleConsole(o => o.SingleLine = true).SetMinimumLevel(LogLevel.Warning);
    builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
    {
        ["KopiQueue:Queues:default:MaxWorkers"] = "10",
        ["KopiQueue:Queues:aot:MaxWorkers"] = "5",
        ["KopiQueue:FetchPollInterval"] = "00:00:00.200",
        ["KopiQueue:JobTimeout"] = "00:00:30",
        ["KopiQueue:ElectInterval"] = "00:00:01",
    });

    var recorder = new Recorder();
    builder.Services.AddSingleton(recorder);
    builder.Services.AddKopiQueue(kq =>
        {
#if KOPI_AOT_SQLSERVER
            kq.UseSqlServer(connectionString, driverOptions);
#else
            kq.UseNpgsql(dataSource, driverOptions);
#endif
            kq.UseJsonContext(AotJsonContext.Default)
                .AddWorker<ScriptArgs, ScriptWorker>()
                .AddWorker<TickArgs, TickWorker>()
                .AddWorkerMiddleware<CountingMiddleware>()
                .AddInsertMiddleware(new TaggingMiddleware())
                .UseErrorHandler<RecordingErrorHandler>()
                .AddPeriodicJob(new PeriodicJob(PeriodicSchedule.Every(TimeSpan.FromSeconds(1)), () => new InsertRequest(new TickArgs()))
                {
                    Id = "tick",
                    RunOnStart = true,
                });
        })
        .BindConfiguration("KopiQueue");
    builder.Services.AddHealthChecks().AddKopiQueue();
    using var tracing = Sdk.CreateTracerProviderBuilder()
        .AddKopiQueueInstrumentation()
        .AddProcessor(new CountingProcessor(recorder))
        .Build();

    using var host = builder.Build();
    await host.StartAsync(ct);
    var client = host.Services.GetRequiredService<IKopiClient>();

    await checks.RunAsync("a job completes", async () =>
    {
        var inserted = await client.InsertAsync(new ScriptArgs("ok"), cancellationToken: ct);
        var job = await WaitForAsync(client, inserted.Job.Id, JobState.Completed, ct);
        Checks.True(job.Tags.Contains("aot"), "the insert middleware's tag is missing");
    });

    await checks.RunAsync("a failed job is retried, and the error handler sees the failure", async () =>
    {
        var inserted = await client.InsertAsync(new ScriptArgs("fail-once"), cancellationToken: ct);
        var job = await WaitForAsync(client, inserted.Job.Id, JobState.Completed, ct);
        Checks.True(job.Attempt == 2 && job.Errors.Count == 1, $"attempt {job.Attempt}, {job.Errors.Count} errors");
        Checks.True(recorder.HandledErrors.Contains(job.Id), "the error handler wasn't called");
    });

    await checks.RunAsync("a snoozed job runs again", async () =>
    {
        var inserted = await client.InsertAsync(new ScriptArgs("snooze-once"), cancellationToken: ct);
        var job = await WaitForAsync(client, inserted.Job.Id, JobState.Completed, ct);
        Checks.True(job.Attempt == 1, $"attempt {job.Attempt}");
    });

    await checks.RunAsync("a worker cancels its job", async () =>
    {
        var inserted = await client.InsertAsync(new ScriptArgs("cancel"), cancellationToken: ct);
        await WaitForAsync(client, inserted.Job.Id, JobState.Cancelled, ct);
    });

    await checks.RunAsync("a job times out and is discarded on its last attempt", async () =>
    {
        var inserted = await client.InsertAsync(new ScriptArgs("hang"), new InsertOptions { MaxAttempts = 1 }, ct);
        var job = await WaitForAsync(client, inserted.Job.Id, JobState.Discarded, ct);
        Checks.True(job.Errors.Count == 1, $"{job.Errors.Count} errors");
    });

    await checks.RunAsync("a running job is cancelled from outside, then retried", async () =>
    {
        var inserted = await client.InsertAsync(new ScriptArgs("wait-for-cancel"), new InsertOptions { Queue = "aot" }, ct);
        await WaitForAsync(client, inserted.Job.Id, JobState.Running, ct);
        await client.JobCancelAsync(inserted.Job.Id, ct);
        await WaitForAsync(client, inserted.Job.Id, JobState.Cancelled, ct);

        await client.JobRetryAsync(inserted.Job.Id, ct);
        await WaitForAsync(client, inserted.Job.Id, JobState.Completed, ct); // its second attempt completes
    });

    await checks.RunAsync("a unique job is inserted once", async () =>
    {
        var unique = new InsertOptions { Unique = new UniqueOptions { ByArgs = true } };
        var first = await client.InsertAsync(new ScriptArgs("ok", "order-1"), unique, ct);
        var second = await client.InsertAsync(new ScriptArgs("ok", "order-1", "ignored by the key"), unique, ct);
        Checks.True(!first.UniqueSkippedAsDuplicate && second.UniqueSkippedAsDuplicate && second.Job.Id == first.Job.Id,
            $"first skipped {first.UniqueSkippedAsDuplicate}, second skipped {second.UniqueSkippedAsDuplicate}");
    });

    await checks.RunAsync("insert many and insert many fast", async () =>
    {
        var many = await client.InsertManyAsync([new InsertRequest(new ScriptArgs("ok")), new InsertRequest(new ScriptArgs("ok"))], ct);
        var fast = await client.InsertManyFastAsync([new InsertRequest(new ScriptArgs("ok", "fast")), new InsertRequest(new ScriptArgs("ok", "fast"))], ct);
        Checks.True(many.Count == 2 && fast == 2, $"{many.Count} and {fast} inserted");
        foreach (var result in many)
        {
            await WaitForAsync(client, result.Job.Id, JobState.Completed, ct);
        }
    });

    await checks.RunAsync("an insert in the caller's transaction commits and rolls back with it", async () =>
    {
#if KOPI_AOT_SQLSERVER
        await using var connection = new SqlConnection(connectionString);
#else
        await using var connection = await dataSource.OpenConnectionAsync(ct);
#endif
        if (connection.State != System.Data.ConnectionState.Open)
        {
            await connection.OpenAsync(ct);
        }

        long rolledBack;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            rolledBack = (await client.InsertAsync(new ScriptArgs("ok"), transaction, cancellationToken: ct)).Job.Id;
            await transaction.RollbackAsync(ct);
        }

        long committed;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            committed = (await client.InsertAsync(new ScriptArgs("ok"), transaction, cancellationToken: ct)).Job.Id;
            await transaction.CommitAsync(ct);
        }

        await WaitForAsync(client, committed, JobState.Completed, ct);
        Checks.True(await client.JobGetAsync(rolledBack, ct) is null, "the rolled-back job exists");
    });

    await checks.RunAsync("a paused queue isn't worked until resumed", async () =>
    {
        await client.QueuePauseAsync("aot", cancellationToken: ct);
        await Task.Delay(TimeSpan.FromSeconds(1), ct); // every client has seen the pause
        var inserted = await client.InsertAsync(new ScriptArgs("ok"), new InsertOptions { Queue = "aot" }, ct);
        await Task.Delay(TimeSpan.FromSeconds(1), ct);
        var job = await client.JobGetAsync(inserted.Job.Id, ct);
        Checks.True(job?.State == JobState.Available, $"the job is {job?.State}");

        await client.QueueResumeAsync("aot", cancellationToken: ct);
        await WaitForAsync(client, inserted.Job.Id, JobState.Completed, ct);
    });

    await checks.RunAsync("queue admin: list, get and update", async () =>
    {
        var queues = await client.QueueListAsync(cancellationToken: ct);
        Checks.True(queues.Queues.Any(q => q.Name == "aot"), "queue aot isn't listed");
        await client.QueueUpdateAsync("aot", new JsonObject { ["owner"] = "aot-smoke" }, ct);
        var queue = await client.QueueGetAsync("aot", ct);
        Checks.True(queue is not null && JsonNode.Parse(queue.MetadataJson)?["owner"]?.GetValue<string>() == "aot-smoke", "the metadata wasn't stored");
    });

    await checks.RunAsync("job admin: list and delete", async () =>
    {
        var listed = await client.JobListAsync(new JobListParams { Limit = 1000 }, ct);
        var completed = listed.Jobs.First(j => j.State == JobState.Completed);
        Checks.True(listed.Jobs.Count >= 10, $"{listed.Jobs.Count} jobs listed");
        await client.JobDeleteAsync(completed.Id, ct);
        Checks.True(await client.JobGetAsync(completed.Id, ct) is null, "the deleted job exists");
    });

    await checks.RunAsync("the periodic job ran", async () =>
    {
        await Until(() => recorder.Ticks > 0, "the periodic job never ran", ct);
    });

    await checks.RunAsync("the worker middleware ran", () =>
    {
        Checks.True(recorder.MiddlewareRuns > 0, "no middleware run");
        return Task.CompletedTask;
    });

    await checks.RunAsync("OpenTelemetry recorded spans", async () =>
    {
        await Until(() => recorder.Spans > 0, "no span", ct);
    });

    await checks.RunAsync("the health check is healthy", async () =>
    {
        var report = await host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync(ct);
        Checks.True(report.Status == HealthStatus.Healthy, $"{report.Status}: {string.Join("; ", report.Entries.Select(e => $"{e.Key} {e.Value.Status} {e.Value.Description}"))}");
    });

    await checks.RunAsync("the host stops", () => host.StopAsync(ct));

    await checks.RunAsync("migrate down to 0", async () =>
    {
        var result = await migrationDriver.CreateMigrator().MigrateAsync(MigrationDirection.Down, new MigrateOptions { TargetVersion = 0 }, ct);
        Checks.True(result.VersionAfter == 0, $"version after is {result.VersionAfter}");
    });
}
finally
{
#if KOPI_AOT_SQLSERVER
    // Migrating down to 0 removes KopiQueue's objects; the schema itself goes here.
    await using var connection = new SqlConnection(connectionString);
    await connection.OpenAsync(CancellationToken.None);
    await using var drop = new SqlCommand($"IF SCHEMA_ID('{schema}') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM sys.objects WHERE schema_id = SCHEMA_ID('{schema}')) DROP SCHEMA {schema}", connection);
    await drop.ExecuteNonQueryAsync(CancellationToken.None);
#else
    await using var drop = dataSource.CreateCommand($"DROP SCHEMA IF EXISTS {schema} CASCADE");
    await drop.ExecuteNonQueryAsync(CancellationToken.None);
#endif
}

Console.WriteLine(checks.Failed == 0 ? $"All {checks.Passed} checks passed." : $"{checks.Failed} check(s) failed.");
return checks.Failed == 0 ? 0 : 1;

static async Task<JobRow> WaitForAsync(IKopiClient client, long id, JobState state, CancellationToken ct)
{
    var limit = Stopwatch.StartNew();
    while (true)
    {
        var job = await client.JobGetAsync(id, ct) ?? throw new CheckException($"job {id} is missing");
        if (job.State == state)
        {
            return job;
        }

        if (limit.Elapsed > TimeSpan.FromSeconds(30))
        {
            throw new CheckException($"job {id} is {job.State}, not {state}, after 30 s");
        }

        await Task.Delay(50, ct);
    }
}

// A database container in CI may still be starting.
static async Task OpenWhenReadyAsync(System.Data.Common.DbConnection connection, CancellationToken ct)
{
    var limit = Stopwatch.StartNew();
    while (true)
    {
        try
        {
            await connection.OpenAsync(ct);
            return;
        }
        catch (System.Data.Common.DbException) when (limit.Elapsed < TimeSpan.FromSeconds(90))
        {
            await Task.Delay(TimeSpan.FromSeconds(2), ct);
        }
    }
}

static async Task Until(Func<bool> condition, string problem, CancellationToken ct)
{
    var limit = Stopwatch.StartNew();
    while (!condition())
    {
        if (limit.Elapsed > TimeSpan.FromSeconds(30))
        {
            throw new CheckException(problem);
        }

        await Task.Delay(50, ct);
    }
}

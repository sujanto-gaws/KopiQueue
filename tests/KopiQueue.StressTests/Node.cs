using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

namespace KopiQueue.StressTests;

/// <summary>
/// A working KopiQueue client in its own process, started by the runner:
/// <c>node postgres|sqlserver &lt;client-id&gt; &lt;schema&gt;</c>, with the connection string in <c>KOPI_STRESS_NODE_CS</c>
/// so its password never shows on a command line. It prints <c>ready</c> once started, <c>leader+ &lt;ms&gt;</c> and
/// <c>leader- &lt;ms&gt;</c> as it gains and loses leadership (Unix milliseconds of its clock), and
/// <c>health &lt;status&gt; &lt;ms&gt;</c> when its health changes, and <c>mem &lt;ms&gt; &lt;working set&gt; &lt;managed heap&gt;</c>
/// in bytes every <see cref="MemoryEvery"/>. It keeps finished jobs for the seconds in <c>KOPI_STRESS_RETENTION</c>. It stops cleanly when its standard input reads <c>stop</c>
/// or closes.
/// </summary>
internal static class Node
{
    /// <summary>A job attempt's timeout. Workers stop at it, so a run never outlasts it by much.</summary>
    public static readonly TimeSpan JobTimeout = TimeSpan.FromSeconds(3);

    /// <summary>
    /// When a running job is taken for stuck. Well past <see cref="JobTimeout"/>, so a job is only rescued when its node
    /// died or lost its completion; a rescue of a job still being worked would be a double run.
    /// </summary>
    public static readonly TimeSpan RescueAfter = TimeSpan.FromSeconds(15);

    /// <summary>
    /// The runner's <c>--check-the-checks</c>, passed on in <c>KOPI_STRESS_SABOTAGE</c>: a hanging job ignores its token and
    /// works for <see cref="SabotagedHang"/>, past its timeout, and jobs are rescued after 4 s, so a rescued job runs again
    /// while its first run goes on. KopiQueue allows that (workers must stop when cancelled), and invariant 1 must report it.
    /// </summary>
    public static bool Sabotaged { get; } = Environment.GetEnvironmentVariable("KOPI_STRESS_SABOTAGE") == "1";

    public static readonly TimeSpan SabotagedHang = TimeSpan.FromSeconds(8);

    public static readonly TimeSpan LeaderTtl = TimeSpan.FromSeconds(4);

    /// <summary>How often the node runs its health checks, and how long each may take.</summary>
    public static readonly TimeSpan HealthEvery = TimeSpan.FromMilliseconds(500);

    public static readonly TimeSpan HealthTimeout = TimeSpan.FromSeconds(2);

    /// <summary>How often the node prints its memory.</summary>
    public static readonly TimeSpan MemoryEvery = TimeSpan.FromMinutes(1);

    public static async Task<int> RunAsync(IReadOnlyList<string> args)
    {
        if (args is not [var driverName, var clientId, var schema]
            || Environment.GetEnvironmentVariable("KOPI_STRESS_NODE_CS") is not { Length: > 0 } connectionString)
        {
            await Console.Error.WriteLineAsync("usage: KOPI_STRESS_NODE_CS=<connection string> node postgres|sqlserver <client-id> <schema>");
            return 2;
        }

        var driver = driverName == "postgres" ? StressDriver.Postgres : StressDriver.SqlServer;
        var retention = TimeSpan.FromSeconds(double.Parse(
            Environment.GetEnvironmentVariable("KOPI_STRESS_RETENTION") ?? "7200", System.Globalization.CultureInfo.InvariantCulture));
        await using var dialect = Dialect.For(driver, connectionString, schema);
        var log = new RunLog(dialect, clientId);
        var client = new KopiClient(dialect.CreateDriver(), new KopiClientOptions
        {
            ClientId = clientId,
            Queues = Workload.Queues.ToDictionary(q => q.Key, q => new QueueOptions { MaxWorkers = q.Value }, StringComparer.Ordinal),
            Workers = new WorkerRegistry().Add(new WorkWorker(log)).Add(new UniqueWorker(log)),
            JobTimeout = JobTimeout,
            RescueStuckJobsAfter = Sabotaged ? TimeSpan.FromSeconds(4) : RescueAfter,
            ElectInterval = TimeSpan.FromSeconds(1),
            LeaderTtl = LeaderTtl,
            FetchPollInterval = TimeSpan.FromMilliseconds(250),
            SchedulerInterval = TimeSpan.FromSeconds(1),
            RetryPolicy = new FastRetryPolicy(),

            // Short, so a long run's table stays small, and its job cleaner works; the runner checks each job first.
            CompletedJobRetention = retention,
            CancelledJobRetention = retention,
            DiscardedJobRetention = retention,
            LoggerFactory = new NodeLog(),
        });

        // NFR-REL-04: KopiQueue.Hosting's health checks, on this client, as an app would register them.
        var services = new ServiceCollection()
            .AddSingleton<ILoggerFactory>(Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance)
            .AddSingleton(typeof(ILogger<>), typeof(Logger<>))
            .AddSingleton(client);
        services.AddHealthChecks().AddKopiQueue(timeout: HealthTimeout);
        await using var provider = services.BuildServiceProvider();
        var health = provider.GetRequiredService<HealthCheckService>();

        await client.StartAsync();
        Console.WriteLine("ready");
        using var stopHealth = new CancellationTokenSource();
        var watching = WatchHealthAsync(health, stopHealth.Token);
        var measuring = WatchMemoryAsync(stopHealth.Token);

        while (await Console.In.ReadLineAsync() is { } line && line != "stop")
        {
        }

        await stopHealth.CancelAsync();
        await watching;
        await measuring;
        await client.StopAsync();
        await log.FlushAsync(TimeSpan.FromMinutes(1));
        return 0;
    }

    /// <summary>Prints the process's working set and its managed heap, as of the last garbage collection.</summary>
    private static async Task WatchMemoryAsync(CancellationToken stop)
    {
        using var timer = new PeriodicTimer(MemoryEvery);
        try
        {
            do
            {
                Console.WriteLine(FormattableString.Invariant($"mem {RunLog.Now()} {Environment.WorkingSet} {GC.GetGCMemoryInfo().HeapSizeBytes}"));
            }
            while (await timer.WaitForNextTickAsync(stop));
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>Runs the health checks every <see cref="HealthEvery"/>, and prints the overall status when it changes.</summary>
    private static async Task WatchHealthAsync(HealthCheckService health, CancellationToken stop)
    {
        HealthStatus? last = null;
        while (!stop.IsCancellationRequested)
        {
            HealthStatus status;
            try
            {
                status = (await health.CheckHealthAsync(stop)).Status;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }

            if (status != last)
            {
                Console.WriteLine(FormattableString.Invariant($"health {status} {RunLog.Now()}"));
                last = status;
            }

            try
            {
                await Task.Delay(HealthEvery, stop);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }
}

/// <summary>
/// The node's log, for the runner: leadership changes on standard output, errors on standard error. Event IDs 2300
/// (elected), 2301 (no longer leader) and 2302 (resigned) are KopiQueue's, as design §10 lists them.
/// </summary>
internal sealed class NodeLog : ILoggerFactory, ILogger
{
    public ILogger CreateLogger(string categoryName) => this;

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        var now = RunLog.Now();
        switch (eventId.Id)
        {
            case 2300:
                Console.WriteLine(FormattableString.Invariant($"leader+ {now}"));
                return;
            case 2301 or 2302:
                Console.WriteLine(FormattableString.Invariant($"leader- {now}"));
                return;
            case 2303 or 2304 or 2305 or 2307:
                // The elector's failures, to explain a leadership violation.
                Console.WriteLine(FormattableString.Invariant($"elector {now} {eventId.Id} {exception?.GetType().Name}: {exception?.Message.ReplaceLineEndings(" ")}"));
                return;
        }

        // 2103: a job discarded after its last attempt, which the workload's poison jobs are meant to be.
        if (logLevel >= LogLevel.Error && eventId.Id != 2103)
        {
            Console.Error.WriteLine(FormattableString.Invariant($"error {eventId.Id} {formatter(state, exception)} {exception?.GetType().Name}"));
        }
    }

    public void Dispose()
    {
    }
}

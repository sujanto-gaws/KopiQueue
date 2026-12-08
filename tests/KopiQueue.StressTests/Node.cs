using Microsoft.Extensions.Logging;

namespace KopiQueue.StressTests;

/// <summary>
/// A working KopiQueue client in its own process, started by the runner:
/// <c>node postgres|sqlserver &lt;client-id&gt; &lt;schema&gt;</c>, with the connection string in <c>KOPI_STRESS_NODE_CS</c>
/// so its password never shows on a command line. It prints <c>ready</c> once started, <c>leader+ &lt;ms&gt;</c> and
/// <c>leader- &lt;ms&gt;</c> as it gains and loses leadership (Unix milliseconds of its clock), and stops cleanly when its
/// standard input reads <c>stop</c> or closes.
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

    public static async Task<int> RunAsync(IReadOnlyList<string> args)
    {
        if (args is not [var driverName, var clientId, var schema]
            || Environment.GetEnvironmentVariable("KOPI_STRESS_NODE_CS") is not { Length: > 0 } connectionString)
        {
            await Console.Error.WriteLineAsync("usage: KOPI_STRESS_NODE_CS=<connection string> node postgres|sqlserver <client-id> <schema>");
            return 2;
        }

        var driver = driverName == "postgres" ? StressDriver.Postgres : StressDriver.SqlServer;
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
            LoggerFactory = new NodeLog(),
        });

        await client.StartAsync();
        Console.WriteLine("ready");

        while (await Console.In.ReadLineAsync() is { } line && line != "stop")
        {
        }

        await client.StopAsync();
        return 0;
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

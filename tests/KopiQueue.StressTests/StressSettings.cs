using System.Globalization;

namespace KopiQueue.StressTests;

/// <summary>The database a run uses.</summary>
internal enum StressDriver
{
    Postgres,
    SqlServer,
}

/// <summary>
/// A run's settings, from the command line:
/// <c>run postgres|sqlserver [--duration 20m] [--nodes 4] [--steady 0] [--seed 1] [--rate 150] [--fault-every 4s] [--rcsi on|off]
/// [--docker container | --restart command...] [--restart-every 4m] [--check-every 10m] [--retention 2h] [--report path] [--keep]
/// [--check-the-checks]</c>.
/// </summary>
internal sealed record StressSettings
{
    public required StressDriver Driver { get; init; }

    /// <summary>How long the workload and the faults run, before the drain.</summary>
    public TimeSpan Duration { get; init; } = TimeSpan.FromMinutes(20);

    /// <summary>Working client processes at any time, apart from those killed and not yet restarted.</summary>
    public int Nodes { get; init; } = 4;

    /// <summary>
    /// Nodes that are never killed: the first <c>--steady</c> slots. They still go through killed sessions and restarts, so
    /// on a long run their memory shows whether a client leaks (invariant 8).
    /// </summary>
    public int Steady { get; init; }

    /// <summary>Seeds the workload and the faults. The same seed gives the same choices, though not the same timing.</summary>
    public int Seed { get; init; } = Environment.TickCount;

    /// <summary>Jobs inserted per second, on average.</summary>
    public double Rate { get; init; } = 150;

    /// <summary>The mean time between faults; each wait is 50–150% of it.</summary>
    public TimeSpan FaultEvery { get; init; } = TimeSpan.FromSeconds(4);

    /// <summary>SQL Server only: READ_COMMITTED_SNAPSHOT on the run's database (NFR-REL-06). Default: off, as on a new server.</summary>
    public bool ReadCommittedSnapshot { get; init; }

    /// <summary>
    /// Shell commands that restart the database server, used in turn, one every <see cref="RestartEvery"/>; none by default.
    /// The runner never restarts a server unless given one. An outage is a fault like the others: the run checks that no
    /// node crashes, that each reports itself unhealthy and then healthy again (NFR-REL-04), and that the invariants hold.
    /// </summary>
    public IReadOnlyList<string> Restarts { get; init; } = [];

    /// <summary>
    /// A Docker container that runs the database server, to restart in place of <see cref="Restarts"/>: in turn
    /// <c>docker stop</c> and <c>docker kill</c>, then <c>docker start</c> after 3 s. The runner runs <c>docker</c> itself,
    /// without a shell, so this works the same on Windows.
    /// </summary>
    public string? Docker { get; init; }

    /// <summary>The time between restarts; each wait is 75–125% of it.</summary>
    public TimeSpan RestartEvery { get; init; } = TimeSpan.FromMinutes(4);

    /// <summary>
    /// How often the runner checks the jobs that have finished, and then forgets them. A long run so holds about this much
    /// work at a time, in its memory and in the database, and a violation shows within this time of happening.
    /// </summary>
    public TimeSpan CheckEvery { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// How long the nodes keep a finished job before their job cleaner deletes it: every finished state alike. It must
    /// leave time for the checks to see every job (see <see cref="Parse"/>).
    /// </summary>
    public TimeSpan Retention { get; init; } = TimeSpan.FromHours(2);

    /// <summary>
    /// Breaks a rule on purpose, to show the checks catch it: hanging jobs ignore their timeout and are rescued while they
    /// still run (<see cref="Node.Sabotaged"/>). The run must then fail invariant 1.
    /// </summary>
    public bool CheckTheChecks { get; init; }

    /// <summary>Where to write the Markdown report as well as standard output.</summary>
    public string? ReportPath { get; init; }

    /// <summary>Keep the run's schema or database afterwards, to look at it.</summary>
    public bool Keep { get; init; }

    public static StressSettings Parse(IReadOnlyList<string> args)
    {
        if (args.Count == 0)
        {
            throw new ArgumentException("Name the database: postgres or sqlserver.");
        }

        var settings = new StressSettings
        {
            Driver = args[0] switch
            {
                "postgres" => StressDriver.Postgres,
                "sqlserver" => StressDriver.SqlServer,
                _ => throw new ArgumentException($"Unknown database '{args[0]}': use postgres or sqlserver."),
            },
        };

        for (var i = 1; i < args.Count; i++)
        {
            string Value() => i + 1 < args.Count ? args[++i] : throw new ArgumentException($"{args[i]} needs a value.");
            settings = args[i] switch
            {
                "--duration" => settings with { Duration = ParseTime(Value()) },
                "--nodes" => settings with { Nodes = int.Parse(Value(), CultureInfo.InvariantCulture) },
                "--steady" => settings with { Steady = int.Parse(Value(), CultureInfo.InvariantCulture) },
                "--seed" => settings with { Seed = int.Parse(Value(), CultureInfo.InvariantCulture) },
                "--rate" => settings with { Rate = double.Parse(Value(), CultureInfo.InvariantCulture) },
                "--fault-every" => settings with { FaultEvery = ParseTime(Value()) },
                "--rcsi" => settings with { ReadCommittedSnapshot = Value() == "on" },
                "--restart" => settings with { Restarts = [.. settings.Restarts, Value()] },
                "--restart-every" => settings with { RestartEvery = ParseTime(Value()) },
                "--docker" => settings with { Docker = Value() },
                "--check-every" => settings with { CheckEvery = ParseTime(Value()) },
                "--retention" => settings with { Retention = ParseTime(Value()) },
                "--report" => settings with { ReportPath = Value() },
                "--check-the-checks" => settings with { CheckTheChecks = true },
                "--keep" => settings with { Keep = true },
                _ => throw new ArgumentException($"Unknown option '{args[i]}'."),
            };
        }

        if (settings.Nodes < 2)
        {
            throw new ArgumentException("--nodes must be at least 2: a kill needs a survivor.");
        }

        if (settings.Steady < 0 || settings.Steady >= settings.Nodes)
        {
            throw new ArgumentException("--steady must be at least 0 and less than --nodes, so some node can be killed.");
        }

        if (settings.Docker is not null && settings.Restarts.Count > 0)
        {
            throw new ArgumentException("Give --docker or --restart, not both.");
        }

        if (settings.CheckEvery < TimeSpan.FromSeconds(10))
        {
            throw new ArgumentException("--check-every must be at least 10s.");
        }

        // A job is checked within Invariants.Settle + --check-every of finishing, or a little later if a check fails or
        // the server is down; the cleaner mustn't delete it first.
        var leastRetention = (settings.CheckEvery * 2) + Invariants.Settle + TimeSpan.FromMinutes(5);
        if (settings.Retention < leastRetention)
        {
            throw new ArgumentException($"--retention must be at least twice --check-every plus {(Invariants.Settle + TimeSpan.FromMinutes(5)).TotalMinutes:N0} minutes: {leastRetention.TotalMinutes:N0} minutes here.");
        }

        return settings;
    }

    /// <summary>A time such as <c>90s</c>, <c>20m</c> or <c>72h</c>.</summary>
    public static TimeSpan ParseTime(string text)
    {
        var number = double.Parse(text[..^1], CultureInfo.InvariantCulture);
        return text[^1] switch
        {
            's' => TimeSpan.FromSeconds(number),
            'm' => TimeSpan.FromMinutes(number),
            'h' => TimeSpan.FromHours(number),
            _ => throw new ArgumentException($"'{text}' needs a unit: s, m or h."),
        };
    }
}

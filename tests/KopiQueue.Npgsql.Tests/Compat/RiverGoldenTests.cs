using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;
using KopiQueue.Migrations;
using KopiQueue.Npgsql.Tests.Migrations;
using KopiQueue.TestInfrastructure;
using Npgsql;

namespace KopiQueue.Npgsql.Tests.Compat;

/// <summary>
/// River compatibility beyond the catalog (plan task 7.3, NFR-COMP-05, acceptance criterion 6): notification channels and
/// payloads, the job row each outcome leaves, and queue rows after pause, resume and update, against River v0.51.2's results
/// recorded in <c>Migrations/River/v0.51.2</c> (see its README). River itself is never run (ADR-008). The catalog and the
/// state bitmask are checked by <c>RiverMainLineTests</c>, the unique-key vectors by <c>UniqueKeyTests</c>.
/// </summary>
public sealed class RiverGoldenTests(PostgresFixture db) : IClassFixture<PostgresFixture>
{
    private const string ClientId = "kopi-compat";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<string> Scripts => ["ok", "fail", "fail-last", "snooze", "cancel"];

    [Fact]
    public async Task An_insert_notifies_its_queue_as_River_does()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, schema) = await MigratedAsync(ds);
        await using var listener = await ListenAsync(ds, schema);
        var client = new KopiClient(driver);

        await client.InsertAsync(new CompatArgs("ok"), new InsertOptions { Queue = "compat" }, Ct);
        Assert.Equal(Goldens.Notifications["one insert into compat"], await listener.SettledAsync(1, schema));

        await client.InsertManyAsync([Request("compat"), Request("compat"), Request("compat")], Ct);
        Assert.Equal(Goldens.Notifications["insert many: 3 jobs into compat, one call"], await listener.SettledAsync(1, schema));
    }

    [Fact]
    public async Task A_burst_of_inserts_notifies_the_same_queues_as_River_with_the_same_payloads()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, schema) = await MigratedAsync(ds);
        await using var listener = await ListenAsync(ds, schema);
        var client = new KopiClient(driver);

        // River throttles a burst to one notification per queue; KopiQueue notifies once per call. Listeners coalesce
        // wake-ups, so only which queues are announced, and how, has to match.
        for (var i = 0; i < 3; i++)
        {
            await client.InsertAsync(new CompatArgs("ok"), new InsertOptions { Queue = "compat" }, Ct);
        }

        var burst = await listener.SettledAsync(3, schema);
        Assert.Equal(Goldens.Notifications["burst: 3 inserts into compat in quick succession"], burst.Distinct());

        await client.InsertAsync(new CompatArgs("ok"), new InsertOptions { Queue = "compat" }, Ct);
        Assert.Equal(Goldens.Notifications["a later insert into compat"], await listener.SettledAsync(1, schema));

        await client.InsertAsync(new CompatArgs("ok"), new InsertOptions { Queue = "other" }, Ct);
        Assert.Equal(Goldens.Notifications["an insert into other"], await listener.SettledAsync(1, schema));
    }

    [Fact]
    public async Task A_client_announces_only_its_resignation_as_River_does()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, schema) = await MigratedAsync(ds);
        // A past leader's expired lease: an empty table is won only once the server has been up for a whole lease (#240,
        // design §5.5), and CI's servers are younger than that.
        await using (var past = ds.CreateCommand(
            $"INSERT INTO {schema}.river_leader (leader_id, elected_at, expires_at) VALUES ('past-leader', now() - interval '2 minutes', now() - interval '1 minute')"))
        {
            await past.ExecuteNonQueryAsync(Ct);
        }

        await using var listener = await ListenAsync(ds, schema);
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["compat"] = new() { MaxWorkers = 1 } },
            Workers = new WorkerRegistry().Add(new CompatWorker()),
            ClientId = ClientId,
            ElectInterval = TimeSpan.FromSeconds(1),
            LeaderTtl = TimeSpan.FromSeconds(60),
        });

        await client.StartAsync(Ct);
        try
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (await LeaderAsync(ds, schema) != ClientId)
            {
                Assert.True(DateTime.UtcNow < deadline, "The client was not elected.");
                await Task.Delay(50, Ct);
            }

            await Task.Delay(TimeSpan.FromSeconds(1), Ct); // long enough for an announcement of the election to arrive
        }
        finally
        {
            await client.StopAsync(Ct);
        }

        var heard = await listener.SettledAsync(1, schema);
        Assert.Equal(Goldens.Notifications["a client's life"].Select(l => l.Replace("<client_id>", ClientId, StringComparison.Ordinal)), heard);

        // River deletes its row when it resigns. KopiQueue expires its lease and keeps the row, so that an empty table means
        // a crash (#240, a known difference: see the goldens' README). Either way nobody holds the lease.
        Assert.Null(await LeaderAsync(ds, schema));
        await using var rows = ds.CreateCommand($"SELECT count(*) FROM {schema}.river_leader");
        Assert.Equal(1L, (long)(await rows.ExecuteScalarAsync(Ct))!);
    }

    [Theory]
    [MemberData(nameof(Scripts))]
    public async Task Each_way_an_attempt_ends_leaves_the_job_row_River_leaves(string script)
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, _) = await MigratedAsync(ds);
        var expected = Goldens.Outcomes[script];

        var actual = await OutcomeAsync(driver, script);

        if (script == "cancel")
        {
            // Known difference (see the goldens' README): River records a cancel's reason as "JobCancelError: <reason>",
            // KopiQueue as "<reason>". This fails once KopiQueue matches River; then drop this branch.
            Assert.NotEqual(expected, actual);
            Assert.Equal(expected.Replace("'JobCancelError: ", "'", StringComparison.Ordinal), actual);
            return;
        }

        Assert.Equal(expected, actual);
    }

    [Fact]
    public async Task Pause_resume_and_update_leave_the_queue_rows_and_notifications_River_leaves()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var (driver, schema) = await MigratedAsync(ds);
        var admin = new KopiClient(driver);

        (string Label, Func<Task> Run)[] steps =
        [
            ("pause alpha", () => admin.QueuePauseAsync("alpha", cancellationToken: Ct)),
            ("pause alpha again", () => admin.QueuePauseAsync("alpha", cancellationToken: Ct)),
            ("pause missing", () => admin.QueuePauseAsync("missing", cancellationToken: Ct)),
            ("pause *", () => admin.QueuePauseAsync("*", cancellationToken: Ct)),
            ("resume alpha", () => admin.QueueResumeAsync("alpha", cancellationToken: Ct)),
            ("resume alpha again", () => admin.QueueResumeAsync("alpha", cancellationToken: Ct)),
            ("resume missing", () => admin.QueueResumeAsync("missing", cancellationToken: Ct)),
            ("resume *", () => admin.QueueResumeAsync("*", cancellationToken: Ct)),
            ("update alpha", () => admin.QueueUpdateAsync("alpha", new JsonObject { ["k"] = "v", ["n"] = 1 }, Ct)),
            ("update missing", () => admin.QueueUpdateAsync("missing", new JsonObject { ["k"] = "v" }, Ct)),
        ];

        await using (var cmd = ds.CreateCommand($"""
            INSERT INTO {schema}.river_queue (name, created_at, updated_at)
            VALUES ('alpha', now() - interval '1 hour', now() - interval '1 hour'), ('beta', now() - interval '1 hour', now() - interval '1 hour')
            """))
        {
            await cmd.ExecuteNonQueryAsync(Ct);
        }

        await using var listener = await ListenAsync(ds, schema);
        var trace = new List<string>();
        var before = await QueueRowsAsync(ds, schema);
        foreach (var (label, run) in steps)
        {
            string? error = null;
            try
            {
                await run();
            }
            catch (KopiNotFoundException)
            {
                error = "not found";
            }

            // A step that notifies is heard within the wait; one that doesn't has the same time to show it was silent.
            var notifications = await listener.SettledAsync(0, schema);
            var rows = await QueueRowsAsync(ds, schema);
            var states = rows.Select(r =>
                $"{r.Key}: {(r.Value.Paused ? "paused" : "running")}, {(r.Value.UpdatedAt != before[r.Key].UpdatedAt ? "updated" : "unchanged")}, {r.Value.Metadata}");
            var payloads = notifications.Select(n => n[(n.IndexOf(' ', StringComparison.Ordinal) + 1)..]);
            trace.Add($"{label}: error {error ?? "none"}; notify [{string.Join(", ", payloads)}]; {string.Join("; ", states)}");
            Assert.All(notifications, n => Assert.StartsWith("<schema>.river_control ", n, StringComparison.Ordinal));
            before = rows;
        }

        Assert.Equal(Goldens.QueueTrace, trace);
    }

    private static InsertRequest Request(string queue) => new(new CompatArgs("ok"), new InsertOptions { Queue = queue });

    /// <summary>Works one job of <paramref name="script"/> and describes the row it leaves, as the removed interop suite did.</summary>
    private static async Task<string> OutcomeAsync(IKopiDriver driver, string script)
    {
        var id = (await new KopiClient(driver).InsertAsync(
            new CompatArgs(script), new InsertOptions { Queue = "compat", MaxAttempts = script == "fail-last" ? 1 : 25 }, Ct)).Job.Id;
        var worker = new CompatWorker();
        var client = new KopiClient(driver, new KopiClientOptions
        {
            Queues = new Dictionary<string, QueueOptions> { ["compat"] = new() { MaxWorkers = 5 } },
            Workers = new WorkerRegistry().Add(worker),
            ClientId = ClientId,
            FetchPollInterval = TimeSpan.FromMilliseconds(100),
            FetchCooldown = TimeSpan.FromMilliseconds(5),
        });
        await client.StartAsync(Ct);
        try
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (worker.Ran.IsEmpty)
            {
                Assert.True(DateTime.UtcNow < deadline, "The job was not worked.");
                await Task.Delay(20, Ct);
            }
        }
        finally
        {
            await client.StopAsync(Ct); // writes the outcome
        }

        var job = await driver.GetExecutor().JobGetByIdAsync(id, Ct) ?? throw new InvalidOperationException($"Job {id} is missing.");
        var reference = job.AttemptedAt ?? job.CreatedAt;
        var scheduled = (job.ScheduledAt - reference).TotalMinutes switch
        {
            < 1 => "now",
            > 9 and < 11 => "+10m",
            var m => $"{m:0.#}m",
        };
        using var metadata = JsonDocument.Parse(job.MetadataJson);
        var snoozes = metadata.RootElement.TryGetProperty("snoozes", out var s) ? s.GetRawText() : "-";
        var errors = string.Join("; ", job.Errors.Select(e => $"#{e.Attempt} '{e.Error}'"));
        return $"state={job.State} attempt={job.Attempt}/{job.MaxAttempts} scheduled={scheduled} finalized={job.FinalizedAt is not null} " +
               $"snoozes={snoozes} errors=[{errors}]";
    }

    private static async Task<SortedDictionary<string, (bool Paused, DateTime UpdatedAt, string Metadata)>> QueueRowsAsync(NpgsqlDataSource ds, string schema)
    {
        await using var cmd = ds.CreateCommand($"SELECT name, paused_at IS NOT NULL, updated_at, metadata::text FROM {schema}.river_queue");
        var rows = new SortedDictionary<string, (bool, DateTime, string)>(StringComparer.Ordinal);
        await using var reader = await cmd.ExecuteReaderAsync(Ct);
        while (await reader.ReadAsync(Ct))
        {
            rows[reader.GetString(0)] = (reader.GetBoolean(1), reader.GetDateTime(2), Canonical(JsonNode.Parse(reader.GetString(3))));
        }

        return rows;
    }

    /// <summary>The client that holds an unexpired lease, if any.</summary>
    private static async Task<string?> LeaderAsync(NpgsqlDataSource ds, string schema)
    {
        await using var cmd = ds.CreateCommand($"SELECT leader_id FROM {schema}.river_leader WHERE expires_at > now()");
        return await cmd.ExecuteScalarAsync(Ct) as string;
    }

    /// <summary>JSON with object keys sorted and no spaces, so payloads written differently compare equal.</summary>
    private static string Canonical(JsonNode? node) => node switch
    {
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => JsonSerializer.Serialize(p.Key) + ":" + Canonical(p.Value))) + "}",
        JsonArray a => "[" + string.Join(",", a.Select(Canonical)) + "]",
        null => "null",
        _ => node.ToJsonString(),
    };

    private static async Task<(IKopiDriver Driver, string Schema)> MigratedAsync(NpgsqlDataSource ds)
    {
        var schema = "g_" + Guid.NewGuid().ToString("N")[..12];
        await using (var cmd = ds.CreateCommand($"CREATE SCHEMA {schema}"))
        {
            await cmd.ExecuteNonQueryAsync(Ct);
        }

        var driver = new NpgsqlDriver(ds, new NpgsqlDriverOptions { Schema = schema });
        await driver.CreateMigrator().MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        return (driver, schema);
    }

    /// <summary>Listens on all three River channels of <paramref name="schema"/>.</summary>
    private static async Task<Listener> ListenAsync(NpgsqlDataSource ds, string schema)
    {
        var connection = await ds.OpenConnectionAsync(Ct);
        foreach (var topic in new[] { "river_insert", "river_control", "river_leadership" })
        {
            await using var cmd = new NpgsqlCommand($"LISTEN \"{schema}.{topic}\"", connection);
            await cmd.ExecuteNonQueryAsync(Ct);
        }

        return new Listener(connection);
    }

    /// <summary>Collects the notifications a connection hears until disposed.</summary>
    private sealed class Listener : IAsyncDisposable
    {
        private readonly NpgsqlConnection _connection;
        private readonly ConcurrentQueue<(string Channel, string Payload)> _heard = new();
        private readonly CancellationTokenSource _stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        private readonly Task _loop;

        public Listener(NpgsqlConnection connection)
        {
            _connection = connection;
            connection.Notification += (_, e) => _heard.Enqueue((e.Channel, e.Payload));
            _loop = Task.Run(async () =>
            {
                try
                {
                    while (true)
                    {
                        await connection.WaitAsync(_stop.Token);
                    }
                }
                catch (OperationCanceledException)
                {
                }
            }, Ct);
        }

        /// <summary>
        /// Waits up to 10 s for at least <paramref name="atLeast"/> notifications, then until none arrives for 500 ms, and
        /// takes what was heard: one line each, the channel with the schema as <c>&lt;schema&gt;</c>, then the canonical payload.
        /// </summary>
        public async Task<List<string>> SettledAsync(int atLeast, string schema)
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (_heard.Count < atLeast && DateTime.UtcNow < deadline)
            {
                await Task.Delay(20, Ct);
            }

            int count;
            do
            {
                count = _heard.Count;
                await Task.Delay(500, Ct);
            }
            while (_heard.Count != count);

            var lines = new List<string>();
            while (_heard.TryDequeue(out var h))
            {
                lines.Add($"{h.Channel.Replace(schema, "<schema>", StringComparison.Ordinal)} {Canonical(JsonNode.Parse(h.Payload))}");
            }

            return lines;
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            await _loop;
            await _connection.DisposeAsync();
            _stop.Dispose();
        }
    }

    /// <summary>River v0.51.2's results, recorded in <c>Migrations/River/v0.51.2</c>.</summary>
    private static class Goldens
    {
        private static readonly string Directory = Path.Combine(AppContext.BaseDirectory, "Migrations", "River", RiverMainLineTests.PinnedVersion);

        /// <summary>The notifications of each section of <c>notifications.txt</c>.</summary>
        public static readonly Dictionary<string, List<string>> Notifications = LoadSections("notifications.txt");

        /// <summary>The described job row of each script of <c>job-outcomes.txt</c>.</summary>
        public static readonly Dictionary<string, string> Outcomes = Lines("job-outcomes.txt")
            .Select(l => l.Split(": ", 2))
            .ToDictionary(p => p[0], p => p[1], StringComparer.Ordinal);

        /// <summary>The lines of <c>queue-trace.txt</c>, one for each step.</summary>
        public static readonly List<string> QueueTrace = Lines("queue-trace.txt");

        /// <summary>The lines of a golden that are neither blank nor comments.</summary>
        private static List<string> Lines(string file) =>
            [.. File.ReadAllLines(Path.Combine(Directory, file)).Where(l => l.Length > 0 && !l.StartsWith('#'))];

        private static Dictionary<string, List<string>> LoadSections(string file)
        {
            var sections = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            List<string>? current = null;
            foreach (var line in Lines(file))
            {
                if (line.StartsWith('[') && line.EndsWith(']'))
                {
                    sections.Add(line[1..^1], current = []);
                }
                else
                {
                    (current ?? throw new InvalidDataException($"{file}: '{line}' comes before any section.")).Add(line);
                }
            }

            return sections;
        }
    }

    /// <summary>The args of the removed interop suite: kind <c>compat_task</c>, args <c>{"what": ...}</c>.</summary>
    [JobKind("compat_task")]
    public sealed record CompatArgs(string What) : IJobArgs;

    /// <summary>The worker of the removed interop suite: each script ends its attempt one way.</summary>
    private sealed class CompatWorker : Worker<CompatArgs>
    {
        public ConcurrentBag<long> Ran { get; } = [];

        public override TimeSpan? NextRetry(Job<CompatArgs> job) => TimeSpan.FromMinutes(10);

        public override Task WorkAsync(Job<CompatArgs> job, CancellationToken cancellationToken)
        {
            Ran.Add(job.Id);
            return job.Args.What switch
            {
                "ok" => Task.CompletedTask,
                "fail" or "fail-last" => throw new InvalidOperationException("compat failure"),
                "snooze" => throw JobControl.Snooze(TimeSpan.FromMinutes(10)),
                "cancel" => throw JobControl.Cancel("compat cancel"),
                _ => throw new ArgumentOutOfRangeException(nameof(job), job.Args.What, "Unknown script."),
            };
        }
    }
}

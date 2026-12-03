using System.Data.Common;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using KopiQueue.Drivers;
using KopiQueue.Serialization;

namespace KopiQueue.Tests;

/// <summary>Starting and stopping a client, and checking its configuration (plan task 2.7: FR-HST-03, FR-DEF-06).</summary>
public sealed class KopiClientLifecycleTests
{
    /// <summary>Knows <see cref="NoopArgs"/>: without it, a client with a <see cref="NoopWorker"/> does not start.</summary>
    internal static readonly SystemTextJsonArgsSerializer Json = new(LifecycleJsonContext.Default);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_insert_only_client_starts_nothing_and_never_touches_the_database()
    {
        var driver = new IdleDriver();
        var client = new KopiClient(driver);

        await client.StartAsync(Ct);
        await Task.Delay(100, Ct);
        await client.StopAsync(Ct);

        Assert.False(client.IsWorking);
        Assert.Equal(0, driver.Fetches);
        Assert.Equal(0, driver.ListenerRequests);
    }

    [Fact]
    public async Task A_working_client_fetches_until_stopped_and_stopping_twice_is_harmless()
    {
        var driver = new IdleDriver();
        var client = new KopiClient(driver, Working());

        await client.StartAsync(Ct);
        await Until(() => driver.Queues.Count() == 2); // each queue has its own loop, so one can fetch well before the other
        var working = client.IsWorking;
        await client.StopAsync(Ct);
        await client.StopAsync(Ct);
        var fetches = driver.Fetches;
        await Task.Delay(200, Ct);

        Assert.True(working);
        Assert.False(client.IsWorking);
        Assert.Equal(fetches, driver.Fetches);
        Assert.Equal(["a", "b"], driver.Queues.Order());
    }

    [Fact]
    public async Task A_stop_with_one_failed_step_finishes_the_others_and_then_throws_that_error()
    {
        var (driver, log) = (new IdleDriver { Elects = true }, new TestLog { FailsOn = [1001] }); // "is stopping", the first step
        var client = new KopiClient(driver, Working(log));
        using var events = client.Subscribe(KopiEventKind.JobCompleted);
        await client.StartAsync(Ct);
        await Until(() => driver.Queues.Count() == 2 && log.Count(2400) == 1);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => client.StopAsync(Ct));
        var again = await Assert.ThrowsAsync<InvalidOperationException>(() => client.StopAsync(Ct));
        var fetches = driver.Fetches;
        await Task.Delay(200, Ct);

        Assert.Equal("The log is full.", error.Message);
        Assert.Same(error, again);
        Assert.Equal(fetches, driver.Fetches);
        Assert.Equal((1, 1, 1), (driver.Resignations, log.Count(1003), log.Count(1002)));
        Assert.False(client.IsWorking);
        Assert.Equal(ClientState.Stopped, client.GetHealth().State);
        Assert.True(events.Reader.Completion.IsCompleted);
    }

    /// <summary>Asking whether a level is enabled can fail too, and it comes before any other step.</summary>
    [Fact]
    public async Task A_stop_finishes_its_steps_when_the_log_does_not_even_tell_what_is_enabled()
    {
        var (driver, log) = (new IdleDriver { Elects = true }, new TestLog());
        var client = new KopiClient(driver, Working(log));
        await client.StartAsync(Ct);
        await Until(() => driver.Queues.Count() == 2 && log.Count(2400) == 1);

        log.IsEnabledFails = true;
        await Assert.ThrowsAnyAsync<Exception>(() => client.StopAsync(Ct));

        Assert.Equal(1, driver.Resignations);
        Assert.Equal(ClientState.Stopped, client.GetHealth().State);
    }

    /// <summary>The timers for storing results and for resigning can't be started, so both run on the system's.</summary>
    [Fact]
    public async Task A_stop_with_several_failed_steps_finishes_the_others_and_then_throws_them_all()
    {
        var (driver, log, clock) = (new IdleDriver { Elects = true }, new TestLog { FailsOn = [1003] }, new FailingClock());
        var client = new KopiClient(driver, Working(log, clock));
        await client.StartAsync(Ct);
        await Until(() => driver.Queues.Count() == 2 && log.Count(2400) == 1);

        clock.TimersFail = true;
        var error = await Assert.ThrowsAsync<AggregateException>(() => client.StopAsync(Ct));

        Assert.Equal(["The timer could not be started.", "The timer could not be started."], error.InnerExceptions.Select(e => e.Message));
        Assert.Equal((1, 2, 1), (driver.Resignations, log.Count(1003), log.Count(1002))); // though 1003 could not be logged
        Assert.False(client.IsWorking);
    }

    [Fact]
    public async Task A_client_starts_once()
    {
        var client = new KopiClient(new IdleDriver(), Working());
        await client.StartAsync(Ct);
        await client.StopAsync(Ct);

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.StartAsync(Ct));
    }

    [Fact]
    public async Task Stopping_a_client_that_never_started_is_harmless() =>
        await new KopiClient(new IdleDriver(), Working()).StopAsync(Ct);

    [Fact]
    public void The_client_id_defaults_to_machine_process_and_a_random_suffix()
    {
        var a = new KopiClient(new IdleDriver()).ClientId;
        var b = new KopiClient(new IdleDriver()).ClientId;

        Assert.StartsWith($"{Environment.MachineName}-{Environment.ProcessId}-", a, StringComparison.Ordinal);
        Assert.NotEqual(a, b);
        Assert.Equal("worker-7", new KopiClient(new IdleDriver(), new KopiClientOptions { ClientId = "worker-7" }).ClientId);
    }

    public static TheoryData<string, KopiClientOptions> InvalidConfigurations() => new()
    {
        { "no queues", new KopiClientOptions { Workers = Workers(), ArgsSerializer = Json } },
        { "no workers", new KopiClientOptions { Queues = Queue("a", 1) } },
        { "an empty registry", new KopiClientOptions { Queues = Queue("a", 1), Workers = new WorkerRegistry() } },
        { "MaxWorkers 0", new KopiClientOptions { Queues = Queue("a", 0), Workers = Workers(), ArgsSerializer = Json } },
        { "MaxWorkers 10,001", new KopiClientOptions { Queues = Queue("a", 10_001), Workers = Workers(), ArgsSerializer = Json } },
        { "a bad queue name", new KopiClientOptions { Queues = Queue("Not A Queue!", 1), Workers = Workers(), ArgsSerializer = Json } },
        { "a zero job timeout", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, JobTimeout = TimeSpan.Zero } },
        { "a zero poll interval", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, FetchPollInterval = TimeSpan.Zero } },
        { "a negative cooldown", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, FetchCooldown = TimeSpan.FromSeconds(-1) } },
        { "a poll interval too long for a timer", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, FetchPollInterval = TooLong } },
        { "a cooldown too long for a timer", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, FetchCooldown = TooLong } },
        { "a queue's zero poll interval", new KopiClientOptions { Queues = OneQueue(new() { MaxWorkers = 1, FetchPollInterval = TimeSpan.Zero }), Workers = Workers(), ArgsSerializer = Json } },
        { "a queue's poll interval too long for a timer", new KopiClientOptions { Queues = OneQueue(new() { MaxWorkers = 1, FetchPollInterval = TooLong }), Workers = Workers(), ArgsSerializer = Json } },
        { "a queue's infinite poll interval", new KopiClientOptions { Queues = OneQueue(new() { MaxWorkers = 1, FetchPollInterval = Timeout.InfiniteTimeSpan }), Workers = Workers(), ArgsSerializer = Json } },
        { "a queue's negative cooldown", new KopiClientOptions { Queues = OneQueue(new() { MaxWorkers = 1, FetchCooldown = TimeSpan.FromTicks(-1) }), Workers = Workers(), ArgsSerializer = Json } },
        { "a queue's cooldown too long for a timer", new KopiClientOptions { Queues = OneQueue(new() { MaxWorkers = 1, FetchCooldown = TooLong }), Workers = Workers(), ArgsSerializer = Json } },
        { "a zero batch", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, FetchBatchMax = 0 } },
        { "a negative soft stop", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, SoftStopTimeout = TimeSpan.FromSeconds(-1) } },
        { "a blank client id", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, ClientId = " " } },
        { "a client id the leader lease cannot store", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, ClientId = new string('c', 128) } },
        { "a zero elect interval", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, ElectInterval = TimeSpan.Zero } },
        { "a lease shorter than two intervals", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, LeaderTtl = TimeSpan.FromSeconds(9) } },
        { "a zero queue retention", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, QueueRetention = TimeSpan.Zero } },
        { "a queue retention under 5 minutes", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, QueueRetention = TimeSpan.FromMinutes(4) } },
        { "a zero scheduler interval", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, SchedulerInterval = TimeSpan.Zero } },
        { "a negative scheduler interval", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, SchedulerInterval = TimeSpan.FromSeconds(-1) } },
        { "ListenNotify on a driver that cannot listen", new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, NotificationMode = NotificationMode.ListenNotify } },
    };

    [Theory]
    [MemberData(nameof(InvalidConfigurations))]
    public async Task An_invalid_configuration_fails_start_and_starts_nothing(string what, KopiClientOptions options)
    {
        var driver = new IdleDriver();
        var client = new KopiClient(driver, options);

        var error = await Assert.ThrowsAsync<KopiQueueConfigurationException>(() => client.StartAsync(Ct));

        Assert.False(string.IsNullOrWhiteSpace(error.Message), what);
        Assert.DoesNotContain("Job kind", error.Message, StringComparison.Ordinal); // not just because of the args type
        await Task.Delay(50, Ct);
        Assert.Equal(0, driver.Fetches);
        Assert.False(client.IsWorking);
    }

    [Fact]
    public async Task Start_names_every_args_type_without_json_metadata_along_with_the_other_problems()
    {
        var driver = new IdleDriver();
        var workers = Workers().Add(new IdleWorker<UnlistedArgs>()).Add(new IdleWorker<RebuildIndexArgs>());
        var client = new KopiClient(driver, new KopiClientOptions { Queues = Queue("a", 0), Workers = workers, ArgsSerializer = Json });

        var error = await Assert.ThrowsAsync<KopiQueueConfigurationException>(() => client.StartAsync(Ct));

        var errors = error.Message.Split(Environment.NewLine);
        Assert.Equal(3, errors.Length); // NoopArgs is in the context
        Assert.StartsWith("Job kind 'rebuild_index': ", errors[0], StringComparison.Ordinal);
        Assert.Contains("[JsonSerializable(typeof(RebuildIndexArgs))]", errors[0], StringComparison.Ordinal);
        Assert.StartsWith("Job kind 'unlisted': ", errors[1], StringComparison.Ordinal);
        Assert.Contains("[JsonSerializable(typeof(UnlistedArgs))]", errors[1], StringComparison.Ordinal);
        Assert.Contains("MaxWorkers", errors[2], StringComparison.Ordinal);
        Assert.Equal(0, driver.Fetches);
    }

    [Fact]
    public void Without_a_serializer_start_asks_for_a_context_where_reflection_is_disabled()
    {
        var options = new KopiClientOptions { Queues = TwoQueues(), Workers = Workers() };

        var error = Assert.Single(KopiClient.ConfigurationErrors(options));

        Assert.StartsWith("Job kind 'lifecycle_noop': ", error, StringComparison.Ordinal);
        Assert.Contains("KopiClientOptions.ArgsSerializer", error, StringComparison.Ordinal);
    }

    [Fact]
    public void An_args_type_that_system_text_json_rejects_is_a_configuration_error()
    {
        var json = new SystemTextJsonArgsSerializer(new System.Text.Json.JsonSerializerOptions { TypeInfoResolver = new RejectingResolver() });

        var error = Assert.Single(KopiClient.ConfigurationErrors(new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = json }));

        Assert.Contains(typeof(NoopArgs).FullName!, error, StringComparison.Ordinal);
        Assert.Contains("two members have one name", error, StringComparison.Ordinal);
    }

    [Fact]
    public void Another_serializer_and_an_insert_only_client_are_not_checked()
    {
        Assert.Empty(KopiClient.ConfigurationErrors(new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = new OtherSerializer() }));
        Assert.Empty(KopiClient.ConfigurationErrors(new KopiClientOptions()));
    }

    [Fact]
    public void A_queue_uses_its_own_fetch_settings_and_otherwise_the_clients()
    {
        var options = new KopiClientOptions { FetchPollInterval = TimeSpan.FromSeconds(7), FetchCooldown = TimeSpan.FromSeconds(3) };

        (TimeSpan, TimeSpan) Times(TimeSpan? poll, TimeSpan? cooldown) =>
            KopiClient.FetchTimes(options, new QueueOptions { MaxWorkers = 1, FetchPollInterval = poll, FetchCooldown = cooldown });

        Assert.Equal((TimeSpan.FromSeconds(7), TimeSpan.FromSeconds(3)), Times(null, null));
        Assert.Equal((TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(3)), Times(TimeSpan.FromMinutes(1), null));
        Assert.Equal((TimeSpan.FromSeconds(7), TimeSpan.Zero), Times(null, TimeSpan.Zero)); // zero is a value, not "not set"
    }

    [Fact]
    public void Each_queues_invalid_fetch_settings_are_listed_with_its_name_and_the_limits_are_valid()
    {
        var errors = KopiClient.ConfigurationErrors(new KopiClientOptions
        {
            Queues = OneQueue(new() { MaxWorkers = 1, FetchPollInterval = TimeSpan.Zero, FetchCooldown = TooLong }),
            Workers = Workers(),
            ArgsSerializer = Json,
        });

        Assert.Equal(
            [
                "Queue 'a': FetchPollInterval must be positive, and at most 49 days, or null for the client's.",
                "Queue 'a': FetchCooldown must not be negative, and at most 49 days, or null for the client's.",
            ],
            errors);
        foreach (var (poll, cooldown) in new[] { (TimeSpan.FromTicks(1), TimeSpan.Zero), (KopiClient.MaxTimerWait, KopiClient.MaxTimerWait) })
        {
            Assert.Empty(KopiClient.ConfigurationErrors(new KopiClientOptions
            {
                Queues = OneQueue(new() { MaxWorkers = 1, FetchPollInterval = poll, FetchCooldown = cooldown }),
                Workers = Workers(),
                ArgsSerializer = Json,
                FetchPollInterval = poll,
                FetchCooldown = cooldown,
            }));
        }
    }

    [Fact]
    public async Task The_longest_fetch_settings_are_waits_that_a_timer_accepts()
    {
        using var cancelled = new CancellationTokenSource();
        var wait = new Execution.WakeSignal().WaitAsync(KopiClient.MaxTimerWait, TimeProvider.System, cancelled.Token);
        var delay = Task.Delay(KopiClient.MaxTimerWait, TimeProvider.System, cancelled.Token);

        Assert.False(wait.IsCompleted); // a wait that is too long fails at once
        Assert.False(delay.IsCompleted);
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => delay);
    }

    /// <summary>Each time with a limit, its limit in days, and its rule. The numbers are repeated here on purpose (#202).</summary>
    private static readonly (string Setting, int Days, string Rule)[] Limits =
    [
        (nameof(KopiClientOptions.JobTimeout), 49, "must be positive, and at most 49 days, or infinite"),
        (nameof(KopiClientOptions.SoftStopTimeout), 49, "must not be negative, and at most 49 days, or null for no timeout"),
        (nameof(KopiClientOptions.HardStopGrace), 49, "must not be negative, and at most 49 days"),
        (nameof(KopiClientOptions.SchedulerInterval), 45, "must be positive, and at most 45 days"),
        (nameof(KopiClientOptions.ElectInterval), 37, "must be positive, and at most 37 days"),
        (nameof(KopiClientOptions.LeaderTtl), 74, "must be at least twice ElectInterval, and at most 74 days"),
    ];

    public static TheoryData<string, TimeSpan> LongestTimes()
    {
        var data = new TheoryData<string, TimeSpan>();
        foreach (var (setting, days, _) in Limits)
        {
            data.Add(setting, TimeSpan.FromDays(days));
        }

        return data;
    }

    public static TheoryData<string, TimeSpan, string> TooLongTimes()
    {
        var data = new TheoryData<string, TimeSpan, string>();
        foreach (var (setting, days, rule) in Limits)
        {
            data.Add(setting, TimeSpan.FromDays(days) + TimeSpan.FromMilliseconds(1), $"KopiClientOptions.{setting} {rule}.");
            data.Add(setting, TimeSpan.MaxValue, $"KopiClientOptions.{setting} {rule}.");
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(LongestTimes))]
    public async Task A_client_starts_and_stops_with_each_time_at_its_limit(string setting, TimeSpan limit)
    {
        var client = new KopiClient(new IdleDriver(), WithTime(setting, limit));

        await client.StartAsync(Ct);
        Assert.True(client.IsWorking);
        await client.StopAsync(Ct);
    }

    [Theory]
    [MemberData(nameof(TooLongTimes))]
    public async Task A_time_over_its_limit_fails_start_with_only_its_own_error(string setting, TimeSpan tooLong, string expected)
    {
        var driver = new IdleDriver();
        var client = new KopiClient(driver, WithTime(setting, tooLong));

        var error = await Assert.ThrowsAsync<KopiQueueConfigurationException>(() => client.StartAsync(Ct));

        Assert.Equal(expected, error.Message);
        Assert.Equal(0, driver.Fetches);
        Assert.False(client.IsWorking);
    }

    [Fact]
    public void The_lease_is_compared_with_the_elect_interval_only_when_neither_is_too_long()
    {
        const string interval = "KopiClientOptions.ElectInterval must be positive, and at most 37 days.";
        const string lease = "KopiClientOptions.LeaderTtl must be at least twice ElectInterval, and at most 74 days.";
        static List<string> Errors(TimeSpan elect, TimeSpan ttl) =>
            KopiClient.ConfigurationErrors(new KopiClientOptions { ElectInterval = elect, LeaderTtl = ttl });

        var (longest, longestLease) = (TimeSpan.FromDays(37), TimeSpan.FromDays(74));
        Assert.Empty(Errors(longest, longestLease));
        Assert.Equal([lease], Errors(longest, longestLease - TimeSpan.FromTicks(1)));
        Assert.Equal([lease], Errors(TimeSpan.FromSeconds(5), TimeSpan.MinValue));
        Assert.Equal([interval], Errors(TimeSpan.MaxValue, TimeSpan.FromSeconds(15)));
        Assert.Equal([interval], Errors(TimeSpan.MinValue, TimeSpan.FromSeconds(15)));
        Assert.Equal([interval, lease], Errors(TimeSpan.MaxValue, TimeSpan.MaxValue));
    }

    [Fact]
    public void An_infinite_job_timeout_and_no_soft_stop_timeout_are_still_valid() =>
        Assert.Empty(KopiClient.ConfigurationErrors(new KopiClientOptions { JobTimeout = Timeout.InfiniteTimeSpan, SoftStopTimeout = null }));

    [Fact]
    public async Task The_longest_times_are_waits_that_a_timer_accepts_after_jitter_and_the_step_down_margin()
    {
        TimeSpan[] waits =
        [
            KopiClient.MaxTimerWait,
            KopiClient.MaxSchedulerInterval * 1.1,
            KopiClient.MaxElectInterval * 1.1,
            KopiClient.MaxLeaderTtl - (KopiClient.MaxLeaderTtl / 3),
        ];
        foreach (var wait in waits)
        {
            using var cancelled = new CancellationTokenSource();
            using var timer = new CancellationTokenSource(wait, TimeProvider.System); // throws if it is too long
            var delay = Task.Delay(wait, TimeProvider.System, cancelled.Token);

            Assert.False(delay.IsCompleted);
            await cancelled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => delay);
        }
    }

    public static TheoryData<string> Durations() =>
    [
        nameof(KopiClientOptions.RescueStuckJobsAfter),
        nameof(KopiClientOptions.QueueRetention),
        nameof(KopiClientOptions.CompletedJobRetention),
        nameof(KopiClientOptions.CancelledJobRetention),
        nameof(KopiClientOptions.DiscardedJobRetention),
    ];

    /// <summary>The longest retention or rescue time the driver states (#204).</summary>
    private static readonly TimeSpan DriverLimit = TimeSpan.FromDays(10);

    [Theory]
    [MemberData(nameof(Durations))]
    public async Task A_client_starts_with_a_retention_or_rescue_time_at_the_drivers_limit(string setting)
    {
        var client = new KopiClient(Limited(DriverLimit), WithDuration(setting, DriverLimit));

        await client.StartAsync(Ct);
        Assert.True(client.IsWorking);
        await client.StopAsync(Ct);
    }

    [Theory]
    [MemberData(nameof(Durations))]
    public async Task A_retention_or_rescue_time_over_the_drivers_limit_fails_start_with_its_own_error(string setting)
    {
        foreach (var tooLong in new[] { DriverLimit + TimeSpan.FromTicks(1), TimeSpan.MaxValue })
        {
            var driver = Limited(DriverLimit);
            var client = new KopiClient(driver, WithDuration(setting, tooLong));

            var error = await Assert.ThrowsAsync<KopiQueueConfigurationException>(() => client.StartAsync(Ct));

            Assert.Equal($"KopiClientOptions.{setting} must be at most 10 days with this database.", error.Message);
            Assert.Equal(0, driver.Fetches);
            Assert.False(client.IsWorking);
        }
    }

    [Fact]
    public async Task Each_retention_or_rescue_time_over_the_limit_has_its_own_error()
    {
        var tooLong = DriverLimit + TimeSpan.FromDays(1);
        var options = new KopiClientOptions
        {
            Queues = TwoQueues(),
            Workers = Workers(),
            ArgsSerializer = Json,
            RescueStuckJobsAfter = tooLong,
            QueueRetention = tooLong,
            CompletedJobRetention = tooLong,
            CancelledJobRetention = tooLong,
            DiscardedJobRetention = tooLong,
        };

        var error = await Assert.ThrowsAsync<KopiQueueConfigurationException>(() => new KopiClient(Limited(DriverLimit), options).StartAsync(Ct));

        Assert.Equal(5, error.Message.Split(Environment.NewLine).Length);
    }

    [Theory]
    [MemberData(nameof(Durations))]
    public async Task A_driver_without_a_limit_takes_any_retention_or_rescue_time(string setting)
    {
        var client = new KopiClient(new IdleDriver(), WithDuration(setting, TimeSpan.MaxValue));

        await client.StartAsync(Ct);
        await client.StopAsync(Ct);
    }

    /// <summary>
    /// The limit needs the driver, so only a client that starts working jobs checks it. The checks without the driver, which
    /// a hosted app also runs before it has one, don't (#204).
    /// </summary>
    [Fact]
    public void Only_starting_to_work_checks_the_drivers_limit()
    {
        var options = new KopiClientOptions { CompletedJobRetention = TimeSpan.MaxValue, RescueStuckJobsAfter = TimeSpan.MaxValue };

        _ = new KopiClient(Limited(DriverLimit), options);

        Assert.Empty(KopiClient.ConfigurationErrors(options));
    }

    [Fact]
    public async Task Poll_only_never_asks_the_driver_for_a_listener()
    {
        var driver = new IdleDriver();
        var client = new KopiClient(driver, new KopiClientOptions { Queues = TwoQueues(), Workers = Workers(), ArgsSerializer = Json, NotificationMode = NotificationMode.PollOnly });

        await client.StartAsync(Ct);
        await client.StopAsync(Ct);

        Assert.Equal(0, driver.ListenerRequests);
    }

    private static KopiClientOptions Working(TestLog? log = null, TimeProvider? time = null) => new()
    {
        Queues = TwoQueues(),
        Workers = Workers(), ArgsSerializer = Json,
        FetchPollInterval = TimeSpan.FromMilliseconds(20),
        LoggerFactory = log,
        TimeProvider = time,
    };

    /// <summary>A client that works jobs, with one time set. An elect interval gets the longest lease, so only its own limit matters.</summary>
    private static KopiClientOptions WithTime(string setting, TimeSpan value)
    {
        var defaults = new KopiClientOptions();
        TimeSpan Time(string name, TimeSpan otherwise) => name == setting ? value : otherwise;
        return new KopiClientOptions
        {
            Queues = TwoQueues(),
            Workers = Workers(),
            ArgsSerializer = Json,
            JobTimeout = Time(nameof(KopiClientOptions.JobTimeout), defaults.JobTimeout),
            SoftStopTimeout = setting == nameof(KopiClientOptions.SoftStopTimeout) ? value : null,
            HardStopGrace = Time(nameof(KopiClientOptions.HardStopGrace), defaults.HardStopGrace),
            SchedulerInterval = Time(nameof(KopiClientOptions.SchedulerInterval), defaults.SchedulerInterval),
            ElectInterval = Time(nameof(KopiClientOptions.ElectInterval), defaults.ElectInterval),
            LeaderTtl = setting == nameof(KopiClientOptions.ElectInterval)
                ? TimeSpan.FromDays(74)
                : Time(nameof(KopiClientOptions.LeaderTtl), defaults.LeaderTtl),
        };
    }

    private static IdleDriver Limited(TimeSpan limit) =>
        new() { Capabilities = new() { ListenNotify = false, BulkCopy = false, MaxDuration = limit } };

    /// <summary>A client that works jobs, with one retention or rescue time set.</summary>
    private static KopiClientOptions WithDuration(string setting, TimeSpan value)
    {
        TimeSpan? Duration(string name) => name == setting ? value : null;
        return new KopiClientOptions
        {
            Queues = TwoQueues(),
            Workers = Workers(),
            ArgsSerializer = Json,
            RescueStuckJobsAfter = Duration(nameof(KopiClientOptions.RescueStuckJobsAfter)),
            QueueRetention = Duration(nameof(KopiClientOptions.QueueRetention)),
            CompletedJobRetention = Duration(nameof(KopiClientOptions.CompletedJobRetention)),
            CancelledJobRetention = Duration(nameof(KopiClientOptions.CancelledJobRetention)),
            DiscardedJobRetention = Duration(nameof(KopiClientOptions.DiscardedJobRetention)),
        };
    }

    private static Dictionary<string, QueueOptions> TwoQueues() =>
        new() { ["a"] = new() { MaxWorkers = 2 }, ["b"] = new() { MaxWorkers = 1 } };

    private static readonly TimeSpan TooLong = KopiClient.MaxTimerWait + TimeSpan.FromTicks(1);

    private static Dictionary<string, QueueOptions> OneQueue(QueueOptions options) => new() { ["a"] = options };

    private static Dictionary<string, QueueOptions> Queue(string name, int maxWorkers) => new() { [name] = new() { MaxWorkers = maxWorkers } };

    private static WorkerRegistry Workers() => new WorkerRegistry().Add(new NoopWorker());

    private static async Task Until(Func<bool> condition)
    {
        var limit = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < limit, "The condition was not met within 10 s.");
            await Task.Delay(10, Ct);
        }
    }

    [JobKind("lifecycle_noop")]
    internal sealed record NoopArgs : IJobArgs;

    internal sealed class NoopWorker : Worker<NoopArgs>
    {
        public override Task WorkAsync(Job<NoopArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class IdleWorker<TArgs> : Worker<TArgs>
        where TArgs : IJobArgs
    {
        public override Task WorkAsync(Job<TArgs> job, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class RejectingResolver : IJsonTypeInfoResolver
    {
        public JsonTypeInfo GetTypeInfo(Type type, System.Text.Json.JsonSerializerOptions options) =>
            throw new InvalidOperationException("two members have one name");
    }

    private sealed class OtherSerializer : IJobArgsSerializer
    {
        public string Serialize(IJobArgs args, Type argsType) => throw new NotSupportedException();

        public IJobArgs Deserialize(string json, Type argsType) => throw new NotSupportedException();
    }

    /// <summary>Holds an <see cref="IdleDriver"/>'s fetches.</summary>
    internal sealed class FetchHold
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Completes when a fetch waits.</summary>
        public Task Entered => _entered.Task;

        public void Release() => _released.TrySetResult();

        public Task WaitAsync()
        {
            _entered.TrySetResult();
            return _released.Task;
        }
    }

    /// <summary>A database with no jobs and, by default, no listener.</summary>
    internal sealed class IdleDriver : IKopiDriver, IKopiExecutor
    {
        private int _fetches;
        private int _listenerRequests;
        private int _resignations;
        private volatile Exception? _failure;
        private volatile FetchHold? _hold;

        /// <summary>What fetches and queue reads throw, for <c>HealthCheckTests</c>. Default: nothing.</summary>
        public Exception? Failure
        {
            get => _failure;
            set => _failure = value;
        }

        /// <summary>The listener. Default: none, so clients only poll.</summary>
        public IKopiListener? Listener { get; init; }

        /// <summary>Whether queue reads wait for their cancellation, and then fail with another error, as SqlClient's can.</summary>
        public bool QueueGetHangs { get; init; }

        /// <summary>The last queue read.</summary>
        public string? LastQueueGet { get; private set; }

        public int Fetches => Volatile.Read(ref _fetches);

        /// <summary>Whether a fetch ran inside some activity.</summary>
        public bool FetchedInActivity { get; private set; }

        public int ListenerRequests => Volatile.Read(ref _listenerRequests);

        public System.Collections.Concurrent.ConcurrentDictionary<string, byte> QueueSet { get; } = new();

        public IEnumerable<string> Queues => QueueSet.Keys;

        public DriverCapabilities Capabilities { get; init; } = new() { ListenNotify = false, BulkCopy = false };

        public IKopiExecutor GetExecutor() => this;

        public IKopiExecutor GetExecutor(DbTransaction transaction) => throw new NotSupportedException();

        /// <summary>The migrator, for migrate-on-startup. Default: none, so asking for it throws.</summary>
        public KopiQueue.Migrations.KopiMigrator? Migrator { get; init; }

        public KopiQueue.Migrations.KopiMigrator CreateMigrator(Microsoft.Extensions.Logging.ILoggerFactory? loggerFactory = null) =>
            Migrator ?? throw new NotSupportedException();

        public IKopiListener? CreateListener()
        {
            Interlocked.Increment(ref _listenerRequests);
            return Listener;
        }

        /// <summary>Makes every fetch wait until the hold is released.</summary>
        public FetchHold HoldFetches() => _hold = new FetchHold();

        public async Task<IReadOnlyList<JobRow>> JobGetAvailableAsync(JobGetAvailableParams parameters, CancellationToken cancellationToken)
        {
            FetchedInActivity |= System.Diagnostics.Activity.Current is not null;
            Interlocked.Increment(ref _fetches);
            QueueSet.TryAdd(parameters.Queue, 0);
            if (_hold is { } hold)
            {
                await hold.WaitAsync();
            }

            return Failure is { } failure ? throw failure : [];
        }

        /// <summary>Whether the client wins the leader lease. Default: no.</summary>
        public bool Elects { get; init; }

        /// <summary>How often the client resigned.</summary>
        public int Resignations => Volatile.Read(ref _resignations);

        public Task<bool> LeaderAttemptElectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => Task.FromResult(Elects);

        public Task<bool> LeaderAttemptReelectAsync(LeaderElectParams parameters, CancellationToken cancellationToken) => Task.FromResult(Elects);

        public Task<bool> LeaderResignAsync(string leaderId, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _resignations);
            return Task.FromResult(Elects);
        }

        public Task<IReadOnlyList<QueueRow>> QueueCreateOrSetUpdatedAtManyAsync(IReadOnlyList<string> names, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<QueueRow>>([]);

        public async Task<QueueRow?> QueueGetAsync(string name, CancellationToken cancellationToken)
        {
            LastQueueGet = name;
            if (QueueGetHangs)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                throw new InvalidOperationException("Operation cancelled by user.");
            }

            return Failure is { } failure ? throw failure : null;
        }

        public Task<IReadOnlyList<QueueRow>> QueueListAsync(QueueListQuery query, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<QueueRow>>([]);

        public Task<bool> QueuePauseAsync(string name, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<bool> QueueResumeAsync(string name, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<QueueRow?> QueueUpdateAsync(QueueUpdateParams parameters, CancellationToken cancellationToken) => Task.FromResult<QueueRow?>(null);

        public Task<IReadOnlyList<string>> QueueDeleteExpiredAsync(QueueDeleteExpiredParams parameters, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        /// <summary>The parameters of the last scheduler batch.</summary>
        public JobScheduleParams? LastSchedule { get; private set; }

        public Task<IReadOnlyList<JobScheduleResult>> JobScheduleAsync(JobScheduleParams parameters, CancellationToken cancellationToken)
        {
            LastSchedule = parameters;
            return Task.FromResult<IReadOnlyList<JobScheduleResult>>([new JobScheduleResult(1, "default", JobState.Available)]);
        }

        public Task<JobListStuckResult> JobListStuckAsync(JobListStuckParams parameters, CancellationToken cancellationToken) =>
            Task.FromResult(new JobListStuckResult(DateTimeOffset.UtcNow, []));

        public Task<IReadOnlyList<JobRow>> JobRescueManyAsync(IReadOnlyList<JobRescueParams> jobs, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<JobRow>>([]);

        /// <summary>The job cleaner's last call, for <c>JobCleanerTests</c>.</summary>
        public JobDeleteFinalizedParams? LastDeleteFinalized { get; private set; }

        /// <summary>The IDs the job cleaner's call "deletes". Default: none.</summary>
        public IReadOnlyList<long> DeletedFinalized { get; init; } = [];

        public Task<IReadOnlyList<long>> JobDeleteFinalizedAsync(JobDeleteFinalizedParams parameters, CancellationToken cancellationToken)
        {
            LastDeleteFinalized = parameters;
            return Task.FromResult(DeletedFinalized);
        }

        public Task<IReadOnlyList<JobRow>> JobListAsync(JobListQuery query, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobDeleteResult?> JobDeleteAsync(long id, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<JobRow>> JobDeleteManyAsync(JobDeleteManyQuery query, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobStartAsync(JobStartParams parameters, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobRetryAsync(long id, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobCancelAsync(long id, CancellationToken cancellationToken) =>
            Task.FromResult<JobRow?>(null);

        public Task<IReadOnlyList<long>> JobListCancelAttemptedAsync(IReadOnlyList<long> ids, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<long>>([]);

        public Task<IReadOnlyList<JobRow>> JobSetStateIfRunningManyAsync(IReadOnlyList<JobSetStateParams> jobs, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<JobRow>>([]);

        public Task<IReadOnlyList<JobInsertResult>> JobInsertManyAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<long> JobInsertFastAsync(IReadOnlyList<JobInsertParams> jobs, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<JobRow?> JobGetByIdAsync(long id, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}

[JsonSerializable(typeof(KopiClientLifecycleTests.NoopArgs))]
internal sealed partial class LifecycleJsonContext : JsonSerializerContext;

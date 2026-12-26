using System.Diagnostics;
using System.Globalization;
using KopiQueue.Drivers;
using KopiQueue.Execution;
using KopiQueue.Serialization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KopiQueue;

/// <summary>Working jobs: starting and stopping the client.</summary>
public sealed partial class KopiClient
{
    private const int MaxQueueWorkers = 10_000;

    /// <summary>
    /// The longest time that a timer uses as it is: the fetch poll interval and cooldown, the job timeout, and the two stop
    /// times. .NET timers cannot wait longer than about 49.7 days, and throw if asked to. The limits are whole days (#202).
    /// </summary>
    internal static readonly TimeSpan MaxTimerWait = TimeSpan.FromDays(49);

    /// <summary>The longest scheduler interval: with 10% jitter, its wait is at most 49.5 days.</summary>
    internal static readonly TimeSpan MaxSchedulerInterval = TimeSpan.FromDays(45);

    /// <summary>
    /// The longest lease. A leader that is woken while it is being elected renews at once, and that renewal's timer can be
    /// almost two-thirds of the lease (at most 49.33 days).
    /// </summary>
    internal static readonly TimeSpan MaxLeaderTtl = TimeSpan.FromDays(74);

    /// <summary>The longest elect interval: the lease must be at least twice as long.</summary>
    internal static readonly TimeSpan MaxElectInterval = TimeSpan.FromDays(37);

    private const string FetchPollIntervalRule = "must be positive, and at most 49 days";
    private const string FetchCooldownRule = "must not be negative, and at most 49 days";

    /// <summary>The longest client ID the leader lease stores (<c>river_leader.leader_id</c>).</summary>
    private const int MaxClientIdLength = 127;

    private readonly Lock _lifecycle = new();
    private Running? _running;

    /// <summary>The shortest <see cref="KopiClientOptions.QueueRetention"/>: several of the queue maintainer's refreshes.</summary>
    private static readonly TimeSpan MinQueueRetention = TimeSpan.FromMinutes(5);
    private Task? _stopping;
    private bool _started;

    /// <summary>The working client's queue maintainer, or <c>null</c> before it starts working.</summary>
    private QueueMaintainer? QueueMaintainer
    {
        get
        {
            lock (_lifecycle)
            {
                return _running?.Queues;
            }
        }
    }

    /// <summary>Whether the client is working jobs: started, and not yet stopped.</summary>
    public bool IsWorking
    {
        get
        {
            lock (_lifecycle)
            {
                return _running is not null && _stopping is null;
            }
        }
    }

    private bool IsInsertOnly =>
        (_options.Queues is null || _options.Queues.Count == 0) && (_options.Workers is null || _options.Workers.Kinds.Count == 0);

    /// <summary>What the client, its producers and its notifier are doing, for the health checks (FR-OBS-05). Uses no connection.</summary>
    internal ClientHealth GetHealth()
    {
        // All of it under the lock: StopAsync takes it to start stopping, so a stop can't make a producer look as if it had ended by itself.
        lock (_lifecycle)
        {
            var state = this switch
            {
                { IsInsertOnly: true } => ClientState.InsertOnly,
                { _running: null } => ClientState.NotStarted,
                { _stopping: null } => ClientState.Working,
                { _stopping.IsCompleted: false } => ClientState.Stopping,
                _ => ClientState.Stopped,
            };
            return state == ClientState.Working
                ? new ClientHealth(state, [.. _running!.Producers.Select(p => p.GetHealth())], _running.Notifier?.Health, _running.Completer.GetHealth())
                : new ClientHealth(state, [], Notifier: null);
        }
    }

    /// <summary>Reads from KopiQueue's tables, for the health checks (FR-OBS-05). Throws when the database cannot be read.</summary>
    internal Task PingAsync(CancellationToken cancellationToken) =>
        // "*" is not a valid queue name, so there is no such row, and no one's open transaction can have it locked.
        _driver.GetExecutor().QueueGetAsync("*", cancellationToken);

    /// <summary>
    /// Starts working the configured <see cref="KopiClientOptions.Queues"/>: one producer per queue, the executor, the
    /// completer and, unless <see cref="KopiClientOptions.NotificationMode"/> says otherwise, the notifier. An insert-only
    /// client (no queues and no workers) has nothing to start, and stays without connections or background work.
    /// </summary>
    /// <remarks>
    /// The configuration is checked first, and nothing starts if it is wrong. A client starts once; after
    /// <see cref="StopAsync"/>, create a new one.
    /// </remarks>
    /// <param name="cancellationToken">Cancels starting.</param>
    /// <exception cref="KopiQueueConfigurationException">The queues, workers or options are not valid together.</exception>
    /// <exception cref="InvalidOperationException">The client was already started.</exception>
    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        lock (_lifecycle)
        {
            if (_started)
            {
                throw new InvalidOperationException("The client was already started; a stopped client cannot be started again.");
            }

            _started = true;
        }

        var queues = _options.Queues ?? new Dictionary<string, QueueOptions>();
        if (IsInsertOnly)
        {
            return; // FR-INS-08
        }

        // The background loops inherit the current activity: without this, every job and periodic insert would join the
        // trace that happened to start the client. The caller's own is not affected.
        Activity.Current = null;

        var running = Build(queues);
        try
        {
            if (running.Notifier is { } notifier)
            {
                await notifier.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            await running.Elector.StartAsync(cancellationToken).ConfigureAwait(false);
            await running.Queues.StartAsync(cancellationToken).ConfigureAwait(false); // paused queues pause before the first fetch
            await running.Completer.StartAsync(cancellationToken).ConfigureAwait(false);
            foreach (var producer in running.Producers)
            {
                await producer.StartAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
            await running.CloseAsync(StopStepsFor(running)).ConfigureAwait(false); // what fails here is only logged
            throw;
        }

        running.Observation = _metrics.Observe(
            () => running.Elector.IsLeader,
            () => running.Producers.Select(p => (p.Queue, p.RunningCount)),
            () => (running.Completer.Pending, running.Completer.OldestPendingAge));
        lock (_lifecycle)
        {
            _running = running;
        }

        if (running.Logger.IsEnabled(LogLevel.Information))
        {
            var names = string.Join(", ", running.Producers.Select(p => p.Queue));
            LogStarted(running.Logger, ClientId, names, running.Notifier is not null);
        }
    }

    /// <summary>
    /// Stops working jobs: stops fetching, then waits for the running jobs (soft stop). When
    /// <paramref name="cancellationToken"/> fires, or <see cref="KopiClientOptions.SoftStopTimeout"/> passes, it cancels
    /// the running jobs' tokens (hard stop) and waits at most <see cref="KopiClientOptions.HardStopGrace"/> for them,
    /// once for all the queues.
    /// Then it writes the pending outcomes, again within the grace period, resigns leadership if it leads,
    /// and closes the notifier. Jobs still running after that stay <c>running</c> in the database and are rescued later
    /// (at-least-once).
    /// </summary>
    /// <remarks>
    /// <para>
    /// If one of these steps fails, the error is logged and the later steps still run. Then it throws the error, or an
    /// <see cref="AggregateException"/> if several steps failed. For example, a worker's callback on its cancellation token
    /// may throw when the running jobs are cancelled. The client has stopped, but some outcomes may not have been stored.
    /// </para>
    /// <para>
    /// Calling it again returns the same result, including any error, without stopping again. On a client that never
    /// started, it does nothing. Inserting still works afterwards.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">Ends the soft stop; for a hosted client, the host's shutdown token.</param>
    /// <exception cref="AggregateException">
    /// Several steps failed, or cancellation callbacks threw during the hard stop. If one step failed in another way, its
    /// own error is thrown.
    /// </exception>
    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        lock (_lifecycle)
        {
            if (_running is null)
            {
                return Task.CompletedTask;
            }

            return _stopping ??= StopCoreAsync(_running, cancellationToken);
        }
    }

    private static string DefaultClientId()
    {
        // The leader lease takes at most 127 characters; host names can be longer.
        var machine = Environment.MachineName;
        machine = machine.Length > 100 ? machine[..100] : machine;
        return string.Create(CultureInfo.InvariantCulture, $"{machine}-{Environment.ProcessId}-{Random.Shared.Next(0x1000000):x6}");
    }

    private async Task StopCoreAsync(Running running, CancellationToken cancellationToken)
    {
        // Every step runs even if an earlier one fails, each with its own time limit; the errors are thrown at the end.
        var steps = StopStepsFor(running);
        steps.Try(
            () =>
            {
                if (running.Logger.IsEnabled(LogLevel.Information))
                {
                    var count = running.Producers.Sum(p => p.RunningCount);
                    LogStopping(running.Logger, ClientId, count);
                }
            },
            "log that it is stopping");

        using var soft = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (_options.SoftStopTimeout is { } timeout && !steps.Try(() => soft.CancelAfter(timeout), "start the soft stop timeout"))
        {
            await soft.CancelAsync().ConfigureAwait(false); // without its timeout, the soft stop could wait forever
        }

        // 1. Stop fetching and unsubscribe; a fetch in progress still starts its jobs.
        await Task.WhenAll(running.Producers.Select(p => steps.TryAsync(p.StopFetchingAsync, "stop fetching"))).ConfigureAwait(false);
        await steps.TryAsync(() => running.Queues.StopAsync(CancellationToken.None), "stop the queue maintainer").ConfigureAwait(false);

        // 2-3. Soft stop, then hard stop, which also follows if waiting fails: jobs may still need the completer.
        var finished = await Task.WhenAll(running.Producers.Select(
            p => steps.TryWithinAsync(() => p.WaitForRunningAsync(soft.Token), soft.Token, "wait for the running jobs"))).ConfigureAwait(false);
        if (finished.Contains(false))
        {
            await Task.WhenAll(running.Producers.Select(p => steps.TryAsync(p.HardStopAsync, "hard stop"))).ConfigureAwait(false);
        }

        // 4. Write what is pending, interrupted jobs included, within the grace period.
        using (var flush = steps.StartLimit(_options.HardStopGrace, _timeProvider, "start the time limit for storing outcomes"))
        {
            await steps.TryAsync(() => running.Completer.StopAsync(flush.Token), "store the pending outcomes").ConfigureAwait(false);
        }

        // 5. Resign leadership, so another client takes over at once, within the grace period.
        using (var resign = steps.StartLimit(_options.HardStopGrace, _timeProvider, "start the time limit for resigning"))
        {
            await steps.TryAsync(() => running.Elector.StopAsync(resign.Token), "stop electing and resign").ConfigureAwait(false);
        }

        // 6. Close the notifier, then end the event subscriptions: every stored outcome has been published.
        await running.CloseAsync(steps).ConfigureAwait(false);
        steps.Try(Events.Close, "end the event subscriptions");
        steps.Try(() => LogStopped(running.Logger, ClientId), "log that it stopped");
        steps.Try(() => running.Observation?.Dispose(), "end the metrics"); // the active workers and leadership are reported until here
        steps.ThrowIfFailed();
    }

    /// <summary>Logs each step that fails.</summary>
    private StopSteps StopStepsFor(Running running) => new((e, step) => LogStopStepFailed(running.Logger, e, ClientId, step));

    /// <summary>
    /// Everything wrong with <paramref name="options"/> on its own, without the driver (FR-DEF-06): queues and workers
    /// configured together, queue names and concurrency, the workers and their args types, and the times. Empty when it is
    /// valid. An insert-only configuration (no queues and no workers) only has its times checked.
    /// </summary>
    internal static List<string> ConfigurationErrors(KopiClientOptions options)
    {
        var errors = new List<string>();
        var queues = options.Queues ?? new Dictionary<string, QueueOptions>();
        var workers = options.Workers;
        var hasWorkers = workers is not null && workers.Kinds.Count > 0;
        if (queues.Count > 0 || hasWorkers)
        {
            if (queues.Count == 0)
            {
                errors.Add("Workers are registered but no queues are configured; set KopiClientOptions.Queues.");
            }

            if (workers is null)
            {
                errors.Add("Queues are configured but no workers are registered; set KopiClientOptions.Workers.");
            }
            else
            {
                try
                {
                    workers.ValidateForWork();
                }
                catch (KopiQueueConfigurationException e)
                {
                    errors.Add(e.Message);
                }

                // Every job of such a type would fail when its args are read. Other serialisers cannot be asked.
                if ((options.ArgsSerializer ?? SystemTextJsonArgsSerializer.Default) is SystemTextJsonArgsSerializer json)
                {
                    foreach (var kind in workers.Kinds.Order(StringComparer.Ordinal))
                    {
                        if (workers.TryGet(kind, out var worker) && json.TypeError(worker.ArgsType) is { } typeError)
                        {
                            errors.Add($"Job kind '{kind}': {typeError}");
                        }
                    }
                }
            }

            foreach (var (name, queue) in queues)
            {
                if (JobValidation.QueueError(name) is { } error)
                {
                    errors.Add($"Queue '{name}': {error}");
                }

                if (queue is null || queue.MaxWorkers is < 1 or > MaxQueueWorkers)
                {
                    errors.Add(
                        $"Queue '{name}': MaxWorkers must be between 1 and {MaxQueueWorkers}, not {queue?.MaxWorkers.ToString(CultureInfo.InvariantCulture) ?? "missing"}.");
                }

                if (queue is { FetchPollInterval: { } poll } && !IsValidFetchPollInterval(poll))
                {
                    errors.Add($"Queue '{name}': FetchPollInterval {FetchPollIntervalRule}, or null for the client's.");
                }

                if (queue is { FetchCooldown: { } cooldown } && !IsValidFetchCooldown(cooldown))
                {
                    errors.Add($"Queue '{name}': FetchCooldown {FetchCooldownRule}, or null for the client's.");
                }
            }
        }

        Check(
            (options.JobTimeout > TimeSpan.Zero && options.JobTimeout <= MaxTimerWait) || options.JobTimeout == Timeout.InfiniteTimeSpan,
            nameof(KopiClientOptions.JobTimeout),
            "must be positive, and at most 49 days, or infinite");
        Check(IsValidFetchPollInterval(options.FetchPollInterval), nameof(KopiClientOptions.FetchPollInterval), FetchPollIntervalRule);
        Check(IsValidFetchCooldown(options.FetchCooldown), nameof(KopiClientOptions.FetchCooldown), FetchCooldownRule);
        Check(options.FetchBatchMax >= 1, nameof(KopiClientOptions.FetchBatchMax), "must be at least 1");
        Check(
            options.SoftStopTimeout is null || (options.SoftStopTimeout >= TimeSpan.Zero && options.SoftStopTimeout <= MaxTimerWait),
            nameof(KopiClientOptions.SoftStopTimeout),
            "must not be negative, and at most 49 days, or null for no timeout");
        Check(
            options.HardStopGrace >= TimeSpan.Zero && options.HardStopGrace <= MaxTimerWait,
            nameof(KopiClientOptions.HardStopGrace),
            "must not be negative, and at most 49 days");
        Check(options.ClientId is null || !string.IsNullOrWhiteSpace(options.ClientId), nameof(KopiClientOptions.ClientId), "must not be empty");
        Check(options.ClientId is null || options.ClientId.Length <= MaxClientIdLength, nameof(KopiClientOptions.ClientId), $"must be at most {MaxClientIdLength} characters");
        var validElectInterval = options.ElectInterval > TimeSpan.Zero && options.ElectInterval <= MaxElectInterval;
        Check(validElectInterval, nameof(KopiClientOptions.ElectInterval), "must be positive, and at most 37 days");

        // Doubling an invalid interval could overflow, and it already has its own error.
        Check(
            options.LeaderTtl <= MaxLeaderTtl && (!validElectInterval || options.LeaderTtl >= options.ElectInterval * 2),
            nameof(KopiClientOptions.LeaderTtl),
            "must be at least twice ElectInterval, and at most 74 days");
        Check(
            options.QueueRetention is null || options.QueueRetention >= MinQueueRetention,
            nameof(KopiClientOptions.QueueRetention),
            "must be at least 5 minutes (clients mark their queues worked every minute), or null to keep queues");
        Check(
            options.SchedulerInterval > TimeSpan.Zero && options.SchedulerInterval <= MaxSchedulerInterval,
            nameof(KopiClientOptions.SchedulerInterval),
            "must be positive, and at most 45 days");
        Check(
            options.RescueStuckJobsAfter is null
                || (options.RescueStuckJobsAfter > TimeSpan.Zero
                    && (options.JobTimeout == Timeout.InfiniteTimeSpan || options.RescueStuckJobsAfter > options.JobTimeout)),
            nameof(KopiClientOptions.RescueStuckJobsAfter),
            "must be greater than JobTimeout, or null for JobTimeout plus 1 hour");
        CheckRetention(options.CompletedJobRetention, nameof(KopiClientOptions.CompletedJobRetention));
        CheckRetention(options.CancelledJobRetention, nameof(KopiClientOptions.CancelledJobRetention));
        CheckRetention(options.DiscardedJobRetention, nameof(KopiClientOptions.DiscardedJobRetention));
        Check(Enum.IsDefined(options.NotificationMode), nameof(KopiClientOptions.NotificationMode), "is not a known mode");
        Check(Enum.IsDefined(options.CompleterMode), nameof(KopiClientOptions.CompleterMode), "is not a known mode");
        return errors;

        void CheckRetention(TimeSpan? retention, string option) =>
            Check(retention is null || retention > TimeSpan.Zero, option, "must be positive, or null to keep those jobs");

        void Check(bool valid, string option, string rule)
        {
            if (!valid)
            {
                errors.Add($"KopiClientOptions.{option} {rule}.");
            }
        }
    }

    /// <summary>
    /// The retention and rescue times longer than the database takes (#204): each is a configuration error of its own.
    /// Only a client that works jobs is checked, since only it cleans up and rescues, and only it has the driver at hand.
    /// </summary>
    internal static List<string> DurationErrors(KopiClientOptions options, TimeSpan? limit)
    {
        var errors = new List<string>();
        if (limit is not { } longest)
        {
            return errors;
        }

        Check(options.RescueStuckJobsAfter, nameof(KopiClientOptions.RescueStuckJobsAfter));
        Check(options.QueueRetention, nameof(KopiClientOptions.QueueRetention));
        Check(options.CompletedJobRetention, nameof(KopiClientOptions.CompletedJobRetention));
        Check(options.CancelledJobRetention, nameof(KopiClientOptions.CancelledJobRetention));
        Check(options.DiscardedJobRetention, nameof(KopiClientOptions.DiscardedJobRetention));
        return errors;

        void Check(TimeSpan? value, string option)
        {
            if (value > longest)
            {
                var days = longest.TotalDays.ToString("#,0.##", CultureInfo.InvariantCulture);
                errors.Add($"KopiClientOptions.{option} must be at most {days} days with this database.");
            }
        }
    }

    private static bool IsValidFetchPollInterval(TimeSpan value) => value > TimeSpan.Zero && value <= MaxTimerWait;

    private static bool IsValidFetchCooldown(TimeSpan value) => value >= TimeSpan.Zero && value <= MaxTimerWait;

    /// <summary>
    /// A queue's poll interval and cooldown (FR-QUE-06): its own, or the client's where it has none. They only apply to
    /// fetching. One maintainer polls for every queue's pauses and cancels, at the client's interval (design §3.8).
    /// </summary>
    internal static (TimeSpan PollInterval, TimeSpan Cooldown) FetchTimes(KopiClientOptions options, QueueOptions queue) =>
        (queue.FetchPollInterval ?? options.FetchPollInterval, queue.FetchCooldown ?? options.FetchCooldown);

    /// <summary>Checks the configuration and builds the components, starting none of them.</summary>
    private Running Build(IReadOnlyDictionary<string, QueueOptions> queues)
    {
        var errors = ConfigurationErrors(_options);
        errors.AddRange(DurationErrors(_options, _driver.Capabilities.MaxDuration));
        if (errors.Count > 0)
        {
            throw new KopiQueueConfigurationException(string.Join(Environment.NewLine, errors));
        }

        var workers = _options.Workers!;
        var listener = _options.NotificationMode == NotificationMode.PollOnly ? null : _driver.CreateListener();
        if (_options.NotificationMode == NotificationMode.ListenNotify && listener is null)
        {
            throw new KopiQueueConfigurationException("NotificationMode is ListenNotify, but the driver cannot listen; use Auto or PollOnly.");
        }

        var loggers = _options.LoggerFactory ?? NullLoggerFactory.Instance;
        var completer = JobCompleter.Create(
            _options.CompleterMode switch
            {
                CompleterMode.Async => CompleterKind.Async,
                CompleterMode.Inline => CompleterKind.Inline,
                _ => CompleterKind.Batch,
            },
            _driver,
            onCompleted: completed =>
            {
                Events.PublishCompleted(completed, _timeProvider); // first: it cannot throw, but a metrics listener can
                _metrics.Completed(completed);
            },
            timeProvider: _timeProvider,
            logger: loggers.CreateLogger<JobCompleter>(),
            metrics: _metrics);
        var executor = CreateExecutor(workers, completer, _options.ErrorHandler);
        var notifier = listener is null ? null : new Notifier(listener, timeProvider: _timeProvider, logger: loggers.CreateLogger<Notifier>());
        var periodic = new PeriodicEnqueuer(
            _driver,
            PeriodicJobs,
            Prepare,
            new PeriodicEnqueuerOptions { CatchUpWindow = _options.LeaderTtl + _options.ElectInterval },
            results =>
            {
                _metrics.Inserted(results);
                LocalWaker.Wake(results.Where(r => r.Job.State == JobState.Available && !r.UniqueSkippedAsDuplicate).Select(r => r.Job.Queue));
            },
            _timeProvider,
            loggers.CreateLogger<PeriodicEnqueuer>(),
            PeriodicPipeline,
            _tracing);
        var maintenance = new MaintenanceHost(
            [.. MaintenanceServices(_driver, _options, _serializer, loggers), periodic],
            timeProvider: _timeProvider,
            logger: loggers.CreateLogger<MaintenanceHost>(),
            tracing: _tracing,
            metrics: _metrics);
        var elector = new Elector(
            _driver,
            new ElectorOptions { ClientId = ClientId, ElectInterval = _options.ElectInterval, LeaderTtl = _options.LeaderTtl },
            notifier,
            maintenance.OnLeadershipChangedAsync,
            _timeProvider,
            loggers.CreateLogger<Elector>());
        var producers = queues
            .OrderBy(q => q.Key, StringComparer.Ordinal)
            .Select(q => (q.Key, q.Value, Times: FetchTimes(_options, q.Value)))
            .Select(q => new Producer(
                _driver,
                new ProducerOptions
                {
                    Queue = q.Key,
                    MaxWorkers = q.Value.MaxWorkers,
                    ClientId = ClientId,
                    FetchBatchMax = _options.FetchBatchMax,
                    FetchCooldown = q.Times.Cooldown,
                    FetchPollInterval = q.Times.PollInterval,
                    HardStopGrace = _options.HardStopGrace,
                    PauseChanged = (queue, paused) => Events.Publish(KopiEvent.ForQueue(paused ? KopiEventKind.QueuePaused : KopiEventKind.QueueResumed, queue)),
                },
                (job, hardStop, cancel) =>
                {
                    _metrics.Started(job);
                    return executor.ExecuteAsync(job, hardStop, cancel);
                },
                notifier,
                LocalWaker,
                _timeProvider,
                loggers.CreateLogger<Producer>()))
            .ToArray();
        var queueMaintainer = new QueueMaintainer(
            _driver,
            producers,
            new QueueMaintainerOptions { PollInterval = _options.FetchPollInterval },
            notifier,
            _timeProvider,
            loggers.CreateLogger<QueueMaintainer>());
        return new Running(producers, queueMaintainer, completer, elector, maintenance, notifier, loggers.CreateLogger<KopiClient>());
    }

    /// <summary>
    /// The rescuer's threshold: <see cref="KopiClientOptions.RescueStuckJobsAfter"/>, or by default
    /// <see cref="KopiClientOptions.JobTimeout"/> plus 1 hour (1 hour when the job timeout is infinite), design §7.
    /// </summary>
    internal static TimeSpan RescueStuckJobsAfter(KopiClientOptions options) =>
        options.RescueStuckJobsAfter
        ?? (options.JobTimeout == Timeout.InfiniteTimeSpan ? TimeSpan.FromHours(1) : options.JobTimeout + TimeSpan.FromHours(1));

    /// <summary>
    /// The executor's settings. Its <see cref="JobExecutorOptions.SchedulerInterval"/> is the scheduler's own, so a retry
    /// the executor leaves to the scheduler never waits for one that runs less often than it assumes (design §5.7).
    /// </summary>
    internal static JobExecutorOptions ExecutorOptions(KopiClientOptions options) => ExecutorOptions(options, options.ErrorHandler);

    /// <summary>
    /// What runs this client's jobs. The worker test harness (FR-TST-02) runs a job the same way, with a worker, completer
    /// and error handler of its own.
    /// </summary>
    internal JobExecutor CreateExecutor(WorkerRegistry workers, IJobCompleter completer, IJobErrorHandler? errorHandler) => new(
        workers,
        _serializer,
        completer,
        _options.Services,
        ExecutorOptions(_options, errorHandler),
        _timeProvider,
        (_options.LoggerFactory ?? NullLoggerFactory.Instance).CreateLogger<JobExecutor>(),
        _tracing);

    private static JobExecutorOptions ExecutorOptions(KopiClientOptions options, IJobErrorHandler? errorHandler) => new()
    {
        JobTimeout = options.JobTimeout,
        RetryPolicy = options.RetryPolicy,
        SchedulerInterval = options.SchedulerInterval,
        Middleware = MiddlewarePipeline.Validate(options.WorkerMiddleware, nameof(KopiClientOptions.WorkerMiddleware)),
        ErrorHandler = errorHandler,
        RedactErrors = options.RedactErrors,
    };

    /// <summary>The leader-only maintenance services (design §5.7), which run while this client leads.</summary>
    internal static IMaintenanceService[] MaintenanceServices(
        IKopiDriver driver,
        KopiClientOptions options,
        IJobArgsSerializer? serializer = null,
        ILoggerFactory? loggers = null)
    {
        var services = new List<IMaintenanceService>
        {
            // A driver that limits the rows one statement touches gets batches it can run in one statement (design §8.1).
            new Scheduler(driver, options.SchedulerInterval, Math.Min(Scheduler.DefaultBatchSize, driver.Capabilities.MaxRowsPerStatement ?? int.MaxValue)),
            new Rescuer(
                driver,
                new RescuerOptions
                {
                    RescueStuckJobsAfter = RescueStuckJobsAfter(options),
                    JobTimeout = options.JobTimeout,
                    SchedulerInterval = options.SchedulerInterval,
                    RetryPolicy = options.RetryPolicy,
                    Workers = options.Workers,
                    Serializer = serializer ?? options.ArgsSerializer ?? SystemTextJsonArgsSerializer.Default,
                    Services = options.Services,
                },
                (loggers ?? NullLoggerFactory.Instance).CreateLogger<Rescuer>()),
        };
        if (JobCleaner.AnyRetention(options))
        {
            services.Add(new JobCleaner(driver, new JobDeleteFinalizedParams
            {
                CompletedRetention = options.CompletedJobRetention,
                CancelledRetention = options.CancelledJobRetention,
                DiscardedRetention = options.DiscardedJobRetention,
                Max = JobCleaner.DefaultBatchSize,
            }));
        }

        if (options.QueueRetention is { } queueRetention)
        {
            services.Add(new QueueCleaner(driver, queueRetention));
        }

        return [.. services];
    }

    [LoggerMessage(EventId = 1000, Level = LogLevel.Information, Message = "Client {ClientId} started working queues {Queues} (notifications: {Listening})")]
    private static partial void LogStarted(ILogger logger, string clientId, string queues, bool listening);

    [LoggerMessage(EventId = 1001, Level = LogLevel.Information, Message = "Client {ClientId} is stopping; {Running} jobs are running")]
    private static partial void LogStopping(ILogger logger, string clientId, int running);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Information, Message = "Client {ClientId} stopped")]
    private static partial void LogStopped(ILogger logger, string clientId);

    [LoggerMessage(EventId = 1003, Level = LogLevel.Error, Message = "Client {ClientId} could not finish a step of stopping ({Step}); the other steps still run")]
    private static partial void LogStopStepFailed(ILogger logger, Exception exception, string clientId, string step);

    /// <summary>The components of a working client.</summary>
    private sealed class Running(
        Producer[] producers,
        QueueMaintainer queues,
        JobCompleter completer,
        Elector elector,
        MaintenanceHost maintenance,
        Notifier? notifier,
        ILogger logger)
    {
        public Producer[] Producers { get; } = producers;

        public QueueMaintainer Queues { get; } = queues;

        public JobCompleter Completer { get; } = completer;

        public Elector Elector { get; } = elector;

        public MaintenanceHost Maintenance { get; } = maintenance;

        public Notifier? Notifier { get; } = notifier;

        public ILogger Logger { get; } = logger;

        /// <summary>Reports this client to the observable metrics until disposed; set once it has started.</summary>
        public IDisposable? Observation { get; set; }

        /// <summary>Closes every component in order, even if one fails to close.</summary>
        public async Task CloseAsync(StopSteps steps)
        {
            foreach (var producer in Producers)
            {
                await steps.TryAsync(() => producer.DisposeAsync().AsTask(), "close a queue").ConfigureAwait(false);
            }

            await steps.TryAsync(() => Queues.DisposeAsync().AsTask(), "close the queue maintainer").ConfigureAwait(false);
            await steps.TryAsync(() => Completer.DisposeAsync().AsTask(), "close the completer").ConfigureAwait(false);
            await steps.TryAsync(() => Elector.DisposeAsync().AsTask(), "close the elector").ConfigureAwait(false);
            await steps.TryAsync(() => Maintenance.DisposeAsync().AsTask(), "close the maintenance services").ConfigureAwait(false);
            if (Notifier is { } notifier)
            {
                await steps.TryAsync(() => notifier.DisposeAsync().AsTask(), "close the notifier").ConfigureAwait(false);
            }
        }
    }
}

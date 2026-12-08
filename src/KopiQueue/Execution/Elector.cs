using System.Text.Json;
using KopiQueue.Drivers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KopiQueue.Execution;

/// <summary>Settings of an <see cref="Elector"/> (design §5.5, §7).</summary>
internal sealed class ElectorOptions
{
    /// <summary>The client's ID, which the lease records.</summary>
    public required string ClientId { get; init; }

    /// <summary>How often a follower tries to win and a leader renews. Default: 5 s.</summary>
    public TimeSpan ElectInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>How long a lease lasts after it is won or renewed. Default: 15 s; at least twice <see cref="ElectInterval"/>.</summary>
    public TimeSpan LeaderTtl { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>How much each wait varies, as a fraction of <see cref="ElectInterval"/>, so clients spread out. Default: 0.1 (±10%).</summary>
    public double Jitter { get; init; } = 0.1;
}

/// <summary>
/// Holds the leader lease for one client (design §3, §5.5; FR-MNT-01). A follower tries to win every
/// <see cref="ElectorOptions.ElectInterval"/>, and at once when the leader announces that it resigned or the notifier
/// reconnects. A leader renews every interval. It steps down when another client holds the lease, or when renewals have
/// failed until a third of the lease is left (the safety margin), so that its maintenance has stopped before another
/// client can win. On stop a leader steps down and resigns, which lets another client win at once. An unexpected error
/// is logged and does not end the loop: a leader carries on, and steps down when it would have anyway (#202).
/// </summary>
/// <remarks>
/// Leadership changes are reported to the callback given to the constructor, which is awaited: while it runs, the elector
/// neither renews nor tries to win. It starts and stops the maintenance services (task 3.2).
/// </remarks>
internal sealed partial class Elector : IStartStopService, IAsyncDisposable
{
    private readonly IKopiDriver _driver;
    private readonly ElectorOptions _options;
    private readonly Notifier? _notifier;
    private readonly Func<bool, CancellationToken, Task>? _onLeadershipChanged;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly WakeSignal _wake = new();
    private readonly Lock _lifecycle = new();
    private readonly LeaderElectParams _params;
    private CancellationTokenSource? _stop;
    private Task? _loop;
    private IDisposable? _subscription;
    private Task? _stopping;
    private int _isLeader;

    // The start of the last successful election or renewal, before its statement was sent: see TimeLeft.
    private Moment _leaseStarted;

    public Elector(
        IKopiDriver driver,
        ElectorOptions options,
        Notifier? notifier = null,
        Func<bool, CancellationToken, Task>? onLeadershipChanged = null,
        TimeProvider? timeProvider = null,
        ILogger<Elector>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(driver);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrEmpty(options.ClientId, nameof(options));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.ElectInterval, TimeSpan.Zero, nameof(options));
        if (options.LeaderTtl < options.ElectInterval * 2)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "LeaderTtl must be at least twice ElectInterval.");
        }

        _driver = driver;
        _options = options;
        _notifier = notifier;
        _onLeadershipChanged = onLeadershipChanged;
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<Elector>.Instance;
        _params = new LeaderElectParams { LeaderId = options.ClientId, Ttl = options.LeaderTtl };
    }

    /// <summary>
    /// Whether this client holds the lease, as far as it knows. It turns <c>false</c> only after the leadership callback
    /// has returned, so nothing runs as leader once it is <c>false</c>.
    /// </summary>
    public bool IsLeader => Volatile.Read(ref _isLeader) == 1;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_lifecycle)
        {
            if (_loop is not null || _stopping is not null)
            {
                throw new InvalidOperationException("The elector was already started.");
            }

            _subscription = _notifier?.Subscribe(NotificationTopic.Leadership, OnLeadershipNotification, onResync: WakeFollower);
            _stop = new CancellationTokenSource();
            var stop = _stop.Token;
            _loop = Task.Run(() => RunAsync(stop), CancellationToken.None);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Stops electing. A leader steps down, which awaits the leadership callback, and then resigns, so another client
    /// can win at once. <paramref name="cancellationToken"/> abandons the resignation; the lease then expires on its own.
    /// </summary>
    public Task StopAsync(CancellationToken cancellationToken)
    {
        lock (_lifecycle)
        {
            if (_loop is null)
            {
                return Task.CompletedTask;
            }

            return _stopping ??= StopCoreAsync(cancellationToken);
        }
    }

    /// <summary>Stops electing without resigning, as a crash would: the lease expires on its own.</summary>
    public async ValueTask DisposeAsync()
    {
        Task? loop;
        lock (_lifecycle)
        {
            loop = _loop;
            _stopping ??= Task.CompletedTask;
        }

        var steps = new StopSteps();
        await StopLoopAsync(loop, steps).ConfigureAwait(false);
        _stop?.Dispose();
        steps.ThrowIfFailed();
    }

    private async Task StopCoreAsync(CancellationToken cancellationToken)
    {
        // Each step runs even if an earlier one fails: a leader that does not resign keeps its lease until it expires.
        var steps = new StopSteps();
        await StopLoopAsync(_loop, steps).ConfigureAwait(false);
        if (IsLeader)
        {
            await steps.TryAsync(() => StepDownAsync("the client is stopping", cancellationToken)).ConfigureAwait(false);
            await steps.TryAsync(() => ResignAsync(cancellationToken)).ConfigureAwait(false);
            Volatile.Write(ref _isLeader, 0);
        }

        steps.ThrowIfFailed();
    }

    private async Task StopLoopAsync(Task? loop, StopSteps steps)
    {
        steps.Try(() => _subscription?.Dispose());
        if (_stop is { } stop)
        {
            await steps.TryAsync(stop.CancelAsync).ConfigureAwait(false);
        }

        if (loop is not null)
        {
            await steps.TryAsync(() => loop).ConfigureAwait(false);
        }
    }

    private async Task ResignAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (await _driver.GetExecutor().LeaderResignAsync(_options.ClientId, cancellationToken).ConfigureAwait(false))
            {
                LogResigned(_options.ClientId);
            }
        }
        catch (Exception e) when (e is not OperationCanceledException || cancellationToken.IsCancellationRequested)
        {
            LogResignFailed(e, _options.ClientId, _options.LeaderTtl);
        }
    }

    private async Task RunAsync(CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                if (IsLeader)
                {
                    await RenewAsync(stop).ConfigureAwait(false);
                }
                else
                {
                    await TryElectAsync(stop).ConfigureAwait(false);
                }

                await _wake.WaitAsync(WithinLease(Jittered(_options.ElectInterval)), _time, stop).ConfigureAwait(false);
            }
            catch (Exception) when (stop.IsCancellationRequested)
            {
                // A provider can report a command the stop cancelled as its own error (SqlClient: a SqlException), not a cancellation.
                return;
            }
#pragma warning disable CA1031 // Without this loop, a leader would never step down, and a follower would never be elected.
            catch (Exception e)
#pragma warning restore CA1031
            {
                var retry = RetryIn();
                LogLoopFailed(e, _options.ClientId, retry);
                await RetryDelay.WaitAsync(retry, _time, stop).ConfigureAwait(false);
            }
        }
    }

    /// <summary>The wait after an unexpected error. It never throws, even if the error was that the clock could not be read.</summary>
    private TimeSpan RetryIn()
    {
        var retry = RetryDelay.AtMostLongest(Jittered(_options.ElectInterval));
        try
        {
            return WithinLease(retry);
        }
#pragma warning disable CA1031 // How long is left is not known, so look again soon.
        catch (Exception)
#pragma warning restore CA1031
        {
            return retry < TimeSpan.FromSeconds(1) ? retry : TimeSpan.FromSeconds(1);
        }
    }

    private async Task TryElectAsync(CancellationToken stop)
    {
        var started = Now();
        bool won;
        try
        {
            won = await _driver.GetExecutor().LeaderAttemptElectAsync(_params, stop).ConfigureAwait(false);
        }
        catch (Exception e) when (!stop.IsCancellationRequested)
        {
            LogElectFailed(e, _options.ClientId);
            return;
        }

        if (won)
        {
            _leaseStarted = started;
            if (TimeLeft() <= TimeSpan.Zero)
            {
                // It answered too late to lead safely: the lease, now this client's, could pass on before a step-down
                // ran. The next try wins it again at once, and leads with a whole lease.
                return;
            }

            Volatile.Write(ref _isLeader, 1);
            try
            {
                LogElected(_options.ClientId);
            }
            finally
            {
                // Even if logging failed: nothing else would start maintenance while this client leads.
                await ReportAsync(true, stop).ConfigureAwait(false);
            }
        }
    }

    private async Task RenewAsync(CancellationToken stop)
    {
        var left = TimeLeft();
        if (left <= TimeSpan.Zero)
        {
            await StepDownAsync("its lease could not be renewed in time", stop).ConfigureAwait(false);
            return;
        }

        var started = Now();
        bool renewed;
        try
        {
            // Inside the try: without a time limit the renewal is not sent, which counts as a failed renewal.
            renewed = await RenewWithinAsync(left, stop).ConfigureAwait(false);
        }
        catch (Exception e) when (!stop.IsCancellationRequested)
        {
            LogRenewFailed(e, _options.ClientId);
            if (TimeLeft() <= TimeSpan.Zero)
            {
                await StepDownAsync("its lease could not be renewed in time", stop).ConfigureAwait(false);
            }

            return;
        }

        if (renewed)
        {
            _leaseStarted = started;
        }
        else
        {
            await StepDownAsync("another client holds the lease", stop).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Renews the lease, waiting at most <paramref name="left"/>. The driver gets that limit as a cancellation, but can
    /// honour it late or never: Npgsql waits up to its CancellationTimeout (2 s by default) for the server to confirm a
    /// cancellation, and a server that died mid-statement never does. So the elector stops waiting at the limit anyway, and
    /// a <see cref="TimeoutException"/> counts as a failed renewal. The renewal it gave up on ends by itself; if it still
    /// succeeds, it only extends this client's own lease, which the client wins back at its next election.
    /// </summary>
    private async Task<bool> RenewWithinAsync(TimeSpan left, CancellationToken stop)
    {
        var timeout = new CancellationTokenSource(left, _time);
        CancellationTokenSource? deadline = null;
        Task<bool> renewal;
        try
        {
            deadline = CancellationTokenSource.CreateLinkedTokenSource(stop, timeout.Token);
            renewal = _driver.GetExecutor().LeaderAttemptReelectAsync(_params, deadline.Token);
        }
        catch
        {
            deadline?.Dispose();
            timeout.Dispose();
            throw;
        }

        // The sources stay alive until the renewal ends, since it may still use them after the wait below gives up.
        _ = renewal.ContinueWith(
            static (ended, sources) =>
            {
                _ = ended.Exception; // observed: a renewal given up on can fail unseen
                foreach (var source in (CancellationTokenSource[])sources!)
                {
                    source.Dispose();
                }
            },
            new[] { deadline, timeout },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return await renewal.WaitAsync(left, _time, stop).ConfigureAwait(false);
    }

    private async Task StepDownAsync(string reason, CancellationToken cancellationToken)
    {
        try
        {
            LogSteppedDown(_options.ClientId, reason);
        }
        finally
        {
            // Even if logging failed. Stop maintenance first, so that IsLeader is false only once nothing runs as leader any more.
            await ReportAsync(false, cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref _isLeader, 0);
        }
    }

    private async Task ReportAsync(bool isLeader, CancellationToken cancellationToken)
    {
        if (_onLeadershipChanged is null)
        {
            return;
        }

        try
        {
            await _onLeadershipChanged(isLeader, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            try
            {
                LogCallbackFailed(e, isLeader);
            }
#pragma warning disable CA1031 // A leader that should step down would otherwise stay leader, and try again without waiting.
            catch (Exception)
#pragma warning restore CA1031
            {
            }
        }
    }

    private Moment Now() => new(_time.GetUtcNow(), _time.GetTimestamp());

    /// <summary>
    /// How long a leader may still lead without renewing: until TTL − TTL/3 after its last election or renewal started. It
    /// uses whichever clock shows less time left. The time of day can move back, which would delay the step-down and can
    /// be more than a timer can wait, and timestamps may leave out the time that the computer was suspended (#202).
    /// </summary>
    private TimeSpan TimeLeft()
    {
        var holds = _options.LeaderTtl - (_options.LeaderTtl / 3);
        var left = holds - _time.GetElapsedTime(_leaseStarted.Timestamp);
        if (left <= TimeSpan.Zero)
        {
            return left;
        }

        var leftByClock = _leaseStarted.Clock + holds - _time.GetUtcNow();
        return leftByClock < left ? leftByClock : left;
    }

    /// <summary><paramref name="wait"/>, but never past a leader's step-down time: a hung renewal must not keep maintenance running.</summary>
    private TimeSpan WithinLease(TimeSpan wait)
    {
        if (!IsLeader)
        {
            return wait;
        }

        var left = TimeLeft();
        return left < wait ? (left > TimeSpan.Zero ? left : TimeSpan.Zero) : wait;
    }

    private TimeSpan Jittered(TimeSpan interval) =>
        _options.Jitter <= 0 ? interval : interval * (1 + (_options.Jitter * ((Random.Shared.NextDouble() * 2) - 1)));

    private void WakeFollower()
    {
        if (!IsLeader)
        {
            _wake.Set();
        }
    }

    /// <summary>Wakes a follower when another client resigns: the lease is free, so trying now wins it at once.</summary>
    private void OnLeadershipNotification(string payload)
    {
        try
        {
            using var json = JsonDocument.Parse(payload);
            var root = json.RootElement;
            if (root.ValueKind == JsonValueKind.Object
                && root.TryGetProperty("action", out var action) && action.ValueEquals("resigned")
                && !(root.TryGetProperty("leader_id", out var leader) && leader.ValueEquals(_options.ClientId)))
            {
                WakeFollower();
            }
        }
        catch (JsonException)
        {
            // Not ours to understand; the next interval tries anyway.
        }
    }

    [LoggerMessage(EventId = 2300, Level = LogLevel.Information, Message = "Client {ClientId} was elected leader")]
    private partial void LogElected(string clientId);

    [LoggerMessage(EventId = 2301, Level = LogLevel.Warning, Message = "Client {ClientId} is no longer leader: {Reason}")]
    private partial void LogSteppedDown(string clientId, string reason);

    [LoggerMessage(EventId = 2302, Level = LogLevel.Information, Message = "Client {ClientId} resigned as leader")]
    private partial void LogResigned(string clientId);

    [LoggerMessage(EventId = 2303, Level = LogLevel.Warning, Message = "Client {ClientId} could not try to become leader")]
    private partial void LogElectFailed(Exception exception, string clientId);

    [LoggerMessage(EventId = 2304, Level = LogLevel.Warning, Message = "Client {ClientId} could not renew its leader lease")]
    private partial void LogRenewFailed(Exception exception, string clientId);

    [LoggerMessage(EventId = 2305, Level = LogLevel.Warning, Message = "Client {ClientId} could not resign as leader; its lease expires within {LeaderTtl}")]
    private partial void LogResignFailed(Exception exception, string clientId, TimeSpan leaderTtl);

    [LoggerMessage(EventId = 2306, Level = LogLevel.Error, Message = "The leadership callback failed (leader: {IsLeader})")]
    private partial void LogCallbackFailed(Exception exception, bool isLeader);

    [LoggerMessage(EventId = 2307, Level = LogLevel.Error, Message = "Client {ClientId}'s leader election failed unexpectedly; it tries again in {Delay}")]
    private partial void LogLoopFailed(Exception exception, string clientId, TimeSpan delay);

    /// <summary>A moment on both clocks.</summary>
    /// <param name="Clock">The time of day, which can be changed.</param>
    /// <param name="Timestamp">A timestamp, which never goes back.</param>
    private readonly record struct Moment(DateTimeOffset Clock, long Timestamp);
}

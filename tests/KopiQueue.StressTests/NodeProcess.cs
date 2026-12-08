using System.Diagnostics;
using System.Globalization;

namespace KopiQueue.StressTests;

/// <summary>One node process, as the runner sees it: started, ready, killed, stopped, or exited on its own.</summary>
internal sealed class NodeProcess : IDisposable
{
    private readonly Process _process;
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<(long At, bool Leader)> _leadership = [];
    private readonly List<(long At, string Status)> _health = [];
    private readonly List<(long At, string Text)> _elector = [];
    private readonly List<MemorySample> _memory = [];
    private readonly Queue<string> _errors = new();
    private int _errorCount;
    private int _lostRunEnds;
    private volatile bool _released;
    private int _exitCode;

    private NodeProcess(int slot, string clientId, Process process)
    {
        Slot = slot;
        ClientId = clientId;
        _process = process;
    }

    /// <summary>The runner's slot it fills.</summary>
    public int Slot { get; }

    public string ClientId { get; }

    /// <summary>When the runner killed it, in Unix milliseconds; null if it wasn't killed.</summary>
    public long? KilledAt { get; private set; }

    /// <summary>The runner asked it to stop.</summary>
    public bool Stopping { get; private set; }

    public bool HasExited => _released || _process.HasExited;

    /// <summary>When it exited, in Unix milliseconds, as the runner noticed it.</summary>
    public long? ExitedAt { get; private set; }

    public int ErrorCount => Volatile.Read(ref _errorCount);

    public int LostRunEnds => Volatile.Read(ref _lostRunEnds);

    /// <summary>The node's last few error lines.</summary>
    public IReadOnlyList<string> LastErrors
    {
        get
        {
            lock (_errors)
            {
                return [.. _errors];
            }
        }
    }

    /// <summary>The node's leadership changes, as it printed them.</summary>
    public IReadOnlyList<(long At, bool Leader)> Leadership
    {
        get
        {
            lock (_leadership)
            {
                return [.. _leadership];
            }
        }
    }

    /// <summary>The node's health changes, as it printed them: <c>Healthy</c>, <c>Degraded</c> or <c>Unhealthy</c>.</summary>
    public IReadOnlyList<(long At, string Status)> Health
    {
        get
        {
            lock (_health)
            {
                return [.. _health];
            }
        }
    }

    /// <summary>The elector's failures, as the node printed them.</summary>
    public IReadOnlyList<(long At, string Text)> ElectorEvents
    {
        get
        {
            lock (_elector)
            {
                return [.. _elector];
            }
        }
    }

    /// <summary>The node's memory, as it printed it every minute.</summary>
    public IReadOnlyList<MemorySample> Memory
    {
        get
        {
            lock (_memory)
            {
                return [.. _memory];
            }
        }
    }

    /// <summary>When it printed <c>ready</c>, in Unix milliseconds of the runner's clock.</summary>
    public long? ReadyAt { get; private set; }

    /// <summary>It exited without being killed or asked to stop: a crash, which NFR-REL-04 rules out.</summary>
    public bool Crashed => HasExited && KilledAt is null && !Stopping;

    public int ExitCode => _released ? _exitCode : _process.ExitCode;

    public static NodeProcess Start(int slot, StressDriver driver, string connectionString, string schema, string clientId, TimeSpan retention, bool sabotage)
    {
        var info = new ProcessStartInfo
        {
            FileName = Environment.ProcessPath!,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        if (Path.GetFileNameWithoutExtension(Environment.ProcessPath) == "dotnet")
        {
            info.ArgumentList.Add(typeof(NodeProcess).Assembly.Location);
        }

        foreach (var arg in new[] { "node", driver == StressDriver.Postgres ? "postgres" : "sqlserver", clientId, schema })
        {
            info.ArgumentList.Add(arg);
        }

        info.Environment["KOPI_STRESS_NODE_CS"] = connectionString;
        info.Environment["KOPI_STRESS_RETENTION"] = retention.TotalSeconds.ToString(CultureInfo.InvariantCulture);
        if (sabotage)
        {
            info.Environment["KOPI_STRESS_SABOTAGE"] = "1";
        }
        var process = new Process { StartInfo = info, EnableRaisingEvents = true };
        var node = new NodeProcess(slot, clientId, process);
        process.OutputDataReceived += (_, e) => node.OnOutput(e.Data);
        process.ErrorDataReceived += (_, e) => node.OnError(e.Data);
        process.Exited += (_, _) =>
        {
            node.ExitedAt ??= RunLog.Now();
            node._ready.TrySetException(new InvalidOperationException(
                $"{clientId} exited with code {process.ExitCode} before it was ready: {string.Join(" | ", node.LastErrors.TakeLast(5))}"));
        };
        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return node;
    }

    public Task WaitReadyAsync(TimeSpan timeout) => _ready.Task.WaitAsync(timeout);

    /// <summary>Kills it outright, as <c>kill -9</c> does: no stop, no resignation, its jobs left running.</summary>
    public void Kill()
    {
        KilledAt = RunLog.Now();
        try
        {
            _process.Kill(entireProcessTree: true);
        }
        catch (InvalidOperationException)
        {
            // It had exited already.
        }
    }

    /// <summary>Asks it to stop, and waits; kills it if it doesn't stop in time. True if it stopped by itself.</summary>
    public async Task<bool> StopAsync(TimeSpan timeout)
    {
        Stopping = true;
        try
        {
            await _process.StandardInput.WriteLineAsync("stop");
            await _process.StandardInput.FlushAsync();
        }
        catch (IOException)
        {
            // It has exited.
        }

        try
        {
            await _process.WaitForExitAsync().WaitAsync(timeout);
            ExitedAt ??= RunLog.Now();
            return true;
        }
        catch (TimeoutException)
        {
            Kill();
            return false;
        }
    }

    /// <summary>
    /// Lets go of an exited process's handle and output streams, keeping what it printed, and all but its last few errors
    /// unless it crashed: a soak starts thousands of nodes.
    /// </summary>
    public void Release()
    {
        if (_released || !_process.HasExited)
        {
            return;
        }

        _process.WaitForExit(); // the rest of its output
        _exitCode = _process.ExitCode;
        _released = true;
        _process.Dispose();
        if (!Crashed)
        {
            lock (_errors)
            {
                while (_errors.Count > 3)
                {
                    _errors.Dequeue();
                }
            }
        }
    }

    public void Dispose()
    {
        if (_released)
        {
            return;
        }

        if (!_process.HasExited)
        {
            Kill();
        }

        _process.Dispose();
    }

    private void OnOutput(string? line)
    {
        if (line is null)
        {
            return;
        }

        if (line == "ready")
        {
            ReadyAt = RunLog.Now();
            _ready.TrySetResult();
        }
        else if (line.StartsWith("elector ", StringComparison.Ordinal) && line.Split(' ', 3) is [_, var failedAt, var text])
        {
            lock (_elector)
            {
                _elector.Add((long.Parse(failedAt, CultureInfo.InvariantCulture), text.Length > 200 ? text[..200] : text));
            }
        }
        else if (line.StartsWith("mem ", StringComparison.Ordinal) && line.Split(' ') is [_, var measuredAt, var workingSet, var heap])
        {
            lock (_memory)
            {
                _memory.Add(new MemorySample(
                    long.Parse(measuredAt, CultureInfo.InvariantCulture), long.Parse(workingSet, CultureInfo.InvariantCulture), long.Parse(heap, CultureInfo.InvariantCulture)));
            }
        }
        else if (line.StartsWith("health ", StringComparison.Ordinal) && line.Split(' ') is [_, var status, var changedAt])
        {
            lock (_health)
            {
                _health.Add((long.Parse(changedAt, CultureInfo.InvariantCulture), status));
            }
        }
        else if (line.StartsWith("leader", StringComparison.Ordinal) && line.Split(' ') is [var change, var at])
        {
            lock (_leadership)
            {
                _leadership.Add((long.Parse(at, CultureInfo.InvariantCulture), change == "leader+"));
            }
        }
    }

    private void OnError(string? line)
    {
        if (line is null)
        {
            return;
        }

        if (line.StartsWith("run-end-lost", StringComparison.Ordinal))
        {
            Interlocked.Increment(ref _lostRunEnds);
        }

        Interlocked.Increment(ref _errorCount);
        lock (_errors)
        {
            _errors.Enqueue(line.Length > 300 ? line[..300] : line);
            while (_errors.Count > 20)
            {
                _errors.Dequeue();
            }
        }
    }
}

/// <summary>A node's memory at a moment: its working set, and its managed heap as of the last garbage collection, in bytes.</summary>
internal readonly record struct MemorySample(long At, long WorkingSet, long Heap);

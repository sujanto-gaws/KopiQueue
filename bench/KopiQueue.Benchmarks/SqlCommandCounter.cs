using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.RegularExpressions;
using KopiQueue.SqlServer;
using Microsoft.Data.SqlClient;

namespace KopiQueue.Benchmarks;

/// <summary>
/// Counts the commands SqlClient sends, from its diagnostic events: every command of every connection in the process,
/// one per round trip. While <see cref="Start"/>ed, it also records which statement each was: the driver's SQL file
/// when the text starts with one, otherwise the text cut short.
/// </summary>
internal sealed partial class SqlCommandCounter : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
{
    private const string CommandBefore = "Microsoft.Data.SqlClient.WriteCommandBefore";
    private const string CommandAfter = "Microsoft.Data.SqlClient.WriteCommandAfter";
    private const string CommandError = "Microsoft.Data.SqlClient.WriteCommandError";

    private static readonly IReadOnlyList<(string Head, string File)> Files = DriverFiles();

    private readonly IDisposable _allListeners;
    private readonly List<IDisposable> _subscriptions = [];
    private ConcurrentDictionary<string, int>? _statements;

    /// <summary>Called with the statement's label as each command is sent, for timing it.</summary>
    public Action<string>? CommandStarted { get; init; }

    /// <summary>Called with each command as it is sent, to look at its text and parameters.</summary>
    public Action<SqlCommand>? CommandSent { get; init; }

    public SqlCommandCounter() => _allListeners = DiagnosticListener.AllListeners.Subscribe(this);

    public void Start() => Volatile.Write(ref _statements, new ConcurrentDictionary<string, int>());

    public IReadOnlyList<(string Statement, int Count)> Stop()
    {
        var statements = Interlocked.Exchange(ref _statements, null)!;
        return [.. statements.Select(s => (s.Key, s.Value))];
    }

    public void Dispose()
    {
        _allListeners.Dispose();
        lock (_subscriptions)
        {
            _subscriptions.ForEach(s => s.Dispose());
        }
    }

    void IObserver<DiagnosticListener>.OnNext(DiagnosticListener listener)
    {
        if (listener.Name == "SqlClientDiagnosticListener")
        {
            lock (_subscriptions)
            {
                _subscriptions.Add(listener.Subscribe(this, name => name is CommandBefore or CommandAfter or CommandError));
            }
        }
    }

    void IObserver<KeyValuePair<string, object?>>.OnNext(KeyValuePair<string, object?> value)
    {
        if (value.Key == CommandBefore)
        {
            if ((CommandStarted is not null || CommandSent is not null) && Command(value.Value) is { } sent)
            {
                CommandStarted?.Invoke(Label(sent.CommandText));
                CommandSent?.Invoke(sent);
            }
        }
        else if (Volatile.Read(ref _statements) is { } statements && Command(value.Value) is { } command)
        {
            statements.AddOrUpdate(Label(command.CommandText), 1, (_, n) => n + 1);
        }
    }

    void IObserver<DiagnosticListener>.OnCompleted()
    {
    }

    void IObserver<DiagnosticListener>.OnError(Exception error)
    {
    }

    void IObserver<KeyValuePair<string, object?>>.OnCompleted()
    {
    }

    void IObserver<KeyValuePair<string, object?>>.OnError(Exception error)
    {
    }

    /// <summary>The event's command: its payload is a list of named values in current SqlClient versions.</summary>
    private static SqlCommand? Command(object? payload) => payload switch
    {
        IEnumerable<KeyValuePair<string, object>> values => values.FirstOrDefault(v => v.Key == "Command").Value as SqlCommand,
        null => null,
        _ => payload.GetType().GetProperty("Command")?.GetValue(payload) as SqlCommand,
    };

    private static string Label(string text)
    {
        foreach (var (head, file) in Files)
        {
            if (text.StartsWith(head, StringComparison.Ordinal))
            {
                return file;
            }
        }

        var flat = Spaces().Replace(string.Join(' ', text.Split('\n').Select(l => l.Trim()).Where(l => l.Length > 0 && !l.StartsWith("--", StringComparison.Ordinal))), " ");
        return flat.Length <= 90 ? flat : flat[..90] + "…";
    }

    /// <summary>The first line of each of the driver's SQL files, a comment that rendering leaves alone, longest first.</summary>
    private static IReadOnlyList<(string Head, string File)> DriverFiles()
    {
        var assembly = typeof(SqlServerDriver).Assembly;
        return [.. assembly.GetManifestResourceNames()
            .Where(n => n.StartsWith("kopi-sql/", StringComparison.Ordinal))
            .Select(n =>
            {
                using var reader = new StreamReader(assembly.GetManifestResourceStream(n)!);
                return (Head: reader.ReadLine() ?? "", File: n["kopi-sql/".Length..]);
            })
            .Where(f => f.Head.StartsWith("--", StringComparison.Ordinal))
            .OrderByDescending(f => f.Head.Length)];
    }

    [GeneratedRegex(@"\s+")]
    private static partial Regex Spaces();
}

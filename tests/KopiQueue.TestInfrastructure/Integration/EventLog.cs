using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace KopiQueue.TestInfrastructure.Integration;

/// <summary>
/// Records every event the client logs: its ID, to count, and a line with the time, level, category, message and
/// exception, to print when a test fails.
/// </summary>
internal sealed class EventLog : ILoggerFactory
{
    private readonly ConcurrentQueue<int> _ids = new();
    private readonly ConcurrentQueue<string> _lines = new();

    public int Count(int id) => _ids.Count(i => i == id);

    /// <summary>Every event logged so far, one per line, oldest first.</summary>
    public override string ToString() => string.Join(Environment.NewLine, _lines);

    public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public void Dispose()
    {
    }

    private sealed class Logger(EventLog log, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            log._ids.Enqueue(eventId.Id);
            var error = exception is null ? string.Empty : $" ({exception.GetType().Name}: {exception.Message})";
            log._lines.Enqueue($"  {DateTime.UtcNow:HH:mm:ss.fff} {logLevel} {category.Split('.')[^1]} [{eventId.Id}] {formatter(state, exception)}{error}");
        }
    }
}

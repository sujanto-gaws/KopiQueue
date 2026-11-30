using System.Globalization;

namespace KopiQueue.Cli;

/// <summary>The command line is not valid. The message never repeats a value, which could be (part of) a connection string.</summary>
internal sealed class UsageException(string message) : Exception(message);

/// <summary>A parsed command line: the command and its options.</summary>
internal sealed class CommandLine
{
    public const string Provider = "--provider";
    public const string Connection = "--connection";
    public const string Schema = "--schema";
    public const string TablePrefix = "--table-prefix";
    public const string Target = "--target";
    public const string From = "--from";
    public const string Direction = "--direction";
    public const string DryRun = "--dry-run";
    public const string LockTimeout = "--lock-timeout";

    private static readonly string[] Where = [Provider, Schema, TablePrefix];

    /// <summary>Each command's options.</summary>
    private static readonly Dictionary<string, string[]> Commands = new(StringComparer.Ordinal)
    {
        ["migrate up"] = [.. Where, Connection, Target, DryRun, LockTimeout],
        ["migrate down"] = [.. Where, Connection, Target, DryRun, LockTimeout],
        ["migrate list"] = [.. Where, Connection],
        ["migrate get"] = [.. Where, Direction, From, Target],
        ["validate"] = [.. Where, Connection],
    };

    private readonly Dictionary<string, string> _options;

    private CommandLine(string command, Dictionary<string, string> options)
    {
        Command = command;
        _options = options;
    }

    /// <summary>The command, for example <c>migrate up</c>.</summary>
    public string Command { get; }

    /// <summary>Parses <paramref name="args"/>. An option's value follows it, as the next argument or after <c>=</c>.</summary>
    /// <exception cref="UsageException">The arguments are not valid.</exception>
    public static CommandLine Parse(IReadOnlyList<string> args)
    {
        var words = args.TakeWhile(a => !a.StartsWith('-')).Count();
        var command = string.Join(' ', args.Take(words));
        if (!Commands.TryGetValue(command, out var allowed))
        {
            throw new UsageException("Unknown command, or an argument that isn't an option. Quote values that contain spaces or semicolons.");
        }

        var options = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = words; i < args.Count; i++)
        {
            var equals = args[i].IndexOf('=', StringComparison.Ordinal);
            var name = equals < 0 ? args[i] : args[i][..equals];
            if (!allowed.Contains(name, StringComparer.Ordinal))
            {
                throw new UsageException(
                    $"Argument {i + 1} isn't an option of 'kopi {command}'. Its options are {string.Join(", ", allowed)}. Quote values that contain spaces or semicolons.");
            }

            string value;
            if (name == DryRun)
            {
                value = equals < 0 ? string.Empty : throw new UsageException($"{DryRun} takes no value.");
            }
            else if (equals >= 0)
            {
                value = args[i][(equals + 1)..];
            }
            else
            {
                value = ++i < args.Count && !args[i].StartsWith("--", StringComparison.Ordinal)
                    ? args[i]
                    : throw new UsageException($"{name} needs a value.");
            }

            if (!options.TryAdd(name, value))
            {
                throw new UsageException($"{name} is given twice.");
            }
        }

        return new CommandLine(command, options);
    }

    /// <summary>Whether the option is given.</summary>
    public bool Has(string name) => _options.ContainsKey(name);

    /// <summary>The option's value, or <c>null</c> if it isn't given.</summary>
    public string? Get(string name) => _options.GetValueOrDefault(name);

    /// <summary>The option's value, which must be one of <paramref name="allowed"/>, or <c>null</c> if it isn't given.</summary>
    public string? GetChoice(string name, params string[] allowed) =>
        Get(name) is not { } value || allowed.Contains(value, StringComparer.Ordinal)
            ? Get(name)
            : throw new UsageException($"{name} must be {string.Join(" or ", allowed)}.");

    /// <summary>The option's value as a whole number of at least <paramref name="minimum"/>, or <c>null</c> if it isn't given.</summary>
    public int? GetNumber(string name, int minimum)
    {
        if (Get(name) is not { } text)
        {
            return null;
        }

        return int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var value) && value >= minimum
            ? value
            : throw new UsageException(string.Create(CultureInfo.InvariantCulture, $"{name} must be a whole number, {minimum} or more."));
    }
}

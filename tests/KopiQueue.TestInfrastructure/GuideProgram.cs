using System.Diagnostics;
using Xunit;

namespace KopiQueue.TestInfrastructure;

/// <summary>
/// Runs a program of the user guide as its reader would (#275). The programs are the projects under
/// <c>samples/GettingStarted*</c>, which <c>tools/check-wiki-examples.py</c> keeps the same as the guide's pages. A test
/// project references the one it runs, so the program is in the test's output folder.
/// </summary>
public static class GuideProgram
{
    /// <summary>The environment variable from which the guide's programs read their connection string.</summary>
    public const string ConnectionVariable = "HELLO_DB";

    /// <summary>
    /// Starts <paramref name="assemblyName"/> with <paramref name="connectionString"/> in <see cref="ConnectionVariable"/>,
    /// waits until it writes the line <paramref name="expected"/>, then ends it. The program runs until it is stopped,
    /// as the guide's reader stops it with Ctrl+C, so ending it is part of every run.
    /// </summary>
    /// <returns>Every line the program wrote, for further checks.</returns>
    public static async Task<IReadOnlyList<string>> RunUntilAsync(
        string assemblyName, string connectionString, string expected, TimeSpan limit, CancellationToken ct)
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host ? host : "dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            // The host reads appsettings.json from the working directory; the program's own folder has none.
            WorkingDirectory = AppContext.BaseDirectory,
        };
        start.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, assemblyName + ".dll"));
        start.Environment[ConnectionVariable] = connectionString;

        var lines = new List<string>();
        var seen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnLine(string? line)
        {
            if (line is null)
            {
                return;
            }

            lock (lines)
            {
                lines.Add(line);
            }

            if (line == expected)
            {
                seen.TrySetResult();
            }
        }

        string Output()
        {
            lock (lines)
            {
                return string.Join(Environment.NewLine, lines);
            }
        }

        using var process = new Process { StartInfo = start };
        process.OutputDataReceived += (_, e) => OnLine(e.Data);
        process.ErrorDataReceived += (_, e) => OnLine(e.Data);
        process.Start();
        try
        {
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            var exited = process.WaitForExitAsync(ct);
            var finished = await Task.WhenAny(seen.Task, exited, Task.Delay(limit, ct));
            ct.ThrowIfCancellationRequested();
            Assert.True(
                finished == seen.Task,
                $"{assemblyName} {(finished == exited ? "ended" : $"ran for {limit}")} without writing '{expected}':{Environment.NewLine}{Output()}");
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit(TimeSpan.FromSeconds(10));
            }
        }

        lock (lines)
        {
            return [.. lines];
        }
    }
}

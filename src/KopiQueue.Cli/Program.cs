using KopiQueue.Cli;

// Ctrl+C cancels the command, so a migration in a transaction is rolled back and the migration lock released.
using var cancellation = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cancellation.Cancel();
};

return await new KopiCli(Console.Out, Console.Error, Environment.GetEnvironmentVariable)
    .RunAsync(args, cancellation.Token).ConfigureAwait(false);

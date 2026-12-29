using KopiQueue;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton(NpgsqlDataSource.Create(builder.Configuration["HELLO_DB"]!));
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 10)
    .AddWorker<HelloArgs, HelloWorker>()
    .Configure(options => options.MigrateOnStartup = true));

using var host = builder.Build();
await host.StartAsync();
await host.Services.GetRequiredService<IKopiClient>().InsertAsync(new HelloArgs("world"));
await host.WaitForShutdownAsync();

[JobKind("hello")]
public sealed record HelloArgs(string Name) : IJobArgs;

public sealed class HelloWorker : Worker<HelloArgs>
{
    public override async Task WorkAsync(Job<HelloArgs> job, CancellationToken cancellationToken) =>
        await Console.Out.WriteLineAsync($"Hello, {job.Args.Name}!");
}

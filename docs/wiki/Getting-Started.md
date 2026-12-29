This page builds a console app that defines a job, inserts one and runs it on PostgreSQL. You need the .NET 10 SDK or later, and a PostgreSQL database that you can create tables in.

## Create the project

```bash
dotnet new console -n HelloKopi
cd HelloKopi
dotnet add package KopiQueue.Hosting --version 1.0.0-rc.1
dotnet add package KopiQueue.Npgsql --version 1.0.0-rc.1
dotnet add package Microsoft.Extensions.Hosting --version 11.0.1
```

## Write the program

Replace `Program.cs` with this:

```csharp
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
```

## Run it

Put the connection string in the `HELLO_DB` environment variable. In Bash:

```bash
export HELLO_DB="Host=localhost;Database=hello;Username=me;Password=..."
dotnet run
```

In PowerShell:

```powershell
$env:HELLO_DB = "Host=localhost;Database=hello;Username=me;Password=..."
dotnet run
```

Among the log messages, you should see `Hello, world!`. Press Ctrl+C to stop.

## How it works

1. **`HelloArgs` is the job's data**, stored as JSON. `[JobKind("hello")]` is the name stored with each job, and it's how KopiQueue finds the worker. Don't change it once jobs of that kind exist.
2. **`HelloWorker` does the work.** The job completes when `WorkAsync` returns. If it throws, the job is [retried](Errors-Retries-and-Cancellation).
3. **`AddKopiQueue` registers the client** and starts and stops it with the app. `AddQueue` runs up to 10 jobs from the `default` queue at once.
4. **`MigrateOnStartup` creates the tables.** It's handy for development. For production, see [Schema migrations](Schema-Migrations).
5. **`InsertAsync` stores the job.** To insert it along with your own data, pass your [transaction](Inserting-Jobs#in-your-own-transaction).

[Architecture](Architecture) describes the parts behind these calls, and [Job lifecycle and delivery guarantee](Job-Lifecycle-and-Delivery) what happens to a job after its insert.

## Use SQL Server instead

Install `KopiQueue.SqlServer` instead of `KopiQueue.Npgsql`. Remove `using Npgsql;` and the `NpgsqlDataSource` line, then replace `UseNpgsql()`:

<!-- example: variant sqlserver -->
```csharp
builder.Services.AddKopiQueue(kq => kq.UseSqlServer(builder.Configuration["HELLO_DB"]!)
    .AddQueue("default", maxWorkers: 10)
    .AddWorker<HelloArgs, HelloWorker>()
    .Configure(options => options.MigrateOnStartup = true));
```

Use a SQL Server connection string in `HELLO_DB`. See [SQL Server and Azure SQL](SQL-Server-and-Azure-SQL) for how it differs from PostgreSQL.

## Full samples

The repository has two larger samples, and both run on either database:

- [WorkerService](https://github.com/sujanto-gaws/KopiQueue/tree/main/samples/WorkerService): workers, retries and settings in `appsettings.json`
- [MinimalApi.EfCore](https://github.com/sujanto-gaws/KopiQueue/tree/main/samples/MinimalApi.EfCore): saves an order and its job in one EF Core transaction

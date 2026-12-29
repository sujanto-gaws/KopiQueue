# KopiQueue

A transactional background job queue for .NET, backed by **PostgreSQL** or **SQL Server**.
It follows the design of [River](https://github.com/riverqueue/river), and on PostgreSQL it is schema-compatible with River.

> **Status: beta.** The latest release is [`0.6.0-beta.1`](https://github.com/sujanto-gaws/KopiQueue/releases/tag/v0.6.0-beta.1), for PostgreSQL and SQL Server. Its public API is frozen, except for the experimental driver API. See the [changelog](https://github.com/sujanto-gaws/KopiQueue/blob/main/CHANGELOG.md), which lists the breaking changes since 0.5, and the [plan](https://github.com/sujanto-gaws/KopiQueue/blob/main/docs/03-plan.md) §10.

## Why

- **Enqueue jobs in your own transaction.** A job exists only if your business data commits. No dual writes, no broker.
- **Strongly typed jobs**: data-only args records and DI-friendly workers.
- **Safe on many replicas**: skip-locked fetching, leader-elected maintenance, at-least-once delivery. A job can run more than once, so workers must be idempotent.

## Example

A job is a record, and its worker is a class:

```csharp
[JobKind("send_welcome")]
public sealed record SendWelcomeArgs(string Email) : IJobArgs;

public sealed class SendWelcomeWorker(IEmailSender sender) : Worker<SendWelcomeArgs>
{
    public override Task WorkAsync(Job<SendWelcomeArgs> job, CancellationToken cancellationToken) =>
        sender.SendWelcomeAsync(job.Args.Email, cancellationToken);
}
```

Register the worker, then insert a job, here in the same transaction as the user's row:

```csharp
builder.Services.AddKopiQueue(kq => kq.UseNpgsql()
    .AddQueue("default", maxWorkers: 20)
    .AddWorker<SendWelcomeArgs, SendWelcomeWorker>());

await client.InsertAsync(new SendWelcomeArgs(user.Email), transaction);
```

[Getting started](https://sujanto-gaws.github.io/KopiQueue/guide/latest/Getting-Started.html) has a complete program.

## Packages

| Package | Purpose |
|---------|---------|
| `KopiQueue` | Core client, job model and execution engine |
| `KopiQueue.Npgsql` | PostgreSQL driver (River-compatible schema) |
| `KopiQueue.SqlServer` | SQL Server / Azure SQL driver |
| `KopiQueue.Hosting` | `AddKopiQueue()` for the .NET Generic Host, and health checks |
| `KopiQueue.EntityFrameworkCore` | Enqueue inside a `DbContext` transaction; install the schema in EF Core migrations |
| `KopiQueue.OpenTelemetry` | Tracing and metrics registration |
| `KopiQueue.Testing` | Test assertions, worker harness and fake client |
| `KopiQueue.Cli` | The `kopi` tool: run, list, print and check schema migrations |

## Documentation

- **Using KopiQueue:** the [user guide](https://sujanto-gaws.github.io/KopiQueue/guide/). It opens the pages for the latest release, and the menu at the top switches to another version. *Unreleased* there is [`docs/wiki`](docs/wiki) on `main`: **those pages describe the next release, and can include features that aren't released yet.** To change the guide, see [docs/README.md](docs/README.md#the-user-guide).
- **Every public type and member:** the [API reference](https://sujanto-gaws.github.io/KopiQueue/), for the latest release.
- **Building KopiQueue:** [Requirements](docs/01-requirements.md) · [Design](docs/02-design.md) · [Plan](docs/03-plan.md)

## Building and testing

Requirements: .NET SDK 11 (see `global.json`). Database tests need either an existing server or Docker.

```bash
dotnet build
# Use existing servers (admin connection strings); each test class creates and drops its own database:
export KOPI_TEST_PG="Host=localhost;Port=5432;Username=postgres;Password=..."
export KOPI_TEST_MSSQL="Server=localhost;Integrated Security=true;TrustServerCertificate=true"
dotnet test
```

If a variable is unset, the tests start a Testcontainers container. If Docker is unavailable they are **skipped** locally, and **fail** in CI (`CI=true`).

## License

[MIT](LICENSE). KopiQueue is an independent, clean-room implementation and is not affiliated with the River project.

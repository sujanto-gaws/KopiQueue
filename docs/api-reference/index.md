# KopiQueue API reference

This is the reference for every public type and member in KopiQueue **{version}**. To learn how to use KopiQueue, start with the [user guide](https://sujanto-gaws.github.io/KopiQueue/guide/).

| Package | Start with |
|---|---|
| `KopiQueue` | <xref:KopiQueue.IKopiClient>, <xref:KopiQueue.KopiClientOptions> and <xref:KopiQueue.IWorker`1> |
| `KopiQueue.Npgsql` | <xref:KopiQueue.Npgsql> |
| `KopiQueue.SqlServer` | <xref:KopiQueue.SqlServer> |
| `KopiQueue.EntityFrameworkCore` | <xref:KopiQueue.EntityFrameworkCore> |
| `KopiQueue.Hosting` | <xref:Microsoft.Extensions.DependencyInjection> |
| `KopiQueue.OpenTelemetry` | <xref:OpenTelemetry.Metrics> and <xref:OpenTelemetry.Trace> |
| `KopiQueue.Testing` | <xref:KopiQueue.Testing> |

The methods that set up KopiQueue in an app, such as `AddKopiQueue`, `UseNpgsql` and `UseSqlServer`, are in <xref:Microsoft.Extensions.DependencyInjection>.

The types in <xref:KopiQueue.Drivers> are for building database drivers, and apps don't need them. **Except for `DiagnosticIds`, they're experimental (`KQ0001`)** until version 2.0, and can change in any release.

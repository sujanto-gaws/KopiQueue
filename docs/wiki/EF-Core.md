`KopiQueue.EntityFrameworkCore` connects KopiQueue to an app that uses EF Core. It does three things, and this page says where each is described:

| To | Use | Details |
|---|---|---|
| Insert a job in your `DbContext`'s transaction | `client.InsertAsync(args, db)` | [Inserting jobs](Inserting-Jobs#with-ef-core) |
| Start jobs as soon as EF Core commits | `AddKopiQueueCommitInterceptor()` | [Start jobs sooner after a commit](Inserting-Jobs#start-jobs-sooner-after-a-commit) |
| Create KopiQueue's tables in an EF Core migration | `AddKopiQueueSchema()` | [EF Core migrations](Schema-Migrations#ef-core-migrations) |

You don't need the package to use a `DbContext` inside a worker, or to use KopiQueue in an app that has EF Core.

## Install

Add the package next to the driver for your database:

```bash
dotnet add package KopiQueue.EntityFrameworkCore --version 1.0.0-rc.1
```

It works with both `KopiQueue.Npgsql` and `KopiQueue.SqlServer`. The `DbContext` must use the database that has KopiQueue's tables.

## Save data and its job together

```csharp
await using var transaction = await db.Database.BeginTransactionAsync();

db.Orders.Add(order);
await db.SaveChangesAsync();
await client.InsertAsync(new SendEmailArgs(order.Email, "order-placed"), db);

await transaction.CommitAsync();
```

- **Start the transaction yourself.** The one that `SaveChangesAsync` creates on its own has ended by the time you insert the job.
- **The job commits or rolls back with the order.** No worker can see it before the commit.
- **`InsertManyAsync` and `InsertManyFastAsync` take a `DbContext` too.**

This is the reason to keep jobs in your database: there's never an order without its email job, or a job for an order that wasn't saved. See [the delivery guarantee](Job-Lifecycle-and-Delivery#the-delivery-guarantee).

## Add the commit interceptor

```csharp
builder.Services.AddDbContext<ShopDb>(options => options
    .UseSqlServer(connectionString)
    .AddKopiQueueCommitInterceptor());
```

It matters most on SQL Server, where a job inserted in your transaction otherwise waits for the next poll. [Start jobs sooner after a commit](Inserting-Jobs#start-jobs-sooner-after-a-commit) says what it does on each database, and when it can't help.

## Create the tables in a migration

Add an empty migration for KopiQueue alone, and call `AddKopiQueueSchema` in `Up` and `RemoveKopiQueueSchema` in `Down`. [EF Core migrations](Schema-Migrations#ef-core-migrations) has the code, the version numbers for each database, and what to do if it fails on PostgreSQL.

- **KopiQueue's tables aren't part of your model.** The migration runs KopiQueue's own SQL, so `DbContext` has no entity for a job. To read or change jobs, use the [admin methods](Managing-Jobs).
- **Use one migration method.** If EF Core creates the tables, don't also use the `kopi` tool or `MigrateOnStartup` to change them. `kopi validate` is still fine as a [deployment check](Schema-Migrations#the-kopi-tool).

## Use a `DbContext` in a worker

Each job gets its own dependency injection scope, so a worker can take a scoped `DbContext` in its constructor:

```csharp
public sealed class ShipOrderWorker(ShopDb db) : Worker<ShipOrderArgs>
{
    public override async Task WorkAsync(Job<ShipOrderArgs> job, CancellationToken cancellationToken)
    {
        var order = await db.Orders.FindAsync([job.Args.OrderId], cancellationToken);
        if (order is null || order.ShippedAt is not null)
        {
            return; // Already done, or nothing to do: a second attempt changes nothing.
        }

        order.ShippedAt = DateTimeOffset.UtcNow;
        await db.SaveChangesAsync(cancellationToken);
    }
}
```

- **The worker's changes and the job's result aren't in one transaction.** The client saves the result after `WorkAsync` returns. If the process dies in between, the job runs again, so [make the worker idempotent](Jobs-and-Workers#make-workers-idempotent), as this one is by checking `ShippedAt`. Two overlapping attempts could still both pass that check; where that matters, let the database decide, with a unique constraint or a concurrency token.
- **Keep IDs in the args, not entities.** Load the entity in the worker, so the job sees its current state.

## Test it

`KopiQueue.Testing`'s assertions can look inside a transaction you haven't committed, which is how you check that your code inserts a job along with its data. See [Check which jobs were inserted](Testing#check-which-jobs-were-inserted).

## Limits

- **Native AOT isn't covered** for this package, because EF Core's own Native AOT support is experimental. See [Trimming and Native AOT](Jobs-and-Workers#trimming-and-native-aot).
- **The interceptor only sees commits made through EF Core.** If you commit the underlying `DbTransaction` directly, the jobs wait as if there were no interceptor.
- **EF Core migrations don't use KopiQueue's migration lock**, so don't run them at the same time as another migration method.

## A complete sample

[MinimalApi.EfCore](https://github.com/sujanto-gaws/KopiQueue/tree/main/samples/MinimalApi.EfCore) saves an order and its job in one EF Core transaction, and runs on either database.

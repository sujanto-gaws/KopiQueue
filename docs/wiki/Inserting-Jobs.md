Insert jobs with `IKopiClient`. In a hosted app, get it from dependency injection. An app that only inserts jobs doesn't need any queues or workers.

```csharp
var result = await client.InsertAsync(new SendEmailArgs("a@example.com", "welcome"));
Console.WriteLine(result.Job.Id);
```

## Options

```csharp
await client.InsertAsync(new SendEmailArgs("a@example.com", "welcome"), new InsertOptions
{
    Queue = "email",
    Priority = 2,
    ScheduledAt = DateTimeOffset.UtcNow.AddMinutes(5),
    Tags = ["welcome"],
});
```

| Option | Default | Notes |
|---|---|---|
| `Queue` | `default` | 1 to 127 characters: lower-case letters, digits, `_` and `-`, starting and ending with a letter or digit |
| `Priority` | 1 | From 1 (highest) to 4 (lowest) |
| `ScheduledAt` | Now | The earliest time the job can run |
| `MaxAttempts` | 25 | At least 1 |
| `Tags` | None | Each is 3 to 255 characters: letters, digits, `_` and `-`, starting and ending with a letter, digit or `_` |
| `Metadata` | Empty | A JSON object stored with the job, which you can [search by](Managing-Jobs#find-jobs) |
| `Unique` | Not unique | See [Unique jobs](Unique-Jobs) |

Letters and digits are ASCII only. Invalid options throw `ArgumentException`, and nothing is inserted.

**Scheduled jobs** can start a little after their time. The leader makes due jobs available every 5 seconds by default (`SchedulerInterval`), give or take 10%, so a job can wait up to 5.5 seconds. Then a client has to fetch it.

## In your own transaction

Pass your transaction, and the job commits or rolls back with the rest of your changes:

```csharp
await using var connection = await dataSource.OpenConnectionAsync();
await using var transaction = await connection.BeginTransactionAsync();

// ... save the order using the same transaction ...

await client.InsertAsync(new SendEmailArgs("a@example.com", "order-placed"), transaction);
await transaction.CommitAsync();
```

- **No worker can see the job until you commit.** If you roll back, it never existed.
- **The transaction stays yours.** KopiQueue never commits it or rolls it back.
- **Use your driver's transaction type:** `NpgsqlTransaction` for PostgreSQL or `SqlTransaction` for SQL Server. Any other type throws `ArgumentException`, and `null` throws too.
- **The transaction must be on the database that has KopiQueue's tables.**

## With EF Core

`KopiQueue.EntityFrameworkCore` inserts jobs in your `DbContext`'s current transaction. [EF Core](EF-Core) covers everything else the package does.

```csharp
await using var transaction = await db.Database.BeginTransactionAsync();

db.Orders.Add(order);
await db.SaveChangesAsync();
await client.InsertAsync(new SendEmailArgs(order.Email, "order-placed"), db);

await transaction.CommitAsync();
```

Start the transaction yourself, as in this example. The one that `SaveChangesAsync` creates on its own has already ended by the time you insert the job. `InsertManyAsync` and `InsertManyFastAsync` can take a `DbContext` too.

### Start jobs sooner after a commit

Add the commit interceptor, so the client that inserted the jobs fetches them as soon as EF Core commits:

```csharp
builder.Services.AddDbContext<ShopDb>(options => options
    .UseSqlServer(connectionString)
    .AddKopiQueueCommitInterceptor());
```

- **On SQL Server**, jobs inserted in your transaction otherwise wait for the next poll. The interceptor wakes only the client that inserted them, so it helps if that client also works their queue. Other clients still poll.
- **On PostgreSQL**, clients already get a notification, so the interceptor only saves a round trip.
- **It only sees commits made through EF Core.** If you commit the `DbTransaction` directly, the jobs wait as if there were no interceptor.

## Bulk inserts

```csharp
InsertRequest[] jobs =
[
    new(new SendEmailArgs("a@example.com", "news")),
    new(new SendEmailArgs("b@example.com", "news"), new InsertOptions { Priority = 3 }),
];

IReadOnlyList<InsertResult> results = await client.InsertManyAsync(jobs);
```

| Method | Returns | Unique jobs |
|---|---|---|
| `InsertManyAsync` | Every job, in the order you gave them | Yes |
| `InsertManyFastAsync` | The number of jobs inserted | No, throws `NotSupportedException` |

- **Each call is all or nothing.** If a job is invalid, the error gives its position, and nothing is inserted.
- **Both methods can use your transaction.** Pass it after the jobs: `InsertManyAsync(jobs, transaction)`.
- **`InsertManyFastAsync` doesn't read the jobs back.** It uses binary `COPY` on PostgreSQL and batched inserts on SQL Server.

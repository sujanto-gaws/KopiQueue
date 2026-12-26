`KopiQueue.Testing` helps you test your own code, and works with any test framework. Add it to your test project:

```bash
dotnet add package KopiQueue.Testing --version 1.0.0-rc.1
```

| To test | Use | Needs a database? |
|---|---|---|
| That your code inserts the right jobs | [`FakeKopiClient`](#test-without-a-database) and the [assertions](#check-which-jobs-were-inserted) | No |
| That jobs are inserted in your transaction | The [assertions](#check-which-jobs-were-inserted) with a real client | Yes |
| A worker | [`TestWorker`](#test-a-worker) | Optional |

## Check which jobs were inserted

```csharp
await using var transaction = await connection.BeginTransactionAsync();
await orders.PlaceAsync(order, transaction);

var job = await client.RequireInsertedAsync<SendEmailArgs>(j => j.Args.To == order.Email, transaction);
await client.RequireNotInsertedAsync<RefundArgs>(transaction: transaction);
```

| Method | Passes when |
|---|---|
| `RequireInsertedAsync` | Exactly one job of that kind matches. Other jobs of that kind are allowed |
| `RequireManyInsertedAsync` | Each expected job matches a different job, and there are no other jobs of those kinds. The order doesn't matter |
| `RequireNotInsertedAsync` | No job of that kind matches, or none exists if you don't give a condition |

To check several jobs at once:

```csharp
await client.RequireManyInsertedAsync(
[
    ExpectedJob.Of<SendEmailArgs>(j => j.Priority == 1),
    ExpectedJob.Of<SendEmailArgs>(),
    ExpectedJob.Of<AuditArgs>(),
]);
```

If a check fails, it throws `KopiAssertionException`, which lists up to 10 of the jobs it found. **That can include part of their args**, so don't use real personal data in your tests.

- **To check jobs you haven't committed, pass your transaction.** Without it, the checks can only see committed jobs. On SQL Server with `READ_COMMITTED_SNAPSHOT` off, they can also wait until your transaction ends, so your test might hang.
- **The checks see every job of those kinds**, including ones left by other tests. Roll back each test's transaction, or use a separate database or schema for each test.
- **They only work with `KopiClient` and `FakeKopiClient`**, not other implementations of `IKopiClient`.

## Test without a database

`FakeKopiClient` keeps jobs in memory. It also uses KopiQueue's real validation, JSON and insert middleware:

```csharp
var fake = new FakeKopiClient();
await fake.InsertAsync(new SendEmailArgs("a@example.com", "welcome"));

await fake.RequireInsertedAsync<SendEmailArgs>(j => j.Args.To == "a@example.com");
```

- **It can insert jobs, including unique ones**, get one with `JobGetAsync`, and accept event subscriptions. It doesn't run jobs or support other methods, such as listing, retrying or cancelling jobs.
- **It can't tell whether a transaction committed.** Jobs stay in the list even if you roll back. `Inserted` shows which transaction each job was given. To test commits and rollbacks, use a real database.

## Test a worker

`TestWorker` runs one job at a time, the same way a real client does. That includes middleware, timeouts, error handling and retry rules:

```csharp
var worker = TestWorker.Create(new SendEmailWorker(sender));
var result = await worker.WorkAsync(new SendEmailArgs("a@example.com", "welcome"));

if (result.Outcome != TestWorkOutcome.Completed)
{
    throw new InvalidOperationException("The job should have completed.", result.Exception);
}
```

`result` has the outcome, the job afterwards and any exception. The outcome is `Completed`, `Failed`, `Cancelled`, `Snoozed` or `Interrupted`.

To use your app's settings and a real database, pass your client and a transaction:

```csharp
var worker = TestWorker.Create<SendEmailArgs, SendEmailWorker>(client);

await using var transaction = await connection.BeginTransactionAsync();
var result = await worker.WorkAsync(new SendEmailArgs("a@example.com", "welcome"), transaction);
```

- **KopiQueue's changes to the job use your transaction**, so you can roll them back. **The worker's own changes don't**, unless it uses the same transaction.
- **To run a job you've already inserted**, use `WorkJobAsync`.
- **`Outcome` is how the attempt ended.** To see whether a failed job will be retried, check `result.Job.State`.

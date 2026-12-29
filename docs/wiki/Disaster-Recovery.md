KopiQueue keeps everything in your database, so your database's backup and failover plan is KopiQueue's too. This page says what each kind of failure does to your jobs, and what to do after a restore.

For a database that's briefly unreachable, see [The database is down](Troubleshooting#the-database-is-down). Nothing on this page is needed for that.

## What each failure does

| Failure | What happens to jobs | What to do |
|---|---|---|
| An app instance crashes or is killed | Its running jobs stay `Running`, are [rescued](Errors-Retries-and-Cancellation#stuck-jobs) and run again. If it led, another instance takes over within `LeaderTtl` | Nothing. Start a replacement |
| Every instance is down | Jobs wait in the table. Nothing is lost | Start them again. Due jobs then start together |
| The database is down, then back with all its data | Clients keep trying, hold their results, and carry on by themselves | [Don't restart the app](Troubleshooting#the-database-is-down) |
| A failover that loses nothing | As above, after clients reconnect | See [Failover](#failover) |
| A failover that loses the last transactions | As a restore to a slightly earlier time | See [After a restore](#after-a-restore) |
| A restore from a backup | The jobs are as they were at that time | See [After a restore](#after-a-restore) |

## What to back up

- **The database is all there is.** KopiQueue stores nothing outside [its tables](Architecture#whats-in-the-database), and an app instance holds nothing that outlives it. There's no separate KopiQueue backup.
- **Back up and restore KopiQueue's tables together with your own, to the same point in time.** A job [inserted in your transaction](Inserting-Jobs#in-your-own-transaction) belongs to the data it was committed with. If you restore one without the other, you get orders without their jobs, or jobs for orders that don't exist.
- **The leader table doesn't matter.** It holds only a lease of a few seconds, and the clients hold a new election whatever it contains.
- **Your settings aren't in the database.** The schema name, table prefix and client settings are in your app's configuration. A restored database needs the same schema and prefix.

## After a restore

A restore puts the tables back to an earlier time. KopiQueue doesn't know that it happened: it works on whatever the tables say. This is what they say, and what follows from it:

| In the restored database | What happens when the app starts |
|---|---|
| Jobs that finished after the backup | They're waiting again, and **run again** |
| Jobs inserted after the backup | They're gone, like the data committed with them |
| Jobs that were `Running` at the backup | No client is running them. They're rescued once `RescueStuckJobsAfter` has passed since their attempt started, and run again. A job with no timeout [stays `Running`](Errors-Retries-and-Cancellation#when-a-job-stays-running) |
| Scheduled jobs and retries that came due in the meantime | They all become available at the leader's first round, and start together |
| Periodic jobs | The new leader inserts the latest run if it might have been missed. It [doesn't catch up](Periodic-Jobs#when-the-leader-changes) on earlier runs |
| Finished jobs that are now older than their retention | The leader deletes them |
| [Unique jobs](Unique-Jobs) | The jobs that held a key at the backup hold it again |
| A [paused queue](Queues-and-Configuration#pause-and-resume-a-queue) | It's paused or not as it was at the backup |
| The schema version | It's the one from the backup. If you've upgraded KopiQueue since, [migrate](Schema-Migrations) before you start the app |
| The job ID counter | It continues from the backup's value, so **new jobs get IDs that lost jobs had**. See [Job IDs](#job-ids-after-a-restore) |

So the two things to prepare for are **jobs that run a second time**, and **work that was done outside the database** by jobs the restore has forgotten.

### Steps

1. **Stop every app instance** that uses the database, including those that only insert jobs.
2. **Restore the database**, with your tables and KopiQueue's at the same point in time.
3. **Check the schema:** `kopi validate`, with your `--provider`, `--schema` and `--table-prefix`. If it's out of date, migrate.
4. **Decide whether jobs may simply run again.** If your workers are [idempotent](Jobs-and-Workers#make-workers-idempotent), they may, and you can go to step 6.
5. **If not, pause before anything runs.** From a client that only inserts jobs, such as a small admin tool, call `QueuePauseAsync("*")`. The pause is saved in the database, and clients read it before their first fetch. Then look at what's waiting with [`JobListAsync`](Managing-Jobs#find-jobs), and cancel or delete the jobs that mustn't run again.
6. **Move the job ID counter forward** if anything outside the database remembers job IDs. See [below](#job-ids-after-a-restore).
7. **Start the instances**, and resume the queues if you paused them. Expect a burst: every job that came due while the database was away starts at once. Watch `kopi.job.queue_latency`.
8. **Reconcile with other systems.** Emails that were sent and payments that were taken after the backup aren't recorded in the restored database. Idempotency keys make the second attempt harmless. Where a job has no such key, you have to compare by hand.

### Job IDs after a restore

A job's ID comes from a counter in the database (a sequence on PostgreSQL, an identity column on SQL Server), and a restore takes the counter back too. A job inserted after the restore can then get the same ID as a different job that existed before it.

That matters if something outside the restored database remembers IDs:

- **Idempotency keys made from the job's ID.** A payment service that has seen `charge-1234` for the lost job treats the new job 1234 as a repeat, and doesn't charge.
- **Logs, traces and your own tables in another database** that refer to jobs by ID.

To avoid it, set the counter above every ID that was ever given out, before the app starts. Choose a number well above the highest ID you can find in your logs or in the other systems. With the default names, in a `queue` schema:

```sql
-- PostgreSQL
SELECT setval('queue.river_job_id_seq', 5000000);
```

```sql
-- SQL Server
DBCC CHECKIDENT ('queue.kopi_job', RESEED, 5000000);
```

The app's user doesn't have permission for either. On PostgreSQL, the migration user does, because it owns the sequence. On SQL Server, it takes the schema's owner or a member of `db_ddladmin`. These are the database's own commands, and KopiQueue only needs IDs to be unique within the table.

A key that also contains something of your own, such as `charge-{orderId}-{job.Id}`, doesn't depend on this.

## Failover

**PostgreSQL.** After a failover to a standby, maintenance pauses for one `LeaderTtl` and then carries on, and jobs that are already available keep running. **Your failover must fence the old primary**, or jobs can be worked from both servers. [Failover](PostgreSQL#failover) explains why, and what's tested.

**SQL Server.** The leader table is an ordinary table, so a replica has it. KopiQueue's tests don't cover a failover of an availability group or a failover cluster yet, so rehearse yours.

**If replication is asynchronous,** the new primary can be missing the last transactions that the old one committed. For KopiQueue that's a restore to a moment earlier: a few jobs finish twice, a few inserts are lost with their data, and the [job ID counter](#job-ids-after-a-restore) can go back by a few.

**After any failover,** check that clients have reconnected to a server that takes writes. A server that answers reads but refuses writes shows as `kopi.completions.oldest_age` growing and an unhealthy `kopiqueue-completer` check. See [The database is down](Troubleshooting#the-database-is-down).

## Moving to another server or region

To move on purpose, rather than after a failure:

1. **Stop the instances gracefully**, so that running jobs finish and their results are saved.
2. **Copy the database**, your tables and KopiQueue's together.
3. **Start the instances against the new database**, with the same schema and prefix.

Because nothing ran in between, no job runs twice and the ID counter is right.

## Rehearse it

A recovery plan that hasn't been tried isn't one. Before you depend on it:

- [ ] **Restore a backup into a test environment** and start your app against it. Check what runs again, and that nothing is charged, sent or shipped twice.
- [ ] **Time it.** How long the restore takes, and how long the burst of due jobs takes to clear with your `MaxWorkers`.
- [ ] **Try your failover** with jobs running, and check that the old primary can't be reached afterwards.
- [ ] **Check the alerts fire:** [`kopi.completions.oldest_age`, the health checks and the leader count](Running-in-Production#alerts).
- [ ] **Write down who does what**, including the pause in step 5 and the reconciliation in step 8, so nobody has to work it out during an incident.

KopiQueue's own tests cover crashes of the app and of PostgreSQL, and a PostgreSQL failover. They don't restore backups, so your rehearsal is the test of that.

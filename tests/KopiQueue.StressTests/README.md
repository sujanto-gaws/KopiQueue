# KopiQueue.StressTests

The stress and chaos suite (plan task 7.2, NFR-REL-01 to NFR-REL-06). A run starts several KopiQueue clients as separate processes and inserts a mixed workload for them. It kills the processes and their database sessions at random, drains the queues, and checks the invariants of [plan §7](../../docs/03-plan.md#7-test-strategy). It exits 0 if every invariant held, and 1 if any broke.

It is a console program, not an xUnit project, because a run lasts minutes in CI and 72 hours as the soak.

## Running it

```
dotnet build tests/KopiQueue.StressTests -c Release
dotnet tests/KopiQueue.StressTests/bin/Release/net10.0/KopiQueue.StressTests.dll run postgres --duration 20m --report report.md
dotnet tests/KopiQueue.StressTests/bin/Release/net10.0/KopiQueue.StressTests.dll run sqlserver --rcsi on --duration 20m
```

- **The server:** the run uses the test server in `KOPI_TEST_PG` or `KOPI_TEST_MSSQL`, the same variables as the tests. On PostgreSQL it makes a schema of its own, `kopi_stress_<run>`; on SQL Server, a database. Either is dropped afterwards unless you pass `--keep`.
- **Sessions it kills:** only its own. Each of its connections has an application name starting `kopi-stress-<run>-`, and only sessions with such a name are killed.
- **The report:** Markdown, on standard output and in `--report`.

| Option | Default | |
|---|---|---|
| `--duration` | `20m` | How long the workload and the faults run (`90s`, `20m`, `72h`). The drain and the checks follow. |
| `--nodes` | 4 | Client processes working at any time, apart from those killed and not yet restarted. At least 2. |
| `--rate` | 150 | Jobs inserted per second, on average. Inserters wait while more than 5,000 jobs are unfinished. |
| `--fault-every` | `4s` | The mean time between faults. Each wait is 50–150% of it. |
| `--seed` | random | Seeds the workload's and the faults' choices. The report gives the seed; timing still differs from run to run. |
| `--rcsi on` | off | SQL Server: READ_COMMITTED_SNAPSHOT on for the run's database (NFR-REL-06). |
| `--restart <command>` | none | A shell command that restarts the database server. Give it more than once to use several in turn, such as a clean restart and a crash. The run never restarts a server unless given a command, so give only one that restarts your test server. |
| `--restart-every` | `4m` | The mean time between restarts. Each wait is 75–125% of it. |
| `--keep` | | Keep the schema or database, to look at it. |
| `--check-the-checks` | | Breaks a rule on purpose, so the run must fail invariant 1 (below). |

PostgreSQL needs about 30 connections per node. Its default of 100 is enough for 3 nodes. CI starts it with `max_connections=400`.

## What a run does

- **Nodes:** each is this program in `node` mode, with its own KopiQueue client working three queues with 20, 10 and 4 workers. Each node has a 3 s job timeout, a 15 s rescue threshold, a 4 s leader lease and a 250 ms poll. A killed node is restarted 1–3 s later as a new client (`node<slot>-<n>`).
- **Health:** each node registers KopiQueue.Hosting's health checks (`AddHealthChecks().AddKopiQueue()`) on its own client, as an app would. It runs them every 500 ms, with a 2 s timeout, and reports each change of the overall status.
- **Workers:** each run of a job records its start and its end in a table of the suite's own, `stress_run`, with the node's clock. The job's args set what it does:
  - work for 0–100 ms, or sometimes 0.5–1.5 s;
  - fail its first one or two attempts;
  - fail every attempt, and be discarded after 3;
  - snooze once;
  - hang until its timeout cancels it;
  - cancel itself.
- **Inserts:** from three loops in the runner, with every path:
  - single inserts;
  - `InsertManyAsync` and `InsertManyFastAsync` batches;
  - batches in a caller's transaction, committed, or rolled back on purpose;
  - unique jobs over 20 keys;
  - `JobCancelAsync` of recent jobs.

  Each job has a number, so the runner knows which jobs it saw committed, which were rolled back, and which failed in a way that leaves it unknown.
- **Faults,** one every `--fault-every` on average:

  | Fault | Share |
  |---|---|
  | Kill a node's process outright (`kill -9`), half the time the leader's | 35% |
  | Kill one random session of the run (`pg_terminate_backend`, `KILL`) | 40% |
  | Kill every session of one node at once, as a network failure would | 25% |
- **Server restarts,** with `--restart`: the runner runs the command, then waits until the run's database answers again. Meanwhile, and for 15 s after, there are no other faults, and killed nodes wait to restart. The inserters go on, and their failures count as inserts that may or may not have committed. In CI, the restarts alternate between a clean stop (`docker stop`) and a crash (`docker kill`), each followed by 3 s down and `docker start`. For SQL Server, a restart stands in for a failover; task 7.4 tests a real one on Azure.
- **The drain:** when the time is up, the faults and inserts stop. Killed nodes are restarted, and the run waits until every job is finalised. It gives up after 3.5 minutes, which fails the run. The nodes are then stopped, and must stop by themselves.

## The invariants

| # | Invariant | How it's checked |
|---|---|---|
| 1 | No job runs on two clients at once | No attempt of a job ran twice, and no run of a job started while another was still going. A run left open by a killed node ended when the node was killed. |
| 2 | No job is lost, and each ends as it should | Every job seen committed is in the table and finalised: completed, or discarded if it always fails, or cancelled if it cancels itself. A job whose cancel was requested may end any way. No rolled-back job is in the table or ran. Every completed job has a run that succeeded. |
| 3 | `finalized_at` agrees with the state | One query over every job. |
| 4 | At most one leader at a time | From each node's log of gaining and losing leadership. Two terms may seem to overlap by at most 250 ms, because the nodes log just after the change. |
| 5 | No unique key is held by two jobs | Sampled every 2 s during the run, and at the end. |
| 6 | No client process crashed (NFR-REL-04) | A node that exits without being killed or stopped. |
| 7 | Clients report an outage, and recover from it (NFR-REL-04) | Through each restart of 1.5 s or more, every node that lived through it reported itself unhealthy, and was healthy again within 60 s of the server answering. A shorter outage can fall between two health checks, so it is counted, not checked. Every node was healthy when it was stopped. A restart command that fails fails the run. |

**Checking the checks.** `--check-the-checks` breaks one rule on purpose. A job that hangs ignores its cancellation and works 8 s, past its 3 s timeout, and jobs are rescued after 4 s. A rescued job then runs again while its first run goes on. KopiQueue allows this, because workers must stop when cancelled. The run must fail invariant 1.

CI checks this after every run, on each database, with a 90-second run. That run also gives `--restart "sleep 3"`, a 3-second "restart" that leaves the server up, long enough to be checked. No node goes unhealthy, so invariant 7 must fail too.

## In CI, and the soak

- **CI:** `.github/workflows/stress.yml` runs nightly for 20 minutes on PostgreSQL 18, and on SQL Server 2022 with READ_COMMITTED_SNAPSHOT off and on. It restarts the server about every 4 minutes. It also runs on demand, and for 4 minutes on pull requests that change the suite, with a restart about every 90 s.
- **The soak:** the 72 h soak per driver before GA (plan task 7.2) runs the same command with `--duration 72h`, on a machine with Docker, because a hosted job stops after 6 hours. The owner decided this on 2026-12-08. Its reports go in `docs/`.

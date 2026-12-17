# KopiQueue.StressTests

The stress and chaos suite (plan task 7.2, NFR-REL-01 to NFR-REL-06). A run starts several KopiQueue clients as separate processes and inserts a mixed workload for them. It kills the processes and their database sessions at random, and checks the invariants of [plan §7](../../docs/03-plan.md#7-test-strategy) as jobs finish. At the end it drains the queues and checks the rest. It exits 0 if every invariant held, and 1 if any broke.

It is a console program, not an xUnit project, because a run lasts minutes in CI and 72 hours as the soak.

## Running it

```
dotnet build tests/KopiQueue.StressTests -c Release
dotnet tests/KopiQueue.StressTests/bin/Release/net10.0/KopiQueue.StressTests.dll run postgres --duration 20m --report report.md
dotnet tests/KopiQueue.StressTests/bin/Release/net10.0/KopiQueue.StressTests.dll run sqlserver --rcsi on --duration 20m
```

- **The server:** the run uses the test server in `KOPI_TEST_PG` or `KOPI_TEST_MSSQL`, the same variables as the tests. On PostgreSQL it makes a schema of its own, `kopi_stress_<run>`; on SQL Server, a database. Either is dropped afterwards unless you pass `--keep`.
- **Sessions it kills:** only its own. Each of its connections has an application name starting `kopi-stress-<run>-`, and only sessions with such a name are killed.
- **The report:** Markdown, on standard output and in `--report`. With `--report`, the file is rewritten at each check during the run, so a long run's report shows its progress so far. A line on standard error sums up each check. The report names the commit the suite was built from, with `-dirty` if tracked files had changes that weren't committed.

| Option | Default | |
|---|---|---|
| `--duration` | `20m` | How long the workload and the faults run (`90s`, `20m`, `72h`). The drain and the checks follow. |
| `--nodes` | 4 | Client processes working at any time, apart from those killed and not yet restarted. At least 2. |
| `--steady` | 0 | How many of the nodes are never killed. They still lose sessions and go through restarts. On a long run, invariant 8 checks their memory. Fewer than `--nodes`. |
| `--rate` | 150 | Jobs inserted per second, on average. Inserters wait while more than 5,000 jobs are unfinished. |
| `--fault-every` | `4s` | The mean time between faults. Each wait is 50–150% of it. |
| `--seed` | random | Seeds the workload's and the faults' choices. The report gives the seed; timing still differs from run to run. |
| `--rcsi on` | off | SQL Server: READ_COMMITTED_SNAPSHOT on for the run's database (NFR-REL-06). |
| `--docker <container>` | none | Restarts the database server in this Docker container: in turn `docker stop` and `docker kill`, then `docker start` 3 s later. The runner runs `docker` itself, without a shell, so this works on Windows too. |
| `--restart <command>` | none | Instead of `--docker`, a shell command that restarts the database server. Give it more than once to use several in turn, such as a clean restart and a crash. The run never restarts a server unless given `--docker` or a command, so give only one that restarts your test server. |
| `--restart-every` | `4m` | The mean time between restarts. Each wait is 75–125% of it. |
| `--check-every` | `10m` | How often the run checks the jobs that finished, and then forgets them. |
| `--retention` | `2h` | How long the nodes keep a finished job before their job cleaner deletes it. At least twice `--check-every` plus 6 minutes, so the run checks every job before it goes. |
| `--keep` | | Keep the schema or database, to look at it. |
| `--check-the-checks` | | Breaks a rule on purpose, so the run must fail invariant 1 (below). |

PostgreSQL needs about 30 connections per node. Its default of 100 is enough for 3 nodes. CI starts it with `max_connections=400`.

## What a run does

- **Nodes:** each is this program in `node` mode, with its own KopiQueue client working three queues with 20, 10 and 4 workers. Each node has a 3 s job timeout, a 15 s rescue threshold, a 4 s leader lease, a 250 ms poll and the `--retention` for every finished state. A killed node is restarted 1–3 s later as a new client (`node<slot>-<n>`). Each node reports its working set and managed heap every minute.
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
- **Server restarts,** with `--docker` or `--restart`: the runner restarts the server, then waits until the run's database answers again. Meanwhile, and for 15 s after, there are no other faults, and killed nodes wait to restart. The inserters go on, and their failures count as inserts that may or may not have committed. CI and the soak use `--docker`, which alternates a clean stop (`docker stop`) and a crash (`docker kill`), each followed by 3 s down and `docker start`. If the server doesn't answer within 5 minutes of a restart, the run stops there: it writes its report, with the reason, and exits 1. The container must therefore publish a fixed port (`-p 5432:5432`). With `-p 127.0.0.1::5432`, Docker picks a new port each time the container starts, and the run can't find the server again. For SQL Server, a restart stands in for a failover; task 7.4 tests a real one on Azure.
- **The checks, as the run goes:** every `--check-every`, the run checks each job that finished at least a minute before and hasn't been checked, with all its runs. It then deletes those runs from `stress_run`. A job one of whose runs a live node hasn't recorded the end of yet waits for the next check, for up to 10 minutes. So a run of any length holds only a few minutes of jobs, in memory and in `stress_run`, and the nodes' job cleaner deletes checked jobs from KopiQueue's table. The run keeps a byte for each job number, about 40 MB for a 72-hour soak. A check that fails, as during a restart, is tried again 30 s later.
- **The drain:** when the time is up, the faults and inserts stop. Killed nodes are restarted, and the run waits until every job is finalised. It gives up after 3.5 minutes, which fails the run. The nodes are then stopped, and must stop by themselves. A last check then covers every job left.

## The invariants

| # | Invariant | How it's checked |
|---|---|---|
| 1 | No job runs on two clients at once | Checked for each job once it has finished. No attempt of a job ran twice, and no run of a job started while another was still going. A run left open by a killed node ended when the node was killed. A run recorded after its job was checked is counted, not checked. |
| 2 | No job is lost, and each ends as it should | Every job seen committed was checked finished, or is in the table at the end: completed, or discarded if it always fails, or cancelled if it cancels itself. A job whose cancel was requested may end any way. No rolled-back job is in the table or ran. Every completed job has a run that succeeded. No job is unfinished after the drain. |
| 3 | `finalized_at` agrees with the state | One query over every job in the table, at each check. |
| 4 | At most one leader at a time | From each node's log of gaining and losing leadership. Two terms may seem to overlap by at most 250 ms, because the nodes log just after the change. |
| 5 | No unique key is held by two jobs | Sampled every 2 s during the run, and at the end. |
| 6 | No client process crashed (NFR-REL-04) | A node that exits without being killed or stopped. |
| 7 | Clients report an outage, and recover from it (NFR-REL-04) | Through each restart of 1.5 s or more, every node that lived through it reported itself unhealthy, and was healthy again within 60 s of the server answering. A shorter outage can fall between two health checks, so it is counted, not checked. Every node was healthy when it was stopped. A restart command that fails fails the run. |
| 8 | A long-running client doesn't leak memory | For each node that ran 4 hours or more: the median of its managed heap in its last hour is no more than 1.5 times, or 64 MB more than, the median in its second hour. The first hour is warm-up. Only `--steady` nodes live that long. |

**Checking the checks.** `--check-the-checks` breaks one rule on purpose. A job that hangs ignores its cancellation and works 8 s, past its 3 s timeout, and jobs are rescued after 4 s. A rescued job then runs again while its first run goes on. KopiQueue allows this, because workers must stop when cancelled. The run must fail invariant 1.

CI checks this after every run, on each database, with a run of 3 minutes that checks every 20 s. One of the checks during the run must find the double runs, not only the last one. That run also gives `--restart "sleep 3"`, a 3-second "restart" that leaves the server up, long enough to be checked. No node goes unhealthy, so invariant 7 must fail too.

## In CI, and the soak

- **CI:** `.github/workflows/stress.yml` runs nightly for 20 minutes on PostgreSQL 18, and on SQL Server 2022 with READ_COMMITTED_SNAPSHOT off and on. It restarts the server about every 4 minutes. It also runs on demand, and for 4 minutes on pull requests that change the suite, with a restart about every 90 s.
  It also runs `soak.sh` itself on each database, for 4 minutes with a restart about every minute, to test the script.
  It checks every minute on pull requests and every 2 minutes nightly. Nightly, the nodes keep finished jobs 10 minutes, so their job cleaner deletes them during the run, and the checks run against it.
- **The soak:** the 72 h soak per driver before GA (plan task 7.2, NFR-REL acceptance: "3 clients, mixed workload, random process kills") runs on a machine with Docker, because a hosted job stops after 6 hours. The owner decided this on 2026-12-08. Its reports go in `docs/`.

  ```
  tests/KopiQueue.StressTests/soak.sh postgres
  tests/KopiQueue.StressTests/soak.sh sqlserver
  ```

  Commit first, so that the report names the commit tested, and try `--duration 1h` before the 72 hours: it goes through about three restarts. The report counts only if its title says `passed`; while the run goes on, it says `in progress`.

  The script starts a throwaway container on a free port, which the container keeps through restarts, runs the suite for 72 hours with 3 nodes, one of them never killed, and a restart about every 20 minutes, then removes the container. It touches no other database. More options go to the runner and win over the script's, such as `--rcsi on` or `--duration 1h` for a trial. The two can run at once. SQL Server's container needs at least 2 GB of memory.

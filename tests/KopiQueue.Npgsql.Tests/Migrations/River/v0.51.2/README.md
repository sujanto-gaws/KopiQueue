# River v0.51.2 goldens

What River v0.51.2 does, recorded once and kept as fixed data (plan task 7.3, NFR-COMP-05, acceptance criterion 6). KopiQueue's tests compare against these files and never run River (ADR-008, CONTRIBUTING.md). Never regenerate them by running River.

| File | What | Recorded from | Checked by |
|---|---|---|---|
| `up-1.txt` … `up-8.txt`, `down-2.txt`, `down-3.txt` | The catalog after migrating up to each version, and the two down states that differ from the up ones | River's CLI, black-box. CI compared KopiQueue's migrations with River's until 36f3d90 | `RiverMainLineTests` |
| `state-bitmask.txt` | `river_job_state_in_bitmask` for every mask and state | KopiQueue's version 6 at 36f3d90, where CI required it to equal River's | `RiverMainLineTests` |
| `unique-keys.jsonl` | 22 unique keys River computed, with their inputs | River, black-box, in spike 0.8 (moved here from `spikes/RiverSchema/golden` in task 7.3) | `UniqueKeyTests` (unit tests). `NpgsqlUniqueTests` stores two of the keys, copied into the test |
| `notifications.txt` | Channels and payloads of `river_insert`, `river_leadership` and `river_control` | KopiQueue at 36f3d90, except the River-only burst sections. See below | `RiverGoldenTests` |
| `job-outcomes.txt` | The job row each way an attempt can end: completed, failed and retried, failed on the last attempt and discarded, snoozed, cancelled | KopiQueue at 36f3d90, except the cancelled error. See below | `RiverGoldenTests` |
| `queue-trace.txt` | Queue rows and control notifications after pause, resume and update | KopiQueue at 36f3d90 | `RiverGoldenTests` |

## How the last three were recorded (task 7.3)

Until 36f3d90, `Compat/RiverInteropTests` ran a River v0.51.2 client beside KopiQueue in CI and required both to give the same results. So at that commit, KopiQueue's results were River's, except where the suite allowed a difference. Task 7.3 recorded them from KopiQueue alone:

1. A worktree at 36f3d90, with the River harness removed (`Compat/RiverHarness.cs`, `Compat/RiverInteropTests.cs`, `tests/compat/go`), so nothing could run River.
2. A recorder test there, `Compat/GoldenRecorder`, ran KopiQueue's half of each interop test, with the same steps, the same worker and the same normalisation, and wrote what it saw. It was not committed.
3. The output was copied here, with these edits by hand:
   - **Payloads** in `notifications.txt` are written as canonical JSON. KopiQueue sent `{"queue": "compat"}` and `{"leader_id" : "kopi-compat", "action" : "resigned"}`; the client id is written `<client_id>`.
   - **The burst sections** of `notifications.txt` are River's alone. They come from the assertions of the removed `An_insert_only_River_client_notifies_at_most_once_per_queue_in_a_burst`: three inserts in quick succession gave one notification, a later insert one, and an insert into another queue one. KopiQueue doesn't throttle across insert calls.
   - **The cancelled job's error** in `job-outcomes.txt` is River's form, `JobCancelError: compat cancel`. The interop suite allowed this one difference ("left for the clean-room rewrite of the executor", #111–#113), and KopiQueue still stores `compat cancel`. `RiverGoldenTests` marks the case as a known difference: it fails once KopiQueue matches, so the mark can be removed.

The interop suite compared these fields of a job row, and so do the goldens: state, attempt, max attempts, when it is scheduled, whether it is finalized, `metadata.snoozes`, and each error's attempt and text. Other fields, such as `attempted_by` and each error's time and trace, were not compared with River's and aren't recorded.

## Known differences

`RiverGoldenTests` checks these as differences, so a change either way shows up:

- **A cancelled job's error:** River stores `JobCancelError: <reason>`, KopiQueue `<reason>`. Not yet decided. The test fails once KopiQueue matches River.
- **The leader's row after it resigns:** a River leader deletes its `river_leader` row when it stops. So did KopiQueue at 36f3d90. Since #240, KopiQueue expires its lease and keeps the row, so that an empty table means a crash. The resignation notification is unchanged. The test checks that nobody holds the lease and that the row is kept. That a River follower takes over an expired row as it would an empty table follows from the lease rules, but River hasn't been run against it (ADR-008).

## A new pinned River version

Derive the changes from River's documentation and changelog, and edit the goldens by hand in a reviewed pull request that says where each change came from. Put them in a new folder named for the version, and change `RiverMainLineTests.PinnedVersion`.

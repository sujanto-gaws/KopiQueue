-- Version 2 of the main line: two changes that make writing jobs cheaper (design section 4.4).
--
-- 1. It removes the ISJSON checks on the job's args, metadata and tags and on the queue's metadata (plan task 7.8). They
--    were the only checks that parse anything, and the checks took 20-27% of a bulk insert's server CPU (M7 benchmarks,
--    docs/benchmarks/sqlserver-m7.md). KopiQueue writes these columns only from its JSON serializer, and they're read
--    back by deserialising them, so invalid JSON written by another tool fails when the row is read, not when it's
--    written. Removing a check changes only metadata, so it's quick.
--
-- 2. It spreads the two job indexes that every job adds to at one end over 8 shards (#223).
--
--    A fetch adds each job it takes to the running index, keyed by attempted_at, which is now; a completion adds each job
--    to the finalised index, keyed by finalized_at, also now. So every fetch and every completion wrote to the last
--    pages of these two indexes, and concurrent sessions queued on those pages' latches (PAGELATCH_EX): under load, that
--    capped throughput however many sessions fetched. Leading both keys with a shard gives each index 8 ends instead of
--    one.
--
--    The shard is a block of 64 consecutive IDs, taken modulo 8, not the ID modulo 8: a fetch takes jobs that were
--    inserted together, mostly with consecutive IDs, so its jobs fall in one or two shards and it writes to one or two
--    ends, not to all 8. The column is computed and not persisted: the table's rows don't grow, only the two indexes
--    store it. The rescuer and the job cleaner seek each shard and merge the results, oldest first as before.
--
--    Rebuilding the two indexes reads every running and every finalised job, and blocks writes to the job table
--    meanwhile. Statements of KopiQueue versions before this one name the old keys in FORCESEEK hints, so their rescuer
--    and job cleaner fail against this version: upgrade every client, or migrate down to version 1 before running an
--    older one.

ALTER TABLE {{schema}}{{prefix}}job DROP CONSTRAINT {{prefix}}job_args_json, {{prefix}}job_metadata_json, {{prefix}}job_tags_json;

ALTER TABLE {{schema}}{{prefix}}queue DROP CONSTRAINT {{prefix}}queue_metadata_json;

ALTER TABLE {{schema}}{{prefix}}job ADD shard AS CAST((id / 64) % 8 AS tinyint);
GO

DROP INDEX {{prefix}}job_running_idx ON {{schema}}{{prefix}}job;

-- Rescuer: running jobs by when they were attempted, in each shard.
CREATE INDEX {{prefix}}job_running_idx ON {{schema}}{{prefix}}job (shard, attempted_at)
  WHERE state = 'running';

DROP INDEX {{prefix}}job_finalized_idx ON {{schema}}{{prefix}}job;

-- Job cleaner: finalised jobs by state and age, in each shard.
CREATE INDEX {{prefix}}job_finalized_idx ON {{schema}}{{prefix}}job (state, shard, finalized_at)
  WHERE finalized_at IS NOT NULL;

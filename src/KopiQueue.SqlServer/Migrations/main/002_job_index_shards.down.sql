-- Puts back version 1's running and finalised indexes, without shards, and removes the shard column.

DROP INDEX {{prefix}}job_finalized_idx ON {{schema}}{{prefix}}job;

CREATE INDEX {{prefix}}job_finalized_idx ON {{schema}}{{prefix}}job (state, finalized_at)
  WHERE finalized_at IS NOT NULL;

DROP INDEX {{prefix}}job_running_idx ON {{schema}}{{prefix}}job;

CREATE INDEX {{prefix}}job_running_idx ON {{schema}}{{prefix}}job (attempted_at)
  WHERE state = 'running';
GO

ALTER TABLE {{schema}}{{prefix}}job DROP COLUMN shard;

-- Puts back version 1's running and finalised indexes, without shards, removes the shard column, and puts back the
-- ISJSON checks. The checks read every job and queue, and fail if a row's JSON isn't valid: fix or delete such rows first.

DROP INDEX {{prefix}}job_finalized_idx ON {{schema}}{{prefix}}job;

CREATE INDEX {{prefix}}job_finalized_idx ON {{schema}}{{prefix}}job (state, finalized_at)
  WHERE finalized_at IS NOT NULL;

DROP INDEX {{prefix}}job_running_idx ON {{schema}}{{prefix}}job;

CREATE INDEX {{prefix}}job_running_idx ON {{schema}}{{prefix}}job (attempted_at)
  WHERE state = 'running';
GO

ALTER TABLE {{schema}}{{prefix}}job DROP COLUMN shard;
GO

ALTER TABLE {{schema}}{{prefix}}job WITH CHECK ADD
  CONSTRAINT {{prefix}}job_args_json CHECK (ISJSON(args) = 1),
  CONSTRAINT {{prefix}}job_metadata_json CHECK (ISJSON(metadata) = 1),
  CONSTRAINT {{prefix}}job_tags_json CHECK (ISJSON(tags) = 1);

ALTER TABLE {{schema}}{{prefix}}queue WITH CHECK ADD CONSTRAINT {{prefix}}queue_metadata_json CHECK (ISJSON(metadata) = 1);

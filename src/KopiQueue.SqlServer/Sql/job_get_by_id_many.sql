-- Reads the jobs of @ids, a JSON array of up to 1,000 ids: the given jobs that a job_set_state_if_running_many.sql
-- statement did not change. Jobs that don't exist are left out. The columns are the job column list every job statement
-- returns (SqlServerExecutor.ReadJob); the driver sorts the rows.
-- FORCESEEK: a scan of a small table would wait for jobs that other transactions hold, with READ_COMMITTED_SNAPSHOT off.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

SELECT
    j.id, j.kind, j.queue, j.state, j.priority, j.args, j.metadata, j.tags, j.attempt, j.max_attempts,
    j.attempted_at, j.attempted_by, j.errors, j.created_at, j.scheduled_at, j.finalized_at
FROM {{schema}}{{prefix}}job AS j WITH (FORCESEEK ({{prefix}}job_pk (id)))
WHERE j.id IN (SELECT i.id FROM OPENJSON(@ids) WITH (id bigint '$') AS i);

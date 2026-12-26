-- Starts job $1 for client $2, for the worker test harness (FR-TST-02, design §11.1). An available or scheduled job
-- changes as job_get_available.sql would change it, whether or not it is due; a job in another state is left alone and
-- no row comes back. attempted_by keeps the newest $3 entries. attempted_at always moves forward, as in
-- job_get_available.sql.
UPDATE {{schema}}{{prefix}}job AS j
SET state        = 'running',
    attempt      = j.attempt + 1,
    attempted_at = greatest(now(), j.attempted_at + interval '1 microsecond'),
    attempted_by = (coalesce(j.attempted_by, '{}'::text[]) || $2::text)[greatest(1, coalesce(cardinality(j.attempted_by), 0) + 2 - $3::integer):]
WHERE j.id = $1 AND j.state IN ('available', 'scheduled')
RETURNING
    j.id, j.kind, j.queue, j.state::text, j.priority, j.args::text, j.metadata::text, j.tags::text[], j.attempt, j.max_attempts,
    j.attempted_at, j.attempted_by, j.errors::text[], j.created_at, j.scheduled_at, j.finalized_at;

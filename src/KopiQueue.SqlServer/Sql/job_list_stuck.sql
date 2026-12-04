-- The rescuer's candidates (design §5.7, FR-MNT-03): up to @max running jobs whose attempt started more than the
-- stuck period (@stuck_s seconds plus @stuck_us microseconds) before the database's now, oldest attempt first. Nothing
-- is locked: the rescue that follows checks each job again, and rows another transaction holds, such as a job being
-- completed, are skipped rather than waited for. The database's now comes back as the last column, also on the single
-- row of nulls returned when nothing is stuck.
-- The running index leads with a shard (version 2, #223): each of its 8 shards gives the IDs of its oldest @max, from
-- the index alone, and the oldest @max of those are read from the table, checked again in case they changed since.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
DECLARE @cutoff datetime2(6) = DATEADD(microsecond, -@stuck_us, DATEADD(second, -@stuck_s, @now));

SELECT
    j.id, j.kind, j.queue, j.state, j.priority, j.args, j.metadata, j.tags, j.attempt, j.max_attempts,
    j.attempted_at, j.attempted_by, j.errors, j.created_at, j.scheduled_at, j.finalized_at,
    c.now
FROM (SELECT @now AS now) AS c
OUTER APPLY (
    SELECT TOP (@max) jr.*
    FROM (
        SELECT TOP (@max) r.id
        FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7)) AS s (shard)
        CROSS APPLY (
            SELECT TOP (@max) x.id, x.attempted_at
            FROM {{schema}}{{prefix}}job AS x WITH (READPAST, FORCESEEK ({{prefix}}job_running_idx (shard, attempted_at)))
            WHERE x.state = 'running'
              AND x.shard = s.shard
              AND x.attempted_at < @cutoff
            ORDER BY x.attempted_at, x.id
        ) AS r
        ORDER BY r.attempted_at, r.id
    ) AS stuck
    INNER LOOP JOIN {{schema}}{{prefix}}job AS jr WITH (READPAST, FORCESEEK ({{prefix}}job_pk (id))) ON jr.id = stuck.id
    WHERE jr.state = 'running'
      AND jr.attempted_at < @cutoff
    ORDER BY jr.attempted_at, jr.id
) AS j
ORDER BY j.attempted_at, j.id;

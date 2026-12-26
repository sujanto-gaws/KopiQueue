-- The rescuer's candidates (design §5.7, FR-MNT-03): up to @max running jobs whose attempt started more than the
-- stuck period (@stuck_s seconds plus @stuck_us microseconds) before the database's now, oldest attempt first. Nothing
-- is locked: the rescue that follows checks each job again, and rows another transaction holds, such as a job being
-- completed, are skipped rather than waited for. The database's now comes back as the last column, also on the single
-- row of nulls returned when nothing is stuck.
-- The running index leads with a shard (version 2, #223): each of its 8 shards gives the IDs of its oldest @max, from
-- the index alone, and the oldest @max of those are read from the table, checked again in case they changed since.
-- @after_at and @after_id are the attempted_at and id of the last job of the page before, to list the jobs after it;
-- a null @after_at lists from the oldest. The rescuer reads every candidate this way, so jobs it leaves alone (a
-- longer timeout, or none) can't keep it from the stuck ones behind them.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
DECLARE @cutoff datetime2(6) = DATEADD(microsecond, -@stuck_us, DATEADD(second, -@stuck_s, @now));
DECLARE @from_at datetime2(6) = ISNULL(@after_at, CONVERT(datetime2(6), '0001-01-01T00:00:00', 126));
DECLARE @from_id bigint = ISNULL(@after_id, 0); -- counts only among jobs whose attempted_at is @from_at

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
              AND x.attempted_at >= @from_at
              AND (x.attempted_at > @from_at OR x.id > @from_id)
            ORDER BY x.attempted_at, x.id
        ) AS r
        ORDER BY r.attempted_at, r.id
    ) AS stuck
    INNER LOOP JOIN {{schema}}{{prefix}}job AS jr WITH (READPAST, FORCESEEK ({{prefix}}job_pk (id))) ON jr.id = stuck.id
    WHERE jr.state = 'running'
      AND jr.attempted_at < @cutoff
      AND (jr.attempted_at > @from_at OR (jr.attempted_at = @from_at AND jr.id > @from_id))
    ORDER BY jr.attempted_at, jr.id
) AS j
ORDER BY j.attempted_at, j.id;

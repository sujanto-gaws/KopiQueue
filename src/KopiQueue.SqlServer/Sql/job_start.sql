-- Starts job @id for client @client_id, for the worker test harness (FR-TST-02, design §11.1). An available or scheduled
-- job changes as job_get_available.sql would change it, whether or not it is due; a job in another state is left alone
-- and no row comes back. attempted_by keeps the newest @max_attempted_by entries.
-- attempted_at always moves forward, as in job_get_available.sql.
-- A pooled session may have kept SNAPSHOT, which would fail on a row changed since; the SET lasts only for this batch.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

UPDATE {{schema}}{{prefix}}job
SET state        = 'running',
    attempt      = attempt + 1,
    attempted_at = CASE
        WHEN attempted_at >= CAST(SYSUTCDATETIME() AS datetime2(6)) THEN DATEADD(microsecond, 1, attempted_at)
        ELSE SYSUTCDATETIME()
    END,
    attempted_by = CASE
        WHEN attempted_by IS NULL THEN N'["' + STRING_ESCAPE(@client_id, 'json') + N'"]'
        ELSE (
            SELECT N'[' + STRING_AGG(CAST(e.v AS nvarchar(max)), N',') WITHIN GROUP (ORDER BY e.k) + N']'
            FROM (
                SELECT x.k, x.v, ROW_NUMBER() OVER (ORDER BY x.k DESC) AS newest
                FROM (
                    SELECT CAST(a.[key] AS int) AS k, N'"' + STRING_ESCAPE(a.[value], 'json') + N'"' AS v
                    FROM OPENJSON(attempted_by) AS a
                    UNION ALL
                    SELECT 2147483647, N'"' + STRING_ESCAPE(@client_id, 'json') + N'"'
                ) AS x
            ) AS e
            WHERE e.newest <= @max_attempted_by
        )
    END
OUTPUT
    inserted.id, inserted.kind, inserted.queue, inserted.state, inserted.priority, inserted.args, inserted.metadata,
    inserted.tags, inserted.attempt, inserted.max_attempts, inserted.attempted_at, inserted.attempted_by,
    inserted.errors, inserted.created_at, inserted.scheduled_at, inserted.finalized_at
WHERE id = @id AND state IN ('available', 'scheduled');

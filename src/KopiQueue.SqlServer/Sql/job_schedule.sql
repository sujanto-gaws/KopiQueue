-- One statement of the scheduler's batch (design §5.7, §8.1, FR-SCH-01, FR-MNT-02), with the semantics of the PostgreSQL
-- driver's statement. The driver runs it in a transaction, the caller's or its own, so the due rows stay locked from the
-- read to the update. A batch larger than 1,000 runs as several statements, each continuing after the last due position
-- of the one before (@after_at, @after_id; null for the first), so jobs a statement leaves alone are not read again.
-- @max the most due jobs, @error the error message for a unique conflict, @scope the unique-key lock scope.
--
-- Up to @max scheduled and retryable jobs that are due by the database's clock, most overdue first, become available.
-- Rows another transaction holds are skipped, never waited for. Nothing else about a promoted job changes.
--
-- Unique jobs (design §5.6): a due job "enters" its key's slot on promotion when its unique states include available
-- but not its current state, which for a valid set (FR-UNQ-04) means a retryable job whose states leave out retryable.
-- Its key's lock is taken first, in key order as inserts take theirs, so an insert of the same key cannot slip in
-- between the check and the update. It conflicts if another job holds the key (unique_slot = 0), or if a more overdue
-- job of the batch enters with the same key. A conflicting job is discarded instead: it cannot be retried. It gets
-- finalized_at and one error, in the format the executor writes. One whose states include discarded would conflict
-- either way, so it is left as it is until the slot is free.
--
-- The due jobs and the conflicting ones are kept in JSON variables, not table variables: a table variable is a tempdb
-- object created on every run, and concurrent creations contend on tempdb's system pages (#219).
--
-- Returns every due job: id, queue, state, scheduled_at, and whether it changed (a job left as it is has 0).
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
DECLARE @now_json nvarchar(40) = CONVERT(nvarchar(30), @now, 126) + N'Z';

-- i id, s scheduled_at, k the unique key as 64 hex digits, e entering (1 or 0), d keeps discarded (1 or 0).
DECLARE @due nvarchar(max);
SET @due = (
    SELECT TOP (@max)
        j.id AS i,
        j.scheduled_at AS s,
        CONVERT(char(64), j.unique_key, 2) AS k,
        CASE
            WHEN j.unique_key IS NOT NULL AND j.unique_states IS NOT NULL
             AND (j.unique_states & 1) <> 0
             AND (j.unique_states & CASE j.state WHEN 'retryable' THEN 32 ELSE 128 END) = 0
            THEN 1 ELSE 0
        END AS e,
        CASE WHEN (ISNULL(j.unique_states, 0) & 8) <> 0 THEN 1 ELSE 0 END AS d
    FROM {{schema}}{{prefix}}job AS j WITH (UPDLOCK, READPAST, ROWLOCK, FORCESEEK ({{prefix}}job_schedule_idx (scheduled_at)))
    WHERE j.state IN ('retryable', 'scheduled')
      AND j.scheduled_at <= @now
      AND j.scheduled_at >= ISNULL(@after_at, '0001-01-01')
      AND (@after_id IS NULL OR j.scheduled_at > @after_at OR j.id > @after_id)
    ORDER BY j.scheduled_at, j.id
    FOR JSON PATH);

-- The entering keys, distinct and in key order, as one string of 64 hex digits each.
DECLARE @entering_keys varchar(max) = (
    SELECT STRING_AGG(CAST(k.k AS varchar(max)), '') WITHIN GROUP (ORDER BY k.k)
    FROM (
        SELECT DISTINCT d.k COLLATE Latin1_General_100_BIN2 AS k
        FROM OPENJSON(@due) WITH (k char(64) '$.k', e int '$.e') AS d
        WHERE d.e = 1
    ) AS k);
DECLARE @at int = 1;
DECLARE @unique_lock_resource nvarchar(255);
DECLARE @unique_lock_result int;
WHILE @at <= DATALENGTH(@entering_keys)
BEGIN
    SET @unique_lock_resource = N'kopi_unique:' + @scope + N':' + SUBSTRING(@entering_keys, @at, 64);
    EXEC @unique_lock_result = sys.sp_getapplock
        @Resource = @unique_lock_resource, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = -1;
    IF @unique_lock_result < 0
        THROW 50001, N'KopiQueue could not take a unique-key lock: sp_getapplock failed, for example as a deadlock victim.', 1;
    SET @at += 64;
END;

-- i id, d keeps discarded (1 or 0). Only entering jobs conflict, so without any this is left null.
DECLARE @conflicting nvarchar(max);
IF @entering_keys IS NOT NULL
    SET @conflicting = (
        SELECT e.id AS i, e.keeps_discarded AS d
        FROM (
            SELECT
                d.id, d.keeps_discarded, CONVERT(varbinary(32), d.k, 2) AS unique_key,
                ROW_NUMBER() OVER (PARTITION BY d.k ORDER BY d.scheduled_at, d.id) AS place
            FROM OPENJSON(@due) WITH (id bigint '$.i', scheduled_at datetime2(6) '$.s', k char(64) '$.k', e int '$.e', keeps_discarded int '$.d') AS d
            WHERE d.e = 1
        ) AS e
        WHERE e.place > 1
           OR EXISTS (
               SELECT 1
               FROM {{schema}}{{prefix}}job AS holder WITH (READCOMMITTEDLOCK, FORCESEEK ({{prefix}}job_unique_idx (unique_key, unique_slot)))
               WHERE holder.unique_key = e.unique_key AND holder.unique_slot = 0
                 AND holder.unique_key IS NOT NULL -- the unique index's filter, which FORCESEEK needs stated
           )
        FOR JSON PATH);

UPDATE j
SET state = CASE WHEN c.id IS NULL THEN 'available' ELSE 'discarded' END,
    finalized_at = CASE WHEN c.id IS NULL THEN j.finalized_at ELSE @now END,
    errors = CASE
        WHEN c.id IS NULL THEN j.errors
        ELSE JSON_MODIFY(ISNULL(j.errors, N'[]'), 'append $', JSON_QUERY((
            SELECT @now_json AS [at], j.attempt AS [attempt], @error AS [error], N'' AS [trace]
            FOR JSON PATH, WITHOUT_ARRAY_WRAPPER)))
    END
OUTPUT inserted.id, inserted.queue, inserted.state, inserted.scheduled_at, CAST(1 AS bit)
FROM OPENJSON(@due) WITH (id bigint '$.i') AS d
INNER LOOP JOIN {{schema}}{{prefix}}job AS j WITH (FORCESEEK ({{prefix}}job_pk (id))) ON j.id = d.id
LEFT JOIN OPENJSON(@conflicting) WITH (id bigint '$.i', keeps_discarded int '$.d') AS c ON c.id = d.id
WHERE c.id IS NULL OR c.keeps_discarded = 0;

IF @conflicting IS NOT NULL
    SELECT j.id, j.queue, j.state, j.scheduled_at, CAST(0 AS bit)
    FROM OPENJSON(@conflicting) WITH (id bigint '$.i', keeps_discarded int '$.d') AS c
    INNER LOOP JOIN {{schema}}{{prefix}}job AS j WITH (FORCESEEK ({{prefix}}job_pk (id))) ON j.id = c.id
    WHERE c.keeps_discarded = 1;

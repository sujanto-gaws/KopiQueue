-- Inserts up to 1,000 jobs, some of them unique (design §5.6, §8.1, FR-UNQ-02, FR-UNQ-03, ADR-011). The driver runs it
-- after job_unique_lock.sql, in one transaction, so every key of the batch is locked. @jobs is the array of
-- job_insert_many.sql, plus "uk" (the unique key as 64 hex digits) and "us" (the unique-states bitmask) for unique jobs.
-- The driver sends each key at most once per batch.
-- A unique job whose key a job in one of its own unique states already holds (unique_slot = 0) is not inserted: the
-- holder is returned instead, unchanged, flagged as skipped. Nothing fails, so a caller's transaction is never doomed.
-- With the key locked, nobody else can insert it meanwhile; the unique index on (unique_key, unique_slot) stays the final
-- guarantee. READCOMMITTEDLOCK reads the latest committed holder even in a caller's SNAPSHOT transaction, and FORCESEEK
-- keeps the reads on the unique index, so they never wait on unrelated rows.
-- Ids follow the ORDER BY, so inserted jobs keep their input order. Returns the job columns, then whether the row was
-- skipped, then its unique key, to match rows to the input: the inserted rows, then the holders.
-- One read of the unique index splits the batch into the jobs to insert and the holders' ids, both kept as JSON arrays
-- rather than table variables, which are tempdb objects created on every run (#219). So a job is either inserted or
-- answered by its holder, even if a holder leaves its slot meanwhile, and the insert needs no join to skip held keys.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
-- @insert: the batch's job objects that no job holds the key of; @holder_ids: the holders' ids. Null when empty.
DECLARE @insert nvarchar(max);
DECLARE @holder_ids nvarchar(max);
SELECT
    @insert = N'[' + STRING_AGG(CASE WHEN j.id IS NULL THEN i.job END, N',') + N']',
    @holder_ids = N'[' + STRING_AGG(CASE WHEN j.id IS NOT NULL THEN CAST(j.id AS nvarchar(max)) END, N',') + N']'
FROM OPENJSON(@jobs) WITH (job nvarchar(max) '$' AS JSON, uk char(64) '$.uk') AS i
LEFT JOIN {{schema}}{{prefix}}job AS j WITH (READCOMMITTEDLOCK, FORCESEEK ({{prefix}}job_unique_idx (unique_key, unique_slot)))
    ON j.unique_key = CONVERT(varbinary(32), i.uk, 2)
   AND j.unique_slot = 0
   AND j.unique_key IS NOT NULL; -- the unique index's filter, which FORCESEEK needs stated

INSERT INTO {{schema}}{{prefix}}job (
    args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states
)
OUTPUT
    inserted.id, inserted.kind, inserted.queue, inserted.state, inserted.priority, inserted.args, inserted.metadata,
    inserted.tags, inserted.attempt, inserted.max_attempts, inserted.attempted_at, inserted.attempted_by,
    inserted.errors, inserted.created_at, inserted.scheduled_at, inserted.finalized_at,
    CAST(0 AS bit), inserted.unique_key
SELECT
    i.args, @now, i.kind, i.max_attempts, i.metadata, i.priority, i.queue, ISNULL(i.scheduled_at, @now), i.state, i.tags,
    CONVERT(varbinary(32), i.uk, 2), i.us
FROM OPENJSON(@insert) WITH (
    ordinal      int           '$.o',
    args         nvarchar(max) '$.a',
    kind         nvarchar(max) '$.k',
    max_attempts smallint      '$.m',
    metadata     nvarchar(max) '$.d',
    priority     smallint      '$.p',
    queue        nvarchar(max) '$.q',
    scheduled_at datetime2(7)  '$.s',
    state        varchar(16)   '$.st',
    tags         nvarchar(max) '$.t',
    uk           char(64)      '$.uk',
    us           tinyint       '$.us'
) AS i
ORDER BY i.ordinal;

IF @holder_ids IS NOT NULL
    SELECT
        j.id, j.kind, j.queue, j.state, j.priority, j.args, j.metadata, j.tags, j.attempt, j.max_attempts,
        j.attempted_at, j.attempted_by, j.errors, j.created_at, j.scheduled_at, j.finalized_at,
        CAST(1 AS bit), j.unique_key
    FROM OPENJSON(@holder_ids) WITH (id bigint '$') AS h
    INNER LOOP JOIN {{schema}}{{prefix}}job AS j WITH (READCOMMITTEDLOCK, FORCESEEK ({{prefix}}job_pk (id))) ON j.id = h.id;

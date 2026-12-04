-- Takes the unique-key lock of every distinct key in @jobs (the "uk" field: a key as 64 hex digits), in key order
-- (design §8.1, ADR-011, spike 0.10). Each lock is an exclusive sp_getapplock on 'kopi_unique:<@scope>:<key>', owned by
-- the transaction, so it serialises only inserts of the same key until the inserter commits or rolls back, as
-- PostgreSQL's ON CONFLICT waits for the transaction that inserted a conflicting row. A transaction must be open.
-- Every inserter takes its keys in the same order, so batches that share keys queue behind each other instead of
-- deadlocking (plan task 4.6). Locks are re-entrant: taking a key twice in one transaction is cheap.
-- The wait has no lock timeout of its own; the command timeout bounds it, as statement_timeout does on PostgreSQL.
-- The keys are gathered into one string rather than a table variable, a tempdb object created on every run (#219).
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- The distinct keys in key order, as one string of 64 hex digits each.
DECLARE @unique_keys varchar(max) = (
    SELECT STRING_AGG(CAST(k.uk AS varchar(max)), '') WITHIN GROUP (ORDER BY k.uk)
    FROM (
        SELECT DISTINCT i.uk COLLATE Latin1_General_100_BIN2 AS uk
        FROM OPENJSON(@jobs) WITH (uk char(64) '$.uk') AS i
        WHERE i.uk IS NOT NULL
    ) AS k);
DECLARE @unique_key_at int = 1;
DECLARE @unique_lock_resource nvarchar(255);
DECLARE @unique_lock_result int;

WHILE @unique_key_at <= DATALENGTH(@unique_keys)
BEGIN
    SET @unique_lock_resource = N'kopi_unique:' + @scope + N':' + SUBSTRING(@unique_keys, @unique_key_at, 64);
    EXEC @unique_lock_result = sys.sp_getapplock
        @Resource = @unique_lock_resource, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = -1;
    IF @unique_lock_result < 0
        THROW 50001, N'KopiQueue could not take a unique-key lock: sp_getapplock failed, for example as a deadlock victim.', 1;
    SET @unique_key_at += 64;
END;

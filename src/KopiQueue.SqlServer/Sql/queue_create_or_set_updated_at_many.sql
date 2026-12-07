-- Creates the queues a client works, or marks them worked now (FR-QUE-02, design §5.7): clients run it when they start
-- and then every minute, so the queue cleaner keeps their queues. @names is a JSON array of distinct queue names, which
-- the driver sends in ordinal order; @scope is the schema and table prefix. A transaction must be open.
-- Refreshes of one queue table take turns (#229): each first takes an exclusive sp_getapplock on 'kopi_queues:<@scope>',
-- owned by the transaction. This is the only statement that inserts queues, so the lock alone keeps two refreshes from
-- inserting the same name. The insert's check used to take UPDLOCK, HOLDLOCK range locks for that, and concurrent
-- refreshes deadlocked on them. Clients refresh when they start and then once a minute, so they rarely wait. Pause, resume,
-- metadata updates and the queue cleaner don't take the lock: each locks one row, or skips locked rows, so it can't close
-- a cycle with a refresh.
-- A refresh holds locks only on its own queues' rows (#226). The queue cleaner skips rows another transaction holds and
-- tries again a minute later, so it must not find other queues locked by a refresh. The insert's check therefore takes
-- no lock that lasts, and seeks (FORCESEEK): on a small table SQL Server scanned the whole index instead, and under
-- HOLDLOCK that held a range lock on every queue until the refresh committed.
-- The names are read from @names in each statement rather than kept in a table variable, a tempdb object created on
-- every run (#219). Returns the rows with their pause state, in name order.
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @queue_lock_resource nvarchar(255) = N'kopi_queues:' + @scope;
DECLARE @queue_lock_result int;
EXEC @queue_lock_result = sys.sp_getapplock
    @Resource = @queue_lock_resource, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = -1;
IF @queue_lock_result < 0
    THROW 50002, N'KopiQueue could not take the queue table lock: sp_getapplock failed, for example as a deadlock victim.', 1;

DECLARE @now datetime2(6) = SYSUTCDATETIME();

UPDATE q
SET updated_at = @now
FROM OPENJSON(@names) WITH (name nvarchar(128) '$') AS n
INNER LOOP JOIN {{schema}}{{prefix}}queue AS q ON q.name = n.name COLLATE Latin1_General_100_BIN2;

INSERT INTO {{schema}}{{prefix}}queue (name, created_at, updated_at)
SELECT n.name, @now, @now
FROM (SELECT n.name COLLATE Latin1_General_100_BIN2 AS name FROM OPENJSON(@names) WITH (name nvarchar(128) '$') AS n) AS n
WHERE NOT EXISTS (SELECT 1 FROM {{schema}}{{prefix}}queue AS q WITH (FORCESEEK) WHERE q.name = n.name)
ORDER BY n.name;

SELECT q.name, q.created_at, q.updated_at, q.paused_at, q.metadata
FROM OPENJSON(@names) WITH (name nvarchar(128) '$') AS n
JOIN {{schema}}{{prefix}}queue AS q ON q.name = n.name COLLATE Latin1_General_100_BIN2
ORDER BY q.name;

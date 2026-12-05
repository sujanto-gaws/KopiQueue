-- One statement of the job cleaner's batch (design §5.7, §8.1, FR-MNT-04). The retention of completed, cancelled and
-- discarded jobs is @completed_s/@completed_us, @cancelled_s/@cancelled_us and @discarded_s/@discarded_us, seconds plus
-- microseconds (null: keep that state's jobs); @max the most jobs, at most 1,000.
--
-- Deletes up to @max finalised jobs whose finalized_at is older than their state's retention by the database's clock,
-- oldest first, in one statement. The jobs are found first, without locks: the oldest @max of each state in each of
-- the 8 shards of the (state, shard, finalized_at) index (version 2, #223), then the oldest @max of those. So at most
-- 8 times as many rows are read as could be deleted, and only when more than @max jobs are due. A locking read would
-- lock every row the sort reads, not only the first @max, and could escalate. The delete then checks the state and
-- cutoff again, skipping rows another transaction holds, so a job that left its finalised state meanwhile (JobRetry,
-- FR-ERR-07) is not deleted. The found ids don't go through a table variable, a tempdb object created on every run
-- (#219). Returns the deleted jobs' ids.
-- FORCESEEK on the delete: at 1,000 ids the optimiser would rather scan the job table and hash-join, a locking scan of
-- every row (design §8.1 rule 3).
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

DECLARE @now datetime2(6) = SYSUTCDATETIME();
DECLARE @completed_cutoff datetime2(6) = DATEADD(microsecond, -@completed_us, DATEADD(second, -@completed_s, @now));
DECLARE @cancelled_cutoff datetime2(6) = DATEADD(microsecond, -@cancelled_us, DATEADD(second, -@cancelled_s, @now));
DECLARE @discarded_cutoff datetime2(6) = DATEADD(microsecond, -@discarded_us, DATEADD(second, -@discarded_s, @now));

DELETE j
OUTPUT deleted.id
FROM (
    SELECT TOP (@max) e.id
    FROM (
        SELECT f.id, f.finalized_at
        FROM (VALUES ('completed', @completed_cutoff), ('cancelled', @cancelled_cutoff), ('discarded', @discarded_cutoff)) AS c (state, cutoff)
        CROSS JOIN (VALUES (0), (1), (2), (3), (4), (5), (6), (7)) AS s (shard)
        CROSS APPLY (
            SELECT TOP (@max) f.id, f.finalized_at
            FROM {{schema}}{{prefix}}job AS f WITH (READPAST, FORCESEEK ({{prefix}}job_finalized_idx (state, shard, finalized_at)))
            WHERE f.finalized_at IS NOT NULL AND f.state = c.state AND f.shard = s.shard AND f.finalized_at < c.cutoff
            ORDER BY f.finalized_at, f.id
        ) AS f
    ) AS e
    ORDER BY e.finalized_at, e.id
) AS expired
JOIN {{schema}}{{prefix}}job AS j WITH (READPAST, ROWLOCK, FORCESEEK) ON j.id = expired.id
WHERE (j.state = 'completed' AND j.finalized_at < @completed_cutoff)
   OR (j.state = 'cancelled' AND j.finalized_at < @cancelled_cutoff)
   OR (j.state = 'discarded' AND j.finalized_at < @discarded_cutoff);

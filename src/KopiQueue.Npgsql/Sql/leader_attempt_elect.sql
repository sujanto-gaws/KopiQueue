-- Wins the leader lease (design §5.5, FR-MNT-01): inserts the single row when there is none, and takes it over when its
-- lease has expired or this client already holds it, which extends the lease and keeps its election time. A row comes
-- back exactly when this client holds the lease afterwards. $1 leader ID, $2 lease length.
--
-- The table is UNLOGGED, so a crash of the server empties it, though a leader may still think it holds the lease: it
-- steps down only TTL - TTL/3 after its last renewal. So while the table is empty, nobody wins until the server has been up
-- for a whole lease (design §5.5): by then any leader from before the crash has stepped down. A lease row that survived,
-- as after a clean restart, follows the usual rules.
INSERT INTO {{schema}}{{prefix}}leader AS l (leader_id, elected_at, expires_at)
SELECT $1, now(), now() + $2
WHERE pg_postmaster_start_time() <= now() - $2
    OR EXISTS (SELECT FROM {{schema}}{{prefix}}leader)
ON CONFLICT (name) DO UPDATE
SET
    leader_id = EXCLUDED.leader_id,
    elected_at = CASE WHEN l.leader_id = EXCLUDED.leader_id THEN l.elected_at ELSE EXCLUDED.elected_at END,
    expires_at = EXCLUDED.expires_at
WHERE l.expires_at < now() OR l.leader_id = EXCLUDED.leader_id
RETURNING l.leader_id;

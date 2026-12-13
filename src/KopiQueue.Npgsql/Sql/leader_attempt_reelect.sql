-- Extends a leader's lease (design §5.5). A row comes back exactly when this client still holds it. $1 leader ID, $2
-- lease length.
--
-- An expired lease, as after a resignation, is no longer held. That is checked against clock_timestamp(), not now(): a
-- renewal still running when the client resigns may wait for the resignation's row lock, then checks the resigned row
-- again. now() is when the renewal's transaction started, before the resignation, so the lease would still look held.
UPDATE {{schema}}{{prefix}}leader
SET expires_at = now() + $2
WHERE leader_id = $1 AND expires_at > clock_timestamp()
RETURNING leader_id;

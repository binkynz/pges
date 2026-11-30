-- Appends one commit to the frontier-lock log: one row per event, in one statement, so the trigger runs once
-- and gives the commit a contiguous block of positions. Run alone, the statement is its own transaction,
-- which holds the frontier lock for the shortest time this design allows.
--
-- $1 the commit's id, $2 its events' payloads (bytea[]).
INSERT INTO bench_frontier_event (commit_id, payload)
SELECT $1::uuid, payload FROM unnest($2::bytea[]) AS payload

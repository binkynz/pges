-- Appends one commit to the frontier-lock log: advances the one-row frontier by the commit's event count and
-- inserts the events at the positions it freed, in one statement.
--
-- The UPDATE takes the frontier's row lock and holds it until the transaction ends. A concurrent append
-- waits for it, then re-reads the committed frontier, so appends get contiguous blocks and commit one at a
-- time, in position order. A later append only takes its positions once every earlier one is committed and
-- visible, because PostgreSQL makes a commit visible before it releases its locks. So a reader that reads
-- `position > cursor` sees a prefix of the log on every read, and never skips a position that commits
-- later. Run alone, the statement is its own transaction, which holds the lock for the shortest time this
-- design allows.
--
-- $1 the commit's id, $2 its events' payloads (bytea[]).
WITH frontier AS (
  UPDATE bench_frontier SET last_position = last_position + cardinality($2::bytea[])
  RETURNING last_position - cardinality($2::bytea[]) AS last
)
INSERT INTO bench_frontier_event (commit_id, position, payload)
SELECT $1::uuid, frontier.last + event.n, event.payload
FROM frontier, unnest($2::bytea[]) WITH ORDINALITY AS event (payload, n)

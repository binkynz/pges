-- Reads the frontier-lock log after a position, in position order. Every row another transaction can see has
-- a position, and every smaller position is already committed, so the reader moves its cursor to the last
-- position it read. It reads the payloads, as a reader that applies the events would.
--
-- $1 the last position read (0 at the start), $2 the most rows to read.
SELECT position, commit_id, payload FROM bench_frontier_event WHERE position > $1 ORDER BY position LIMIT $2

-- Applies one event to its stream's read-model row: inserts it, or counts the event and records its position.
-- One statement per event, as a handler that applies events one at a time runs it.
--
-- $1 the event's stream id, $2 its position.
INSERT INTO bench_projection (stream_id, last_position, events) VALUES ($1, $2, 1)
ON CONFLICT (stream_id) DO UPDATE
SET last_position = excluded.last_position, events = bench_projection.events + 1

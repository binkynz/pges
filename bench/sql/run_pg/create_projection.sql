-- Creates the read model the run-pg benchmark's handler writes: one row per stream, with the position of
-- the stream's last event handled and how many of its events were handled. The handler's upsert and the
-- subscription's checkpoint commit in one transaction, so `events` sums to the events delivered exactly
-- once.
CREATE TABLE bench_projection (
  stream_id     uuid PRIMARY KEY,
  last_position int8 NOT NULL,
  events        int8 NOT NULL
)

-- Creates the frontier-lock log of the gap-free benchmark: a plain events table whose rows get contiguous
-- positions from a one-row frontier. Each append advances the frontier and writes its rows' positions in one
-- statement (`frontier_append.sql`), so every row is written once, with its position.
CREATE TABLE bench_frontier (
  only_row      bool PRIMARY KEY DEFAULT true CHECK (only_row),
  last_position int8 NOT NULL
);
INSERT INTO bench_frontier (last_position) VALUES (0);
CREATE TABLE bench_frontier_event (
  commit_id uuid NOT NULL,
  position  int8 PRIMARY KEY,
  payload   bytea NOT NULL
)

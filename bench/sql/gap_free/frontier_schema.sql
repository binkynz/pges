-- Creates the frontier-lock log of the gap-free benchmark: a plain events table whose rows get contiguous
-- positions from a one-row frontier. A statement-level AFTER INSERT trigger locks the frontier row with
-- SELECT ... FOR UPDATE, takes the next block of positions and writes them into the inserted rows. The row
-- lock is held until the appending transaction ends, so appends commit one at a time, in position order, and
-- a later append only takes its positions once every earlier one is committed and visible. A reader that
-- reads `position > cursor` therefore sees a prefix of the log on every read and never skips a position that
-- commits later. Rows are inserted with a NULL position and updated in the same transaction, so no other
-- transaction sees a row without one. The update finds the rows through an array of their ids, so it uses the
-- primary key: a transition table has no statistics, and a join with it may scan the whole events table.
CREATE TABLE bench_frontier (
  only_row      bool PRIMARY KEY DEFAULT true CHECK (only_row),
  last_position int8 NOT NULL
);
INSERT INTO bench_frontier (last_position) VALUES (0);
CREATE TABLE bench_frontier_event (
  commit_id uuid NOT NULL,
  id        int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  position  int8,
  payload   bytea NOT NULL
);
CREATE UNIQUE INDEX bench_frontier_event_position ON bench_frontier_event (position);
CREATE FUNCTION bench_frontier_assign() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  ids  int8[];
  last int8;
BEGIN
  SELECT array_agg(id ORDER BY id) INTO ids FROM inserted;
  SELECT last_position INTO last FROM bench_frontier FOR UPDATE;
  UPDATE bench_frontier SET last_position = last + cardinality(ids);
  UPDATE bench_frontier_event SET position = last + array_position(ids, id) WHERE id = ANY (ids);
  RETURN NULL;
END
$$;
CREATE TRIGGER bench_frontier_assign AFTER INSERT ON bench_frontier_event
REFERENCING NEW TABLE AS inserted
FOR EACH STATEMENT EXECUTE FUNCTION bench_frontier_assign()

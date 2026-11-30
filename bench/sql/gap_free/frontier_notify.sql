-- Sends a NOTIFY on the channel bench_gap_free after every append statement to the frontier-lock log, so a
-- listening reader reads as soon as the append commits instead of at its next poll. PostgreSQL delivers a
-- notification only once the transaction has committed, and serialises notifying commits through one
-- server-wide lock, which this variant pays for. Both table arms share the function, so it is created or
-- replaced.
CREATE OR REPLACE FUNCTION bench_gap_free_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('bench_gap_free', '');
  RETURN NULL;
END
$$;
CREATE TRIGGER bench_frontier_notify AFTER INSERT ON bench_frontier_event
FOR EACH STATEMENT EXECUTE FUNCTION bench_gap_free_notify()

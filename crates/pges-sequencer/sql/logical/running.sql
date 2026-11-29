-- The transactions among $1 that a new snapshot still sees as running. A decoded commit is flushed, but its
-- writer leaves the running set (and its rows become visible) only after it returns from the wait for a
-- synchronous standby. pg_xact_status is not enough: it reports the commit during that wait.
--
-- $1 transaction ids as pgoutput's Begin carries them: the low 32 bits. A snapshot's ids are 64-bit, so
-- they are compared in 32-bit arithmetic: a transaction runs if it is in the snapshot's running list, or
-- at or after its xmax, which the list leaves out. Every id in $1 is within 2^31 of xmax.
SELECT coalesce(array_agg(t.xid), '{}') AS running
FROM pg_current_snapshot() AS s,
  unnest($1::int8[]) AS t(xid)
WHERE (t.xid - pg_snapshot_xmax(s)::text::int8 % 4294967296 + 4294967296) % 4294967296 < 2147483648
  OR t.xid IN (SELECT r::text::int8 % 4294967296 FROM pg_snapshot_xip(s) AS r)

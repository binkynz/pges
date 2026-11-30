-- Reads the watermark log after a (tx, id) cursor, in (tx, id) order, below the visibility horizon: only rows
-- whose transaction id is below the xmin of the statement's own snapshot. It reads the payloads, as a reader
-- that applies the events would.
--
-- Why it never skips: every transaction below that xmin had ended when the snapshot was taken, so this read
-- sees all of their committed rows. Every transaction that can still commit has a tx at or above the
-- horizon, and so above the cursor, which only ever passes rows below an earlier horizon. No row can later
-- appear behind the cursor. pg_current_snapshot() returns the statement's active snapshot, the one the scan
-- uses, so the horizon and the rows agree.
--
-- Ordering by id alone would skip: a transaction draws its ids before it commits, so one with a higher xid
-- can hold a lower id than a row the reader has already passed below an earlier horizon.
--
-- $1 and $2 the last (tx, id) read ((0, 0) at the start), $3 the most rows to read.
SELECT tx, id, commit_id, payload FROM bench_watermark_event
WHERE (tx, id) > ($1, $2) AND tx < pg_snapshot_xmin(pg_current_snapshot())::text::int8
ORDER BY tx, id LIMIT $3

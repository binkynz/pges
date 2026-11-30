-- Appends one commit to the watermark log: one row per event, in one statement. The transaction id is read
-- once per statement, and the ids come from the column's sequence; nothing else is locked.
--
-- $1 the commit's id, $2 its events' payloads (bytea[]).
WITH writer AS (SELECT pg_current_xact_id()::text::int8 AS tx)
INSERT INTO bench_watermark_event (commit_id, tx, payload)
SELECT $1::uuid, writer.tx, payload FROM writer, unnest($2::bytea[]) AS payload

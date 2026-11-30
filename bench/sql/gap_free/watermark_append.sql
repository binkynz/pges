-- Appends one commit to the watermark log: one row per event, in one statement. The column defaults record
-- the transaction id and draw the ids; nothing else is locked.
--
-- $1 the commit's id, $2 its events' payloads (bytea[]).
INSERT INTO bench_watermark_event (commit_id, payload)
SELECT $1::uuid, payload FROM unnest($2::bytea[]) AS payload

-- Reads the watermark log after an id, in id order, with no visibility horizon. This is broken on purpose: an
-- append that drew a lower id can commit after the reader has passed a higher one, and the reader never
-- reads it. The gap-free benchmark's hidden `unsafe-id-cursor` arm uses it to show its check catches a log
-- that skips.
--
-- $1 the last id read (0 at the start), $2 the most rows to read.
SELECT id, commit_id, payload FROM bench_watermark_event WHERE id > $1 ORDER BY id LIMIT $2

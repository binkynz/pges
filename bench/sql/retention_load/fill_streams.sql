-- Writes the streams rows of the commits partitions/fill.sql generated, as their appends would have: each
-- generated stream holds one commit, so its version, first and last commit id come from that commit.
-- Retention locks and raises these rows before it drops a leaf, so without them it would do less work than
-- in a real store. Streams that already have a row (the template commit's) are left alone.
INSERT INTO {store}.streams (version, stream_id, first_commit_id, last_commit_id, category_id)
SELECT c.last_version, c.stream_id, c.commit_id, c.commit_id, c.category_id
FROM {store}.commits c
WHERE NOT EXISTS (SELECT 1 FROM {store}.streams s WHERE s.stream_id = c.stream_id)

-- Finds one commit of one stream by its id: its last version and its event count. A command handled again with
-- the commit id of an earlier run finds that run's commit here, so it returns the stored result instead of
-- deciding again.
--
-- $1 stream id, $2 category id, $3 commit id. No row when the stream holds no commit with that id. The
-- category id prunes the read to the category's partition of commits.
SELECT c.last_version, c.event_count
FROM {store}.commits c
WHERE c.category_id = $2 AND c.commit_id = $3 AND c.stream_id = $1

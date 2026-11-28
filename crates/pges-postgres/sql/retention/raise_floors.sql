-- Raises the retention floor of a batch of a leaf's streams to each one's newest version in the leaf, before
-- the leaf is dropped. A read below a stream's floor then fails as truncated instead of returning a partial
-- stream. Returns how many of the leaf's streams the batch covered, how many floors it raised, and the
-- batch's last stream id.
--
-- $1 the lowest stream id of the batch, $2 the most streams in it. The caller starts at the nil uuid and
-- continues after the last stream id until a batch covers fewer than $2 streams. The leaf is closed, so the
-- batches together cover every stream in it.
--
-- Each batch runs in a transaction of its own, so appends to a stream wait at most for one batch, not for the
-- whole leaf. `locked` takes the row locks in stream id order (LockRows above Sort), the order append_many
-- uses, so the two never wait on each other in opposite orders. `raised` then updates only rows `locked`
-- already holds.
--
-- Runs after retention/probe_joins.sql, which leaves the planner only nested loops: each stream is then
-- looked up through its key, and the cost follows the batch. A hash or merge join reads every streams
-- partition, whatever the batch's size.
WITH d AS MATERIALIZED (
  SELECT stream_id, max(last_version) AS last_version FROM {store}.{leaf}
  WHERE stream_id >= $1::uuid
  GROUP BY stream_id
  ORDER BY stream_id
  LIMIT $2::int8
),
locked AS MATERIALIZED (
  SELECT s.stream_id, d.last_version FROM d
  JOIN {store}.streams s ON s.stream_id = d.stream_id
  WHERE s.floor_version < d.last_version
  ORDER BY s.stream_id
  FOR NO KEY UPDATE OF s
),
raised AS (
  UPDATE {store}.streams s SET floor_version = l.last_version
  FROM locked l
  WHERE s.stream_id = l.stream_id AND s.floor_version < l.last_version
  RETURNING 1
)
SELECT (SELECT count(*) FROM d) AS streams,
       (SELECT count(*) FROM raised) AS raised,
       (SELECT stream_id FROM d ORDER BY stream_id DESC LIMIT 1) AS last_stream_id

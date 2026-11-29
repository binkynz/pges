-- Forgets the deleted commits of a category whose log rows the retention horizon now covers, once a leaf is
-- dropped and before the scan start rises past those rows.
--
-- $1 category id, $2 the leaf's upper bound as a commit id, $3 the category's retention_scan_from, $4 the
-- category's horizon.
--
-- Not in the horizon's transaction: delete_stream can delete the leaf's commits until the leaf is detached,
-- and a record made after this ran would outlive its log row, which log pruning deletes. Once the leaf is
-- dropped no transaction can reach its commits, and its log rows stay until the scan start rises.
--
-- No store-wide read needs to know any more that such a row's commit was deleted. A strict read never reads
-- a log row at or below the highest horizon. A reader that skips dropped commits (Start::Retained, below its
-- skip_through) does read rows at or below the horizon of a category it skips, but takes a missing commit
-- there as dropped and skips it without looking here. A deleted commit whose log row is not written yet
-- stays recorded: its row may come after the horizon. The log rows are looked up in the range the leaf's
-- scan covered, so the statement reads what the scan read; ids below the leaf's upper bound include
-- leftovers of earlier leaves whose rows arrived late.
DELETE FROM {store}.deleted_commits d
WHERE d.category_id = $1 AND d.commit_id < $2
  AND EXISTS (SELECT 1 FROM {store}.log l
              WHERE l.category_id = $1 AND l.last_position > $3 AND l.last_position <= $4
                AND l.commit_id = d.commit_id)

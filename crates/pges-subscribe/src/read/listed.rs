//! Reading listed categories: one log page per category, merged at a cut no category can skip.

use std::collections::{HashMap, HashSet};

use sqlx::PgPool;
use uuid::Uuid;

use pges_core::{category, position};

use crate::{read, sql::statement, subscription};

use super::{cache, fetch, horizon, plan};

impl read::Reader {
    /// 1. Read each category's next log rows after `cursor` (for a category whose dropped commits the reader
    ///    skips, after its start position when that is higher), up to `head`, at most `limit` each, with
    ///    its horizon or start checked in the statement.
    /// 2. The cut is the lowest last position of the categories that returned a full page of log rows, or
    ///    `head` if none did: no category can have an unread row at or below it.
    /// 3. Fetch the commits of the rows at or below the cut by id, and return them in position order. Rows
    ///    above the cut are read again by the next page, so their commits are not fetched. For a shard,
    ///    other shards' commits come without payload and are skipped.
    /// 4. Skip the rows of commits `delete_stream` deleted or retention dropped; a commit missing for no
    ///    known reason ends the page just below it ([`plan::plan`]).
    pub(super) async fn read_listed(
        &mut self,
        pool: &PgPool,
        cursor: position::Position,
        head: position::Position,
    ) -> Result<read::Read, subscription::SubscribeError> {
        loop {
            // At or past `skip_through`, every skipped category's start is at or below the cursor.
            let floors = if cursor < self.skip_through {
                self.start_floors(cursor).await?
            } else {
                vec![cursor; self.categories.len()]
            };
            match self.read_listed_from(pool, cursor, &floors, head).await? {
                Some(read) => return Ok(read),
                // Retention raised a skipped category's start between the statements; read again from it.
                None => continue,
            }
        }
    }

    /// [`read::Reader::read_listed`] with each category read after its floor: the cursor, or for a category
    /// whose dropped commits the reader skips, its start position when that is higher. `None` when such a
    /// category's start passed its floor meanwhile.
    pub(super) async fn read_listed_from(
        &mut self,
        pool: &PgPool,
        cursor: position::Position,
        floors: &[position::Position],
        head: position::Position,
    ) -> Result<Option<read::Read>, subscription::SubscribeError> {
        let mut logs = Vec::with_capacity(self.categories.len());
        for (category, floor) in self.categories.iter().zip(floors) {
            logs.push(self.read_category_log(pool, category, *floor, head).await?);
        }

        let limit = usize::try_from(self.reading.limit).unwrap_or(usize::MAX);
        let cut = cut(
            head,
            limit,
            logs.iter()
                .map(|log| (log.len(), log.last().map(|row| row.last_position))),
        );
        let empty: Vec<bool> = logs.iter().map(Vec::is_empty).collect();

        let mut rows: Vec<fetch::LogRow> = Vec::new();
        let mut fetched: HashMap<(category::CategoryId, Uuid), fetch::CommitData> = HashMap::new();
        for (category, mut log) in self.categories.iter().zip(logs) {
            log.truncate(log.partition_point(|row| row.last_position <= cut));
            if log.is_empty() {
                continue;
            }
            let commit_ids: Vec<Uuid> = log.iter().map(|row| row.commit_id).collect();
            for (commit_id, data) in self
                .fetch_commits(pool, &category.fetch, &commit_ids)
                .await?
            {
                fetched.insert((category.id, commit_id), data);
            }
            rows.extend(log);
        }
        rows.sort_unstable_by_key(|row| row.last_position);
        let missing: Vec<&fetch::LogRow> = rows
            .iter()
            .filter(|row| !fetched.contains_key(&(row.category_id, row.commit_id)))
            .collect();

        // A category is checked against its horizon when its log page is empty, which the statement also
        // returns below the horizon, or when a commit of its page is missing: retention may have raised the
        // horizon and dropped the commit between the two statements.
        let suspect: Vec<(category::CategoryId, position::Position)> = self
            .categories
            .iter()
            .zip(floors)
            .zip(empty)
            .filter(|((category, _), empty)| {
                *empty || missing.iter().any(|row| row.category_id == category.id)
            })
            .map(|((category, floor), _)| (category.id, *floor))
            .collect();
        let horizon = match self.passed_horizon(&suspect).await? {
            Some(horizon::Passed::Behind(error)) => plan::Horizon::Behind(error),
            Some(horizon::Passed::Skipped) => plan::Horizon::Moved,
            None => plan::Horizon::Clear,
        };
        let (deleted, dropped) = match horizon {
            plan::Horizon::Clear => (
                self.deleted_commits(&missing).await?,
                self.dropped_commits(cursor, &missing).await?,
            ),
            plan::Horizon::Behind(_) | plan::Horizon::Moved => (HashSet::new(), HashSet::new()),
        };

        self.planned(
            cursor, cut, head, horizon, rows, fetched, &deleted, &dropped,
        )
        .await
    }

    /// One category's next log rows after `floor`, up to `head`, in position order.
    pub(super) async fn read_category_log(
        &self,
        pool: &PgPool,
        category: &cache::Watched,
        floor: position::Position,
        head: position::Position,
    ) -> Result<Vec<fetch::LogRow>, subscription::SubscribeError> {
        self.sql
            .read_category_log
            .bind(statement::read_category_log::Params {
                category_id: category.id.get(),
                after: read::to_i64(floor),
                head: read::to_i64(head),
                limit: i64::from(self.reading.limit),
                skip_through: read::to_i64(self.skip_through),
            })
            .fetch_all(pool)
            .await?
            .into_iter()
            .map(|row| {
                Ok(fetch::LogRow {
                    last_position: read::to_position(row.last_position)?,
                    commit_id: row.commit_id,
                    category_id: category.id,
                    event_count: row.event_count,
                })
            })
            .collect()
    }
}

/// The merge cut: the lowest last position among the categories whose page was full (`rows == limit`),
/// or `head` when no page was full. Each item is one category's row count and last position.
pub(crate) fn cut(
    head: position::Position,
    limit: usize,
    pages: impl IntoIterator<Item = (usize, Option<position::Position>)>,
) -> position::Position {
    pages
        .into_iter()
        .filter(|(rows, _)| *rows >= limit)
        .filter_map(|(_, last)| last)
        .min()
        .unwrap_or(head)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::*;

    pub(super) fn at(n: u64) -> position::Position {
        position::Position::new(n).unwrap()
    }

    #[test]
    pub(super) fn cuts_at_the_lowest_full_page() {
        assert_eq!(
            cut(
                at(50),
                2,
                [(2, Some(at(9))), (2, Some(at(7))), (1, Some(at(3)))]
            ),
            at(7)
        );
        assert_eq!(cut(at(50), 2, [(1, Some(at(9))), (0, None)]), at(50));
        assert_eq!(cut(at(50), 2, []), at(50));
    }

    /// A log: one category per position (single-event commits keep the model small).
    pub(super) fn log() -> impl Strategy<Value = Vec<u8>> {
        prop::collection::vec(0..4_u8, 0..60)
    }

    /// Simulates `Reader::read` over a log: each watched category returns its first `limit` positions in
    /// `(cursor, head]`, the cut is applied, and the rows at or below it are emitted.
    pub(super) fn read(
        log: &[u8],
        watched: &[u8],
        cursor: u64,
        head: u64,
        limit: usize,
    ) -> (Vec<u64>, u64) {
        let pages: BTreeMap<u8, Vec<u64>> = watched
            .iter()
            .map(|c| {
                let rows = (cursor + 1..=head)
                    .filter(|p| log[*p as usize - 1] == *c)
                    .take(limit)
                    .collect();
                (*c, rows)
            })
            .collect();
        let cut = cut(
            at(head),
            limit,
            pages
                .values()
                .map(|rows| (rows.len(), rows.last().map(|p| at(*p)))),
        )
        .get();
        let mut emitted: Vec<u64> = pages
            .values()
            .flatten()
            .copied()
            .filter(|p| *p <= cut)
            .collect();
        emitted.sort_unstable();

        (emitted, cut)
    }

    proptest! {
        /// Reading page after page, while the log grows between pages, emits every watched position exactly
        /// once, in order, and the cursor never moves backwards or past `H`.
        #[test]
        fn pages_cover_every_watched_position_once_in_order(
            log in log(),
            watched in prop::collection::btree_set(0..4_u8, 1..4),
            limit in 1..5_usize,
            growth in prop::collection::vec(0..6_usize, 1..40),
        ) {
            let watched: Vec<u8> = watched.into_iter().collect();
            let mut cursor = 0_u64;
            let mut visible = 0_usize;
            let mut emitted = Vec::new();
            for grow in growth.iter().chain(std::iter::repeat_n(&usize::MAX, log.len() + 1)) {
                visible = visible.saturating_add(*grow).min(log.len());
                let head = visible as u64;
                if head <= cursor {
                    continue;
                }
                let (rows, cut) = read(&log, &watched, cursor, head, limit);
                prop_assert!(cut > cursor);
                prop_assert!(cut <= head);
                prop_assert!(rows.iter().all(|p| *p > cursor && *p <= cut));
                emitted.extend(rows);
                cursor = cut;
            }

            let expected: Vec<u64> = (1..=log.len() as u64)
                .filter(|p| watched.contains(&log[*p as usize - 1]))
                .collect();
            prop_assert_eq!(emitted, expected);
            prop_assert_eq!(cursor, log.len() as u64);
        }
    }
}

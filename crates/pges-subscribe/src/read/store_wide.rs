//! Reading every category of the store from the log alone.

use std::collections::HashMap;

use sqlx::PgPool;
use uuid::Uuid;

use pges_core::{category, position};

use crate::{read, sql::statement, subscription};

use super::{fetch, plan};

impl read::Reader {
    /// 1. Read the next `limit` rows of the log after `cursor`, up to `head`, checked against the highest
    ///    retention horizon of any category. The cut is the last row's position for a full page, otherwise
    ///    `head`: one statement saw every row up to `head`, so no merge is needed.
    /// 2. Fetch the commits of each category in the page by id, loading categories registered since the
    ///    last read. For a shard, other shards' commits come without payload and are skipped.
    /// 3. Skip the log rows of commits `delete_stream` deleted, and of commits retention dropped from a
    ///    category whose dropped commits the reader skips. Any other missing commit was dropped by retention,
    ///    which the highest horizon shows, or is not visible yet: the page ends just below it
    ///    ([`plan::plan`]).
    pub(super) async fn read_all(
        &mut self,
        pool: &PgPool,
        cursor: position::Position,
        head: position::Position,
    ) -> Result<read::Read, subscription::SubscribeError> {
        loop {
            if let Some(read) = self.read_all_once(pool, cursor, head).await? {
                return Ok(read);
            }
        }
    }

    pub(super) async fn read_all_once(
        &mut self,
        pool: &PgPool,
        cursor: position::Position,
        head: position::Position,
    ) -> Result<Option<read::Read>, subscription::SubscribeError> {
        // Below `skip_through`, the rows at or below a category's start name dropped commits, and the
        // retained variant leaves them out. Past it, no row after the cursor is at or below a start.
        let read_log = if cursor < self.skip_through {
            &self.sql.read_log_retained
        } else {
            &self.sql.read_log
        };
        let log = read_log
            .bind(statement::read_log::Params {
                after: read::to_i64(cursor),
                head: read::to_i64(head),
                limit: i64::from(self.reading.limit),
                skip_through: read::to_i64(self.skip_through),
            })
            .fetch_all(pool)
            .await?
            .into_iter()
            .map(fetch::LogRow::from_row)
            .collect::<Result<Vec<_>, _>>()?;
        if log.is_empty() {
            self.check_highest_horizon(cursor).await?;
        }

        let limit = usize::try_from(self.reading.limit).unwrap_or(usize::MAX);
        let cut = match log.last() {
            Some(last) if log.len() >= limit => last.last_position,
            _ => head,
        };

        let mut by_category: Vec<(category::CategoryId, Vec<Uuid>)> = Vec::new();
        for row in &log {
            match by_category
                .iter_mut()
                .find(|(id, _)| *id == row.category_id)
            {
                Some((_, ids)) => ids.push(row.commit_id),
                None => by_category.push((row.category_id, vec![row.commit_id])),
            }
        }
        self.load_categories(by_category.iter().map(|(id, _)| *id))
            .await?;

        let mut fetched: HashMap<(category::CategoryId, Uuid), fetch::CommitData> =
            HashMap::with_capacity(log.len());
        for (id, commit_ids) in &by_category {
            let index = self.index_of(*id, cut)?;
            let data = self
                .fetch_commits(pool, &self.categories[index].fetch, commit_ids)
                .await?;
            for (commit_id, data) in data {
                fetched.insert((*id, commit_id), data);
            }
        }

        let missing: Vec<&fetch::LogRow> = log
            .iter()
            .filter(|row| !fetched.contains_key(&(row.category_id, row.commit_id)))
            .collect();
        let deleted = self.deleted_commits(&missing).await?;
        let dropped = self.dropped_commits(cursor, &missing).await?;
        let unexplained = missing.iter().any(|row| {
            let key = (row.category_id, row.commit_id);
            !deleted.contains(&key) && !dropped.contains(&key)
        });
        let horizon = if unexplained {
            match self.check_highest_horizon(cursor).await {
                Ok(()) => plan::Horizon::Clear,
                Err(error @ subscription::SubscribeError::CursorBeforeHorizon { .. }) => {
                    plan::Horizon::Behind(error)
                }
                Err(error) => return Err(error),
            }
        } else {
            plan::Horizon::Clear
        };

        self.planned(cursor, cut, head, horizon, log, fetched, &deleted, &dropped)
            .await
    }
}

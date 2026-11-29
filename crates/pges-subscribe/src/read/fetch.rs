//! Log rows, and the commits they name, fetched by id.

use std::collections::{HashMap, HashSet};

use sqlx::PgPool;
use uuid::Uuid;

use pges_core::{category, position};
use pges_postgres::error::DbResult as _;

use crate::{read, sql, sql::statement, subscription};

impl read::Reader {
    /// The commits of one category by id, on `pool`; for a shard, other shards' commits without payload.
    pub(super) async fn fetch_commits(
        &self,
        pool: &PgPool,
        fetch: &sql::FetchCommits,
        commit_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, CommitData>, subscription::SubscribeError> {
        let data: Vec<CommitData> = match fetch {
            sql::FetchCommits::Whole(fetch) => fetch
                .bind(statement::fetch_commits::Params { commit_ids })
                .fetch_all(pool)
                .await
                .db()?
                .into_iter()
                .map(CommitData::from_whole)
                .collect(),
            sql::FetchCommits::Sharded(fetch) => fetch
                .bind(statement::fetch_commits_sharded::Params {
                    commit_ids,
                    shards: i64::from(self.reading.shards),
                    shard: i64::from(self.shard),
                })
                .fetch_all(pool)
                .await
                .db()?
                .into_iter()
                .map(CommitData::from_sharded)
                .collect(),
        };

        Ok(data
            .into_iter()
            .map(|data| (data.commit_id, data))
            .collect())
    }

    /// The log rows of `missing`, whose commit the fetch did not return, whose commit `delete_stream`
    /// deleted, as category and commit id. Read on the primary, after the fetch: a commit missing from a
    /// replica's fetch was deleted there by a transaction the primary already shows, and the delete and its
    /// record are one statement.
    pub(super) async fn deleted_commits(
        &self,
        missing: &[&LogRow],
    ) -> Result<HashSet<(category::CategoryId, Uuid)>, subscription::SubscribeError> {
        let (category_ids, commit_ids): (Vec<i32>, Vec<Uuid>) = missing
            .iter()
            .map(|row| (row.category_id.get(), row.commit_id))
            .unzip();
        if commit_ids.is_empty() {
            return Ok(HashSet::new());
        }

        let rows = self
            .sql
            .deleted_commits
            .bind(statement::deleted_commits::Params {
                category_ids: &category_ids,
                commit_ids: &commit_ids,
            })
            .fetch_all(&self.pool)
            .await
            .db()?;

        Ok(rows
            .into_iter()
            .map(|row| (category::CategoryId::new(row.category_id), row.commit_id))
            .collect())
    }
}

/// One row of a page of the log: the whole store's, or one category's.
#[derive(Debug)]
pub(super) struct LogRow {
    pub(super) last_position: position::Position,
    pub(super) commit_id: Uuid,
    pub(super) category_id: category::CategoryId,
    pub(super) event_count: i16,
}

impl LogRow {
    pub(super) fn from_row(
        row: statement::read_log::Row,
    ) -> Result<Self, subscription::SubscribeError> {
        Ok(Self {
            last_position: read::to_position(row.last_position)?,
            commit_id: row.commit_id,
            category_id: category::CategoryId::new(row.category_id),
            event_count: row.event_count,
        })
    }
}

/// A commit fetched by id for a page of the whole store's log. `payload` is `None` for another shard's
/// commit.
#[derive(Debug)]
pub(super) struct CommitData {
    pub(super) commit_id: Uuid,
    pub(super) stream_id: Uuid,
    pub(super) last_version: i64,
    pub(super) format: i16,
    pub(super) payload: Option<Vec<u8>>,
}

impl CommitData {
    pub(super) fn from_whole(row: statement::fetch_commits::Row) -> Self {
        Self {
            commit_id: row.commit_id,
            stream_id: row.stream_id,
            last_version: row.last_version,
            format: row.format,
            payload: Some(row.payload),
        }
    }

    pub(super) fn from_sharded(row: statement::fetch_commits_sharded::Row) -> Self {
        Self {
            commit_id: row.commit_id,
            stream_id: row.stream_id,
            last_version: row.last_version,
            format: row.format,
            payload: row.payload,
        }
    }
}

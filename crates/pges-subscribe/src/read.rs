//! Reading a page of the log for one or several categories, merged at a cut no category can skip, or for
//! every category of the store.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use sqlx::PgPool;
use tokio::time::Instant;
use uuid::Uuid;

use pges_core::{category, event, high_water, position, store};

use crate::{batch, sql, sql::statement, subscription};

pub(crate) mod cache;
mod decode;
mod fetch;
mod horizon;
mod listed;
mod plan;
mod store_wide;

/// Which categories a subscription reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
    /// The categories it was given, merged at a cut.
    Listed,
    /// Every category of the store, including those registered later, read from the log alone.
    All,
}

/// How a [`Reader`] reads, besides its categories.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reading {
    pub(crate) scope: Scope,
    pub(crate) limit: u32,
    pub(crate) on_unknown: event::OnUnknown,
    /// The number of shards; 1 reads every stream.
    pub(crate) shards: i16,
}

impl Reading {
    pub(crate) fn sharding(&self) -> sql::Sharding {
        if self.shards > 1 {
            sql::Sharding::Sharded
        } else {
            sql::Sharding::Whole
        }
    }
}

/// One merged page.
#[derive(Debug)]
pub(crate) struct Page {
    /// The records at or below `cut`, in position order.
    pub(crate) batch: batch::Batch,
    /// `H`, the store's newest position when the page was read.
    pub(crate) head: position::Position,
    /// `Some` when the page is empty because the commit of the first log row after the cursor is missing
    /// for no known reason (not visible yet): read again after this pause.
    pub(crate) pause: Option<Duration>,
}

impl Page {
    /// Whether the page reached `H`: every watched event up to the store's newest position was read.
    pub(crate) fn is_caught_up(&self) -> bool {
        self.batch.last_position() >= self.head
    }
}

/// Reads pages for a set of categories, or for the whole store, for every stream or one shard's.
#[derive(Debug, Clone)]
pub(crate) struct Reader {
    pool: PgPool,
    sql: Arc<sql::Statements>,
    store: store::StoreName,
    categories: Vec<cache::Watched>,
    /// The categories a listed reader was given, for [`batch::Batch::decode`]'s check; `None` for the whole
    /// store.
    listed: Option<Arc<[category::CategoryName]>>,
    reading: Reading,
    /// The shard read, below `reading.shards`.
    shard: i16,
    /// A category whose retention horizon is at or below this is read after its start position, and the
    /// commits retention dropped from it are skipped; a category whose horizon is above it is read after
    /// the cursor only if the cursor is not behind the horizon, or the read fails with
    /// [`subscription::SubscribeError::CursorBeforeHorizon`]. `BEGINNING` for a subscription, which must
    /// not skip events it has not handled; the greater of the head and the highest horizon at creation for
    /// one started at [`subscription::Start::Retained`]; `MAX` for a backfill.
    skip_through: position::Position,
    /// The wait for a log row's commit that is missing for no known reason.
    invisible: Option<Invisible>,
}

/// A wait for the commit of the log row at `position` to become visible.
#[derive(Debug, Clone, Copy)]
struct Invisible {
    position: position::Position,
    since: Instant,
    pause: Duration,
}

impl Reader {
    pub(crate) fn new(
        pool: PgPool,
        sql: Arc<sql::Statements>,
        store: &store::StoreName,
        categories: Vec<cache::Watched>,
        reading: Reading,
    ) -> Self {
        let listed = match reading.scope {
            Scope::Listed => Some(categories.iter().map(|c| c.name).collect()),
            Scope::All => None,
        };

        Self {
            pool,
            sql,
            store: store.clone(),
            categories,
            listed,
            reading,
            shard: 0,
            skip_through: position::Position::BEGINNING,
            invisible: None,
        }
    }

    /// Skips the commits retention dropped from categories whose horizon is at or below `through` (see
    /// `Reader::skip_through`).
    pub(crate) fn skip_dropped_through(&mut self, through: position::Position) {
        self.skip_through = through;
    }

    /// The same reader, for one shard's streams.
    pub(crate) fn for_shard(&self, shard: i16) -> Self {
        Self {
            shard,
            ..self.clone()
        }
    }

    /// The categories a listed reader was given; `None` for the whole store.
    pub(crate) fn listed(&self) -> Option<Arc<[category::CategoryName]>> {
        self.listed.clone()
    }

    /// The categories a waker watches: the listed ones, or none for the whole store.
    pub(crate) fn watched_ids(&self) -> Vec<category::CategoryId> {
        match self.reading.scope {
            Scope::Listed => self.categories.iter().map(|c| c.id).collect(),
            Scope::All => Vec::new(),
        }
    }

    /// What a waker is given once the reader has read up to `cut`: the store and every watched category at
    /// `cut`.
    pub(crate) fn known(&self, cut: position::Position) -> high_water::HighWater {
        high_water::HighWater::new(
            cut,
            self.watched_ids().into_iter().map(|id| (id, cut)).collect(),
            None,
        )
    }

    /// The page after `cursor`.
    ///
    /// 1. Read `H`, the store's newest position. The sequencer commits log rows in position order, one
    ///    transaction at a time, so every position up to `H` is visible to the statements that follow.
    /// 2. Read the rows after `cursor`, up to `H` ([`Reader::read_listed`], [`Reader::read_all`]).
    pub(crate) async fn read(
        &mut self,
        cursor: position::Position,
    ) -> Result<Page, subscription::SubscribeError> {
        let pool = self.pool.clone();

        self.read_from(&pool, cursor).await
    }

    /// [`Reader::read`] on `pool`, such as a replica's.
    ///
    /// A replica replays the primary's commits in order, so what it shows is a prefix of the log and the
    /// merge cut holds there too. Every page statement, for listed categories, the whole store or a shard,
    /// runs on `pool`; horizon checks, category lookups, event type names and the deleted commits lookup
    /// still use the primary.
    pub(crate) async fn read_from(
        &mut self,
        pool: &PgPool,
        cursor: position::Position,
    ) -> Result<Page, subscription::SubscribeError> {
        let head = self
            .sql
            .head
            .bind(statement::head::Params {})
            .fetch_one(pool)
            .await?
            .head;
        let head = to_position(head)?;

        self.read_through(pool, cursor, head).await
    }

    /// [`Reader::read_from`] with `head` as `H`, without reading the store's newest position. Every position
    /// up to `head` must already be visible on `pool`: `head` was read from it earlier, or is below such a
    /// position. Visibility only grows, so a backfill reads up to its end, which it checked against `H`.
    pub(crate) async fn read_through(
        &mut self,
        pool: &PgPool,
        cursor: position::Position,
        head: position::Position,
    ) -> Result<Page, subscription::SubscribeError> {
        if head <= cursor {
            return Ok(self.empty(cursor, head, None));
        }

        let read = match self.reading.scope {
            Scope::Listed => self.read_listed(pool, cursor, head).await?,
            Scope::All => self.read_all(pool, cursor, head).await?,
        };
        match read {
            Read::Page(page) => {
                self.invisible = None;
                Ok(page)
            }
            Read::Wait(position) => {
                let pause = self.wait_for(position)?;
                Ok(self.empty(cursor, head, Some(pause)))
            }
        }
    }

    /// The pause before reading again while the commit of the log row at `position` is missing for no known
    /// reason, from [`INVISIBLE_PAUSE_MIN`] doubling up to [`INVISIBLE_PAUSE_MAX`].
    /// [`Corrupt`](subscription::SubscribeError::Corrupt) once it has been missing for
    /// [`INVISIBLE_TIMEOUT`].
    fn wait_for(
        &mut self,
        position: position::Position,
    ) -> Result<Duration, subscription::SubscribeError> {
        let invisible = match &mut self.invisible {
            Some(invisible) if invisible.position == position => {
                invisible.pause = (invisible.pause * 2).min(INVISIBLE_PAUSE_MAX);
                invisible
            }
            _ => {
                tracing::debug!(
                    scope = ?self.reading.scope,
                    position = position.get(),
                    "a log row's commit is not visible yet; reading the page again"
                );
                self.invisible.insert(Invisible {
                    position,
                    since: Instant::now(),
                    pause: INVISIBLE_PAUSE_MIN,
                })
            }
        };
        if invisible.since.elapsed() >= INVISIBLE_TIMEOUT {
            self.invisible = None;
            return Err(subscription::SubscribeError::Corrupt {
                position,
                reason: "a log row whose commit did not become visible",
            });
        }

        Ok(invisible.pause)
    }

    fn empty(
        &self,
        cursor: position::Position,
        head: position::Position,
        pause: Option<Duration>,
    ) -> Page {
        Page {
            batch: batch::Batch::new(Vec::new(), cursor, self.reading.on_unknown, self.listed()),
            head,
            pause,
        }
    }

    /// Carries out [`plan::plan`] for the rows at or below `cut`, in position order: decodes the rows it
    /// delivers. `None`: read the page again at once.
    #[expect(clippy::too_many_arguments)]
    async fn planned(
        &mut self,
        cursor: position::Position,
        cut: position::Position,
        head: position::Position,
        horizon: plan::Horizon,
        rows: Vec<fetch::LogRow>,
        mut fetched: HashMap<(category::CategoryId, Uuid), fetch::CommitData>,
        deleted: &HashSet<(category::CategoryId, Uuid)>,
        dropped: &HashSet<(category::CategoryId, Uuid)>,
    ) -> Result<Option<Read>, subscription::SubscribeError> {
        let found: Vec<plan::Row> = rows
            .iter()
            .map(|row| {
                let key = (row.category_id, row.commit_id);
                let found = match fetched.get(&key) {
                    Some(data) if data.payload.is_some() => plan::Found::Payload,
                    Some(_) => plan::Found::OtherShard,
                    None if deleted.contains(&key) => plan::Found::Deleted,
                    None if dropped.contains(&key) => plan::Found::Dropped,
                    None => plan::Found::Missing,
                };
                plan::Row {
                    last_position: row.last_position,
                    event_count: row.event_count,
                    found,
                }
            })
            .collect();

        let (cut, taken) = match plan::plan(cursor, cut, horizon, &found) {
            plan::Plan::Deliver { cut, rows } => (cut, rows),
            plan::Plan::ReadAgain => return Ok(None),
            plan::Plan::Wait { position } => return Ok(Some(Read::Wait(position))),
            plan::Plan::Fail(error) => return Err(error),
        };

        let mut records = Vec::new();
        for row in rows.into_iter().take(taken) {
            let Some(data) = fetched.remove(&(row.category_id, row.commit_id)) else {
                continue;
            };
            let Some(payload) = data.payload else {
                continue;
            };
            let index = self.index_of(row.category_id, row.last_position)?;
            let commit = decode::CommitRow {
                last_position: row.last_position,
                event_count: row.event_count,
                stream_id: data.stream_id,
                last_version: data.last_version,
                commit_id: data.commit_id,
                format: data.format,
                payload,
            };
            self.decode(index, commit, cursor, &mut records).await?;
        }

        Ok(Some(Read::Page(Page {
            batch: batch::Batch::new(records, cut, self.reading.on_unknown, self.listed()),
            head,
            pause: None,
        })))
    }
}

pub(crate) fn to_i64(position: position::Position) -> i64 {
    position.to_i64()
}

pub(crate) fn to_position(
    position: i64,
) -> Result<position::Position, subscription::SubscribeError> {
    position::Position::from_i64(position).ok_or(subscription::SubscribeError::Corrupt {
        position: position::Position::BEGINNING,
        reason: "negative position",
    })
}

/// What reading a page found.
#[derive(Debug)]
enum Read {
    Page(Page),
    /// The commit of the first log row after the cursor, at this position, is missing for no known reason.
    Wait(position::Position),
}

/// The first and the longest pause before reading a page again while a log row's commit is missing for no
/// known reason.
const INVISIBLE_PAUSE_MIN: Duration = Duration::from_millis(1);
const INVISIBLE_PAUSE_MAX: Duration = Duration::from_millis(50);
/// How long a log row's commit may stay missing for no known reason before the read fails with `Corrupt`.
const INVISIBLE_TIMEOUT: Duration = Duration::from_secs(10);

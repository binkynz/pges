//! A subscription's definition: its categories, number of shards and start, created or replaced in its rows.

use pges_core::{category, position};

use crate::{read, sql, subscription};

use super::{ctx, setup};

/// Where a new subscription starts: its cursor, and the position through which it skips commits retention
/// dropped (`lease::Term::skip_through`).
#[derive(Debug, Clone, Copy)]
pub(super) struct StartAt {
    pub(super) cursor: position::Position,
    pub(super) skip_through: position::Position,
}

impl ctx::Ctx {
    /// Stores the requested definition in every shard row, adds missing shards, moves every cursor to
    /// `start`, bumps every fence and clears every lease, so instances of the old definition stand down. A
    /// definition that is already stored is left alone, so a second instance redefining at the same time
    /// does not move the cursors again.
    pub(super) async fn redefine(
        &self,
        start: subscription::Start,
        requested: &[category::CategoryId],
    ) -> Result<(), subscription::SubscribeError> {
        let start = self.start_position(start).await?;
        let ids: Vec<i32> = requested.iter().map(|id| id.get()).collect();
        self.sql
            .redefine
            .bind(sql::statement::redefine::Params {
                name: &self.name,
                position: read::to_i64(start.cursor),
                shards: self.shards,
                category_ids: &ids,
                skip_through: read::to_i64(start.skip_through),
            })
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub(super) async fn start_position(
        &self,
        start: subscription::Start,
    ) -> Result<StartAt, subscription::SubscribeError> {
        let strict = |cursor| StartAt {
            cursor,
            skip_through: position::Position::BEGINNING,
        };
        match start {
            subscription::Start::Beginning => Ok(strict(position::Position::BEGINNING)),
            subscription::Start::Position(position) => Ok(strict(position)),
            subscription::Start::Now => Ok(strict(self.head().await?)),
            subscription::Start::Retained => Ok(StartAt {
                cursor: position::Position::BEGINNING,
                skip_through: self.retained_skip_through().await?,
            }),
        }
    }

    /// The greater of `H` and the highest retention horizon: `Admin::prune_log` can delete the newest log
    /// row, so `H` alone can be below a horizon.
    pub(super) async fn retained_skip_through(
        &self,
    ) -> Result<position::Position, subscription::SubscribeError> {
        let skip_through = self
            .sql
            .skip_through
            .bind(sql::statement::skip_through::Params {})
            .fetch_one(&self.pool)
            .await?
            .skip_through;

        read::to_position(skip_through)
    }

    /// `H`, the store's newest position.
    pub(super) async fn head(&self) -> Result<position::Position, subscription::SubscribeError> {
        let head = self
            .sql
            .head
            .bind(sql::statement::head::Params {})
            .fetch_one(&self.pool)
            .await?
            .head;

        read::to_position(head)
    }
}

/// Checks the definition, loads the categories and their event types, and creates the subscription row
/// if it does not exist.
pub(super) async fn prepare(
    ctx: &ctx::Ctx,
    setup: &setup::Setup,
) -> Result<(read::Reader, Vec<category::CategoryId>), subscription::SubscribeError> {
    let max_connections = ctx.pool.options().get_max_connections();
    if max_connections < setup.pool_needs {
        return Err(subscription::SubscribeError::PoolTooSmall {
            max_connections,
            needed: setup.pool_needs,
        });
    }

    let reading = read::Reading {
        scope: setup.scope,
        limit: setup.batch_size,
        on_unknown: setup.on_unknown,
        shards: ctx.shards,
    };
    let store = pges_postgres::sql::store_name(&setup.store);
    let watched = match setup.scope {
        read::Scope::Listed => {
            read::cache::resolve(
                &ctx.pool,
                &ctx.sql,
                store,
                &setup.categories,
                reading.sharding(),
            )
            .await?
        }
        read::Scope::All => Vec::new(),
    };
    let requested: Vec<category::CategoryId> = watched.iter().map(|watched| watched.id).collect();

    let mut reader = read::Reader::new(ctx.pool.clone(), ctx.sql.clone(), store, watched, reading);
    reader.load_types().await?;

    let start = ctx.start_position(setup.start).await?;
    let ids: Vec<i32> = requested.iter().map(|id| id.get()).collect();
    let created = ctx
        .sql
        .create
        .bind(sql::statement::create::Params {
            position: read::to_i64(start.cursor),
            name: &ctx.name,
            shards: ctx.shards,
            category_ids: &ids,
            skip_through: read::to_i64(start.skip_through),
        })
        .execute(&ctx.pool)
        .await;
    match created {
        Ok(_) => {}
        // Another instance created the subscription at the same moment; the definitions are compared when
        // a lease is taken.
        Err(error) if is_unique_violation(&error) => {}
        Err(error) => return Err(error.into()),
    }

    Ok((reader, requested))
}

pub(super) fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|code| code == "23505")
}

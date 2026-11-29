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

/// The definition a taken lease's row holds.
#[derive(Debug, Clone, Copy)]
pub(super) struct Stored<'a> {
    /// The category ids, sorted.
    pub(super) categories: &'a [category::CategoryId],
    pub(super) shards: i16,
}

/// How the stored definition compares with the requested one.
#[derive(Debug)]
pub(super) enum Compared {
    Same,
    /// It differs, and [`subscription::Builder::redefine`] accepts the change: store the requested one and
    /// move every cursor to this start.
    Redefine(subscription::Start),
    /// It differs, and nothing accepts the change: stop with this error.
    Changed(subscription::SubscribeError),
}

/// Compares the `stored` definition with the `requested` categories (sorted ids) and number of shards. A
/// change of categories is reported before a change of shards.
pub(super) fn compare(
    stored: Stored<'_>,
    requested: &[category::CategoryId],
    shards: i16,
    redefine: Option<subscription::Start>,
) -> Compared {
    if stored.categories == requested && stored.shards == shards {
        return Compared::Same;
    }
    if let Some(start) = redefine {
        return Compared::Redefine(start);
    }

    Compared::Changed(if stored.categories != requested {
        subscription::SubscribeError::DefinitionChanged {
            stored: stored.categories.to_vec(),
            requested: requested.to_vec(),
        }
    } else {
        subscription::SubscribeError::ShardsChanged {
            stored: u16::try_from(stored.shards).unwrap_or_default(),
            requested: u16::try_from(shards).unwrap_or_default(),
        }
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(ids: &[i32]) -> Vec<category::CategoryId> {
        ids.iter().copied().map(category::CategoryId::new).collect()
    }

    fn stored(categories: &[category::CategoryId], shards: i16) -> Stored<'_> {
        Stored { categories, shards }
    }

    #[test]
    fn the_same_definition_needs_nothing() {
        let categories = ids(&[1, 2]);

        let compared = compare(stored(&categories, 4), &categories, 4, None);

        assert!(matches!(compared, Compared::Same));
    }

    #[test]
    fn the_same_definition_is_not_redefined() {
        let categories = ids(&[1, 2]);

        let compared = compare(
            stored(&categories, 1),
            &categories,
            1,
            Some(subscription::Start::Now),
        );

        assert!(matches!(compared, Compared::Same));
    }

    #[test]
    fn a_change_is_redefined_when_accepted() {
        let compared = compare(
            stored(&ids(&[1]), 1),
            &ids(&[1, 2]),
            2,
            Some(subscription::Start::Beginning),
        );

        assert!(matches!(
            compared,
            Compared::Redefine(subscription::Start::Beginning)
        ));
    }

    #[test]
    fn a_change_of_categories_is_reported_before_one_of_shards() {
        let compared = compare(stored(&ids(&[1]), 1), &ids(&[2]), 2, None);

        assert!(matches!(
            compared,
            Compared::Changed(subscription::SubscribeError::DefinitionChanged { stored, requested })
                if stored == ids(&[1]) && requested == ids(&[2])
        ));
    }

    #[test]
    fn a_change_of_shards_alone_names_both_counts() {
        let categories = ids(&[3]);

        let compared = compare(stored(&categories, 8), &categories, 16, None);

        assert!(matches!(
            compared,
            Compared::Changed(subscription::SubscribeError::ShardsChanged {
                stored: 8,
                requested: 16
            })
        ));
    }
}

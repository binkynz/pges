//! The categories a reader watches, with their statements and event type names, loaded as they appear.

use std::{collections::HashMap, sync::Arc};

use sqlx::PgPool;

use pges_core::{category, position, store};

use crate::{ident, read, sql, sql::statement, subscription};

/// A category the subscription reads, with its statements and its event type names.
#[derive(Debug, Clone)]
pub(crate) struct Watched {
    pub(crate) id: category::CategoryId,
    pub(crate) name: category::CategoryName,
    pub(super) fetch: sql::FetchCommits,
    pub(super) types: HashMap<u32, Arc<str>>,
}

impl Watched {
    pub(crate) fn new(
        store: &store::StoreName,
        id: category::CategoryId,
        name: category::CategoryName,
        sharding: sql::Sharding,
    ) -> Self {
        Self {
            id,
            name,
            fetch: sql::FetchCommits::new(store, name, sharding),
            types: HashMap::new(),
        }
    }
}

impl read::Reader {
    /// Loads every event type name of the watched categories.
    pub(crate) async fn load_types(&mut self) -> Result<(), subscription::SubscribeError> {
        let ids: Vec<i32> = self.categories.iter().map(|c| c.id.get()).collect();
        let rows = self
            .sql
            .types
            .bind(statement::event_types::Params { category_ids: &ids })
            .fetch_all(&self.pool)
            .await?;
        for row in rows {
            let Ok(type_id) = u32::try_from(row.event_type_id) else {
                continue;
            };
            if let Some(watched) = self
                .categories
                .iter_mut()
                .find(|c| c.id.get() == row.category_id)
            {
                watched.types.insert(type_id, row.name.into());
            }
        }

        Ok(())
    }

    /// Adds the categories among `ids` that are not watched yet, with their event types: categories
    /// registered after the subscription started.
    pub(super) async fn load_categories(
        &mut self,
        ids: impl Iterator<Item = category::CategoryId>,
    ) -> Result<(), subscription::SubscribeError> {
        let missing: Vec<i32> = ids
            .filter(|id| !self.categories.iter().any(|c| c.id == *id))
            .map(|id| id.get())
            .collect();
        if missing.is_empty() {
            return Ok(());
        }

        let rows = self
            .sql
            .categories_by_id
            .bind(statement::categories_by_id::Params {
                category_ids: &missing,
            })
            .fetch_all(&self.pool)
            .await?;
        for row in rows {
            let id = category::CategoryId::new(row.category_id);
            let interned = ident::intern(&row.name).ok_or(INVALID_CATEGORY_NAME)?;
            self.categories.push(Watched::new(
                &self.store,
                id,
                interned,
                self.reading.sharding(),
            ));
        }

        self.load_types().await
    }

    pub(super) fn index_of(
        &self,
        id: category::CategoryId,
        position: position::Position,
    ) -> Result<usize, subscription::SubscribeError> {
        self.categories.iter().position(|c| c.id == id).ok_or(
            subscription::SubscribeError::Corrupt {
                position,
                reason: "a log row of an unknown category",
            },
        )
    }
}

/// The categories `names`, sorted by id and without duplicates, ready for a [`read::Reader`].
/// [`subscription::SubscribeError::UnknownCategory`] names the first that is not registered.
pub(crate) async fn resolve(
    pool: &PgPool,
    sql: &sql::Statements,
    store: &store::StoreName,
    names: &[category::CategoryName],
    sharding: sql::Sharding,
) -> Result<Vec<Watched>, subscription::SubscribeError> {
    let bound: Vec<&str> = names.iter().map(|name| name.as_str()).collect();
    let rows = sql
        .categories
        .bind(statement::categories::Params { names: &bound })
        .fetch_all(pool)
        .await?;
    let mut found: Vec<(category::CategoryId, String)> = rows
        .into_iter()
        .map(|row| (category::CategoryId::new(row.category_id), row.name))
        .collect();
    if let Some(missing) = names
        .iter()
        .find(|name| !found.iter().any(|(_, found)| found == name.as_str()))
    {
        return Err(subscription::SubscribeError::UnknownCategory(*missing));
    }
    found.sort_unstable();
    found.dedup();

    found
        .into_iter()
        .map(|(id, name)| {
            let interned = ident::intern(&name).ok_or(INVALID_CATEGORY_NAME)?;
            Ok(Watched::new(store, id, interned, sharding))
        })
        .collect()
}

/// A category name read from the database breaks the naming rule, which the `categories` CHECK makes
/// impossible.
pub(super) const INVALID_CATEGORY_NAME: subscription::SubscribeError =
    subscription::SubscribeError::Corrupt {
        position: position::Position::BEGINNING,
        reason: "a stored category name breaks the naming rule",
    };

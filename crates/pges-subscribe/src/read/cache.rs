//! The categories a reader watches, with their statements and event type names, loaded as they appear.

use std::{collections::HashMap, sync::Arc};

use sqlx::PgPool;

use pges_core::{category, position, store};
use pges_postgres::error::DbResult as _;

use crate::{read, sql, sql::statement, subscription};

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

/// The categories a reader watches, in the order it reads them, each with the event type names loaded so
/// far.
#[derive(Debug, Clone)]
pub(super) struct Categories(Vec<Watched>);

impl Categories {
    pub(super) fn new(watched: Vec<Watched>) -> Self {
        Self(watched)
    }

    pub(super) fn iter(&self) -> std::slice::Iter<'_, Watched> {
        self.0.iter()
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    /// The ids, as the statements bind them.
    pub(super) fn ids(&self) -> Vec<i32> {
        self.0.iter().map(|c| c.id.get()).collect()
    }

    /// The ids among `ids` that are not watched yet, as the statements bind them.
    pub(super) fn unwatched(&self, ids: impl Iterator<Item = category::CategoryId>) -> Vec<i32> {
        ids.filter(|id| !self.0.iter().any(|c| c.id == *id))
            .map(|id| id.get())
            .collect()
    }

    pub(super) fn add(&mut self, watched: Watched) {
        self.0.push(watched);
    }

    /// Records the name of a watched category's event type. Rows of other categories, and type ids that
    /// cannot be a frame's, are ignored.
    pub(super) fn add_type(&mut self, category_id: i32, event_type_id: i32, name: String) {
        let Ok(type_id) = u32::try_from(event_type_id) else {
            return;
        };
        if let Some(watched) = self.0.iter_mut().find(|c| c.id.get() == category_id) {
            watched.types.insert(type_id, name.into());
        }
    }

    /// The index of the watched category `id`, or [`Corrupt`](subscription::SubscribeError::Corrupt) at
    /// `position` for a log row of a category the reader does not know.
    pub(super) fn index_of(
        &self,
        id: category::CategoryId,
        position: position::Position,
    ) -> Result<usize, subscription::SubscribeError> {
        self.0
            .iter()
            .position(|c| c.id == id)
            .ok_or(subscription::SubscribeError::Corrupt {
                position,
                reason: "a log row of an unknown category",
            })
    }
}

impl std::ops::Index<usize> for Categories {
    type Output = Watched;

    fn index(&self, index: usize) -> &Watched {
        &self.0[index]
    }
}

impl read::Reader {
    /// Loads every event type name of the watched categories.
    pub(crate) async fn load_types(&mut self) -> Result<(), subscription::SubscribeError> {
        let ids = self.categories.ids();
        let rows = self
            .sql
            .types
            .bind(statement::event_types::Params { category_ids: &ids })
            .fetch_all(&self.pool)
            .await
            .db()?;
        for row in rows {
            self.categories
                .add_type(row.category_id, row.event_type_id, row.name);
        }

        Ok(())
    }

    /// Adds the categories among `ids` that are not watched yet, with their event types: categories
    /// registered after the subscription started.
    pub(super) async fn load_categories(
        &mut self,
        ids: impl Iterator<Item = category::CategoryId>,
    ) -> Result<(), subscription::SubscribeError> {
        let missing = self.categories.unwatched(ids);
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
            .await
            .db()?;
        for row in rows {
            let id = category::CategoryId::new(row.category_id);
            let interned = category::CategoryName::parse(row.name.as_str())
                .map_err(|_| INVALID_CATEGORY_NAME)?;
            self.categories.add(Watched::new(
                &self.store,
                id,
                interned,
                self.reading.sharding(),
            ));
        }

        self.load_types().await
    }
}

/// The categories `names`, sorted by id and without duplicates, ready for a [`read::Reader`].
/// [`subscription::SubscribeError::UnknownCategory`] names the first that is not registered.
pub(crate) async fn resolve(
    pool: &PgPool,
    sql: &sql::Read,
    store: &store::StoreName,
    names: &[category::CategoryName],
    sharding: sql::Sharding,
) -> Result<Vec<Watched>, subscription::SubscribeError> {
    let bound: Vec<&str> = names.iter().map(|name| name.as_str()).collect();
    let rows = sql
        .categories
        .bind(statement::categories::Params { names: &bound })
        .fetch_all(pool)
        .await
        .db()?;
    let found = rows
        .into_iter()
        .map(|row| (category::CategoryId::new(row.category_id), row.name))
        .collect();

    registered(names, found)?
        .into_iter()
        .map(|(id, name)| {
            let interned =
                category::CategoryName::parse(name).map_err(|_| INVALID_CATEGORY_NAME)?;
            Ok(Watched::new(store, id, interned, sharding))
        })
        .collect()
}

/// The categories `found` registered under `names`, sorted by id and without duplicates, or
/// [`UnknownCategory`](subscription::SubscribeError::UnknownCategory) for the first name not found.
fn registered(
    names: &[category::CategoryName],
    mut found: Vec<(category::CategoryId, String)>,
) -> Result<Vec<(category::CategoryId, String)>, subscription::SubscribeError> {
    if let Some(missing) = names
        .iter()
        .find(|name| !found.iter().any(|(_, found)| found == name.as_str()))
    {
        return Err(subscription::SubscribeError::UnknownCategory(*missing));
    }
    found.sort_unstable();
    found.dedup();

    Ok(found)
}

/// A category name read from the database breaks the naming rule, which the `categories` CHECK makes
/// impossible.
pub(super) const INVALID_CATEGORY_NAME: subscription::SubscribeError =
    subscription::SubscribeError::Corrupt {
        position: position::Position::BEGINNING,
        reason: "a stored category name breaks the naming rule",
    };

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: i32) -> category::CategoryId {
        category::CategoryId::new(n)
    }

    fn categories(names: &[(i32, category::CategoryName)]) -> Categories {
        let store = pges_core::store_name!("cache_test");
        Categories::new(
            names
                .iter()
                .map(|(n, name)| Watched::new(&store, id(*n), *name, sql::Sharding::Whole))
                .collect(),
        )
    }

    #[test]
    fn only_unwatched_ids_are_loaded() {
        let watched = categories(&[(1, pges_core::category!("jobs"))]);

        assert_eq!(watched.unwatched([id(1), id(2), id(3)].into_iter()), [2, 3]);
        assert!(watched.unwatched([id(1)].into_iter()).is_empty());
    }

    #[test]
    fn types_are_recorded_for_watched_categories_only() {
        let mut watched = categories(&[
            (1, pges_core::category!("jobs")),
            (2, pges_core::category!("orders")),
        ]);

        watched.add_type(2, 7, "OrderPlaced".to_owned());
        watched.add_type(3, 7, "Elsewhere".to_owned());
        watched.add_type(1, -1, "Negative".to_owned());

        assert_eq!(watched[1].types.get(&7).map(|n| &**n), Some("OrderPlaced"));
        assert!(watched[0].types.is_empty());
    }

    #[test]
    fn a_row_of_an_unknown_category_is_corrupt() {
        let watched = categories(&[
            (4, pges_core::category!("jobs")),
            (9, pges_core::category!("orders")),
        ]);

        assert_eq!(
            watched
                .index_of(id(9), position::Position::BEGINNING)
                .unwrap(),
            1
        );
        assert!(matches!(
            watched.index_of(id(5), position::Position::BEGINNING),
            Err(subscription::SubscribeError::Corrupt { .. })
        ));
    }

    #[test]
    fn registered_categories_are_sorted_by_id_without_duplicates() {
        let names = [pges_core::category!("orders"), pges_core::category!("jobs")];
        let found = vec![
            (id(9), "orders".to_owned()),
            (id(4), "jobs".to_owned()),
            (id(9), "orders".to_owned()),
        ];

        let registered = registered(&names, found).unwrap();

        assert_eq!(
            registered,
            [(id(4), "jobs".to_owned()), (id(9), "orders".to_owned())]
        );
    }

    #[test]
    fn the_first_unregistered_name_is_reported() {
        let names = [
            pges_core::category!("jobs"),
            pges_core::category!("orders"),
            pges_core::category!("users"),
        ];

        let registered = registered(&names, vec![(id(4), "jobs".to_owned())]);

        assert!(matches!(
            registered,
            Err(subscription::SubscribeError::UnknownCategory(name)) if name.as_str() == "orders"
        ));
    }
}

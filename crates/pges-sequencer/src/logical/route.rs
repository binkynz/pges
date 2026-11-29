//! Which schemas' `commits` tables the logical source sequences, read from `pges.stores`.

use std::collections::HashMap;

use sqlx::PgPool;

use pges_core::store;
use pges_postgres::sql::typed::Query as _;

use crate::{source, sql::statement};

/// How the commits table of a schema is sequenced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Route {
    Store(store::StoreId),
    /// An outbox store, or a schema that is not a store.
    Skipped,
}

/// The route of every schema the source has seen, by schema name.
#[derive(Debug, Default)]
pub(super) struct Routes(HashMap<String, Route>);

impl Routes {
    pub(super) fn get(&self, schema: &str) -> Option<Route> {
        self.0.get(schema).copied()
    }

    pub(super) fn contains(&self, schema: &str) -> bool {
        self.0.contains_key(schema)
    }

    /// Skips `schema` until a later read of the stores finds it is one.
    pub(super) fn skip_unknown(&mut self, schema: String) {
        self.0.entry(schema).or_insert(Route::Skipped);
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&str, Route)> {
        self.0
            .iter()
            .map(|(schema, route)| (schema.as_str(), *route))
    }

    /// The schemas routed to a store, with the store.
    pub(super) fn stores(&self) -> impl Iterator<Item = (&str, store::StoreId)> {
        self.iter().filter_map(|(schema, route)| match route {
            Route::Store(store) => Some((schema, store)),
            Route::Skipped => None,
        })
    }

    /// Whether every store uses the outbox, so the logical source has nothing to sequence.
    pub(super) fn only_outbox(&self) -> bool {
        self.0.values().any(|route| *route == Route::Skipped) && self.stores().next().is_none()
    }

    /// Reads `pges.stores` again.
    pub(super) async fn refresh(&mut self, pool: &PgPool) -> Result<(), source::SourceError> {
        let rows = statement::logical_stores::Query::fixed()
            .bind(statement::logical_stores::Params {})
            .fetch_all(pool)
            .await?;

        *self = self.merged(rows)?;
        Ok(())
    }

    /// The routes of `rows`, the stores as `pges.stores` lists them now. Outbox stores are skipped. A schema
    /// already known that is not in `rows` keeps its route: the publication may send a schema that is not a
    /// store, and it stays skipped until it becomes one.
    pub(super) fn merged(
        &self,
        rows: Vec<statement::logical_stores::Row>,
    ) -> Result<Self, source::SourceError> {
        let mut routes = HashMap::with_capacity(rows.len());
        for row in rows {
            let statement::logical_stores::Row {
                store_id: id,
                schema_name: schema,
                outbox,
            } = row;
            if store::StoreName::parse(schema.as_str()).is_err() {
                return Err(source::SourceError::Invalid(format!(
                    "store {id} has an invalid schema name {schema:?}"
                )));
            }

            let route = if outbox {
                if !self.contains(&schema) {
                    tracing::warn!(
                        store = %schema,
                        "the logical source skips outbox stores; sequence this database with one kind of source"
                    );
                }
                Route::Skipped
            } else {
                Route::Store(store::StoreId::new(id))
            };
            routes.insert(schema, route);
        }
        for (schema, route) in &self.0 {
            routes.entry(schema.clone()).or_insert(*route);
        }

        Ok(Self(routes))
    }
}

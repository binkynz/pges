//! The outbox stores the source drains: their list, read again from time to time, and the statements
//! rendered for them.

use std::{num::NonZeroUsize, time::Duration};

use sqlx::{PgConnection, PgPool};
use tokio::time::Instant;

use pges_core::{category, commit, store};
use pges_postgres::sql::{
    template,
    typed::{self, Query as _},
};

use crate::{log, source, sql::statement};

use super::wake;

/// The outbox stores as last read, and where the next drain starts.
#[derive(Debug)]
pub(super) struct Stores {
    list: Vec<OutboxStore>,
    probe: typed::Rendered<statement::outbox_probe::Query>,
    refreshed_at: Option<Instant>,
    first: usize,
}

/// Whether [`Stores::refresh`] found a store it did not know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refreshed {
    Known,
    /// A store new to this source may hold commits whose notifications it never saw.
    NewStore,
}

impl Stores {
    pub(super) fn new() -> Self {
        Self {
            list: Vec::new(),
            probe: probe_sql(&[]),
            refreshed_at: None,
            first: 0,
        }
    }

    /// Reads the list of outbox stores again.
    pub(super) async fn refresh(
        &mut self,
        pool: &PgPool,
    ) -> Result<Refreshed, source::SourceError> {
        let rows = statement::outbox_stores::Query::fixed()
            .bind(statement::outbox_stores::Params {})
            .fetch_all(pool)
            .await?;

        let mut stores = Vec::with_capacity(rows.len());
        for statement::outbox_stores::Row {
            store_id: id,
            schema_name: name,
        } in rows
        {
            let Ok(schema) = store::StoreName::parse(name.as_str()) else {
                return Err(source::SourceError::Invalid(format!(
                    "store {id} has an invalid schema name {name:?}"
                )));
            };
            stores.push(OutboxStore::new(store::StoreId::new(id), schema));
        }

        let known = |outbox: &OutboxStore| self.list.iter().any(|old| old.id == outbox.id);
        let refreshed = if stores.iter().all(known) {
            Refreshed::Known
        } else {
            Refreshed::NewStore
        };
        self.probe = probe_sql(&stores);
        self.list = stores;
        self.refreshed_at = Some(Instant::now());

        Ok(refreshed)
    }

    /// Whether the list is due to be read again, `every` after the last read.
    pub(super) fn refresh_due(&self, every: Duration) -> bool {
        self.refreshed_at.is_none_or(|at| at.elapsed() >= every)
    }

    /// When the list is due to be read again: `now` if it never was.
    pub(super) fn refresh_at(&self, every: Duration, now: Instant) -> Instant {
        self.refreshed_at.map_or(now, |at| at + every)
    }

    /// Makes the list due to be read again at once.
    pub(super) fn refresh_soon(&mut self) {
        self.refreshed_at = None;
    }

    /// Whether `schema` is a store in the list.
    pub(super) fn knows(&self, schema: &str) -> bool {
        self.list
            .iter()
            .any(|outbox| outbox.schema.as_str() == schema)
    }

    /// One statement that returns a row if any store in the list has pending commits.
    pub(super) fn probe(&self) -> &typed::Rendered<statement::outbox_probe::Query> {
        &self.probe
    }

    /// Drains up to `limit` commits in all, store by store, through the batch transaction `tx`.
    pub(super) async fn drain(
        &mut self,
        tx: &mut PgConnection,
        limit: NonZeroUsize,
    ) -> Result<(Vec<source::CommitRef>, wake::Backlog), source::SourceError> {
        let mut commits = Vec::new();
        let mut backlog = wake::Backlog::Drained;

        let count = self.list.len();
        for offset in 0..count {
            let Some(budget) = NonZeroUsize::new(limit.get().saturating_sub(commits.len())) else {
                backlog = wake::Backlog::Unknown;
                break;
            };
            let outbox = &self.list[(self.first + offset) % count];

            let drained = drain(tx, outbox, budget).await?;
            if drained.len() == budget.get() {
                backlog = wake::Backlog::Unknown;
            }
            commits.extend(drained);
        }

        // Start the next drain at another store, so one busy store cannot starve the others.
        self.first = (self.first + 1) % count.max(1);

        Ok((commits, backlog))
    }
}

#[derive(Debug)]
struct OutboxStore {
    id: store::StoreId,
    schema: store::StoreName,
    drain: typed::Rendered<statement::outbox_drain::Query>,
}

impl OutboxStore {
    fn new(id: store::StoreId, schema: store::StoreName) -> Self {
        let drain = statement::outbox_drain::Query::render(&template::Values::new().store(&schema));

        Self { id, schema, drain }
    }
}

async fn drain(
    tx: &mut PgConnection,
    outbox: &OutboxStore,
    limit: NonZeroUsize,
) -> Result<Vec<source::CommitRef>, source::SourceError> {
    let limit = i64::try_from(limit.get()).unwrap_or(i64::MAX);
    let rows = outbox
        .drain
        .bind(statement::outbox_drain::Params { limit })
        .fetch_all(&mut *tx)
        .await?;

    rows.into_iter()
        .map(|row| {
            let statement::outbox_drain::Row {
                commit_id,
                category_id,
                event_count,
            } = row;

            let commit_id = commit::CommitId::from_uuid(commit_id).ok_or_else(|| {
                source::SourceError::Invalid(format!("commit id {commit_id} is not a UUIDv7"))
            })?;
            let event_count = log::event_count_from_sql(event_count).ok_or_else(|| {
                source::SourceError::Invalid(format!("commit {commit_id} has {event_count} events"))
            })?;

            Ok(source::CommitRef::new(
                outbox.id,
                commit_id,
                category::CategoryId::new(category_id),
                event_count,
            ))
        })
        .collect()
}

/// One statement that returns a row if any outbox store has pending commits: `outbox/probe_none` when there
/// is no outbox store.
fn probe_sql(stores: &[OutboxStore]) -> typed::Rendered<statement::outbox_probe::Query> {
    if stores.is_empty() {
        return typed::Rendered::variant::<statement::outbox_probe_none::Query>(
            &template::Values::new(),
        );
    }

    let none = template::Values::new;
    let mut parts = vec![(&statement::OUTBOX_PROBE_HEAD, none())];
    for (i, outbox) in stores.iter().enumerate() {
        if i > 0 {
            parts.push((&statement::OUTBOX_PROBE_UNION, none()));
        }
        parts.push((&statement::OUTBOX_PROBE_STORE, none().store(&outbox.schema)));
    }
    parts.push((&statement::OUTBOX_PROBE_TAIL, none()));

    typed::Rendered::compose(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outbox(id: i32, name: &str) -> OutboxStore {
        OutboxStore::new(
            store::StoreId::new(id),
            store::StoreName::parse(name).unwrap(),
        )
    }

    #[test]
    fn the_probe_is_the_registered_statement_composed_per_store() {
        let registered = statement::OUTBOX_PROBE
            .render(&template::Values::new().store(&pges_core::store_name!("ops")));

        assert_eq!(probe_sql(&[]).as_str(), statement::OUTBOX_PROBE_NONE.sql());
        assert_eq!(
            probe_sql(&[outbox(1, "ops"), outbox(2, "ops")]).as_str(),
            registered.as_str()
        );
        let three = probe_sql(&[outbox(1, "a"), outbox(2, "b"), outbox(3, "c")])
            .as_str()
            .to_owned();
        assert_eq!(three.matches("UNION ALL").count(), 2);
        assert!(three.contains("b.pending"));
    }
}

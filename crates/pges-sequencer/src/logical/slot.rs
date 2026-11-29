//! The replication slot and the database around it: naming, checks, creation, and the statements that run
//! before streaming.

use std::collections::HashMap;

use sqlx::{Connection, Executor, PgConnection, PgPool};

use pges_core::{lsn, store};
use pges_postgres::sql::{template, typed::Query as _};
use pges_replication::{config, connection, error, name};

use super::progress;
use crate::{logical, source, sql::statement};

pub(super) struct Database {
    pub(super) oid: i64,
    pub(super) name: String,
}

/// What every open and bootstrap reads first.
pub(super) struct Prepared {
    pub(super) database: Database,
    pub(super) slot: name::SlotName,
    pub(super) existing: Option<SlotState>,
}

pub(super) struct SlotState {
    pub(super) database: Option<String>,
    pub(super) plugin: Option<String>,
    pub(super) invalidation_reason: Option<String>,
    pub(super) failover: connection::Failover,
    pub(super) activity: SlotActivity,
    pub(super) confirmed_flush: Option<lsn::Lsn>,
}

/// Whether a process streams from a slot (`pg_replication_slots.active`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotActivity {
    Active,
    Inactive,
}

impl SlotState {
    pub(super) fn invalidated(&self, slot: &name::SlotName) -> Option<logical::SlotLost> {
        self.invalidation_reason
            .as_ref()
            .map(|reason| logical::SlotLost::Invalidated {
                slot: slot.to_string(),
                reason: reason.clone(),
            })
    }

    /// [`logical::SlotLost::Ahead`] if the slot was confirmed past `token`, the stored token.
    pub(super) fn ahead_of(
        &self,
        slot: &name::SlotName,
        token: lsn::Lsn,
    ) -> Option<logical::SlotLost> {
        let confirmed = self.confirmed_flush?;

        (confirmed > token).then(|| logical::SlotLost::Ahead {
            slot: slot.to_string(),
            token,
            confirmed,
        })
    }

    pub(super) fn check(
        &self,
        slot: &name::SlotName,
        database: &str,
    ) -> Result<(), source::SourceError> {
        if let Some(lost) = self.invalidated(slot) {
            return Err(logical::halt(lost));
        }
        if self.database.as_deref() != Some(database) || self.plugin.as_deref() != Some("pgoutput")
        {
            return Err(source::SourceError::Invalid(format!(
                "replication slot {slot} belongs to database {:?} with plugin {:?}, not {database:?} with pgoutput",
                self.database, self.plugin
            )));
        }

        Ok(())
    }
}

impl logical::SlotFailover {
    /// The setting a new slot is created with.
    pub(super) fn for_new_slot(self) -> connection::Failover {
        match self {
            Self::Keep => connection::Failover::Disabled,
            Self::Set(failover) => failover,
        }
    }
}

pub(super) fn slot_name(oid: i64) -> Result<name::SlotName, source::SourceError> {
    name::SlotName::new(format!("pges_{oid}"))
        .map_err(|error| source::SourceError::Invalid(error.to_string()))
}

pub(super) async fn database(pool: &PgPool) -> Result<Database, source::SourceError> {
    let row = statement::logical_database::Query::fixed()
        .bind(statement::logical_database::Params {})
        .fetch_one(pool)
        .await?;

    Ok(Database {
        oid: row.oid,
        name: row.name,
    })
}

pub(super) async fn slot_state(
    pool: &PgPool,
    slot: &name::SlotName,
) -> Result<Option<SlotState>, source::SourceError> {
    let row = statement::slot::Query::fixed()
        .bind(statement::slot::Params {
            slot: slot.as_str(),
        })
        .fetch_optional(pool)
        .await?;

    row.map(|row| {
        Ok(SlotState {
            database: row.database,
            plugin: row.plugin,
            invalidation_reason: row.invalidation_reason,
            failover: if not_null(row.failover, "failover")? {
                connection::Failover::Enabled
            } else {
                connection::Failover::Disabled
            },
            activity: if not_null(row.active, "active")? {
                SlotActivity::Active
            } else {
                SlotActivity::Inactive
            },
            confirmed_flush: row
                .confirmed_flush
                .and_then(|confirmed| u64::try_from(confirmed).ok())
                .map(lsn::Lsn::new),
        })
    })
    .transpose()
}

/// A column of `pg_replication_slots` that PostgreSQL describes as nullable, though the view never returns
/// NULL in it. NULL fails with the error sqlx gives a NULL read as a non-`Option` type.
pub(super) fn not_null<T>(value: Option<T>, column: &str) -> Result<T, source::SourceError> {
    value.ok_or_else(|| {
        sqlx::Error::ColumnDecode {
            index: format!("{column:?}"),
            source: Box::new(sqlx::error::UnexpectedNullError),
        }
        .into()
    })
}

/// Creates the publication if it is missing, and adds the `commits` table of every store this source
/// sequences that it does not publish yet, as the migrations do.
pub(super) async fn ensure_publication(
    pool: &PgPool,
    routes: &HashMap<String, logical::Route>,
) -> Result<(), source::SourceError> {
    let exists = statement::publication_exists::Query::fixed()
        .bind(statement::publication_exists::Params {
            publication: logical::PUBLICATION.as_str(),
        })
        .fetch_optional(pool)
        .await?
        .is_some();
    if !exists {
        tracing::warn!("the publication pges is missing; creating it");
        pool.execute(statement::CREATE_PUBLICATION.sql()).await?;
    }

    let published: Vec<String> = statement::published::Query::fixed()
        .bind(statement::published::Params {
            publication: logical::PUBLICATION.as_str(),
            table: logical::COMMITS,
        })
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|row| row.schemaname)
        .collect();
    for (schema, route) in routes {
        if *route == logical::Route::Skipped || published.contains(schema) {
            continue;
        }

        tracing::warn!(store = %schema, "the publication pges misses the store's commits; adding them");
        let values = template::Values::new().store(&store_name(schema)?);
        pool.execute(statement::PUBLISH_STORE.render_text(&values))
            .await?;
    }

    Ok(())
}

/// The first store that holds a commit in `snapshot`, the snapshot exported at a new slot's consistent
/// point: the slot never delivers the commits visible in it.
///
/// Fails with a transient error when the snapshot holds a store without the outbox that `routes` lacks: it
/// was created after the routes were read, so neither its commits nor its place in the publication were
/// checked (created while the publication was missing, it is not in it). The caller drops the slot, and the
/// next attempt reads the stores again and publishes it.
pub(super) async fn commits_before_slot(
    pool: &PgPool,
    snapshot: &name::SnapshotName,
    routes: &HashMap<String, logical::Route>,
) -> Result<Option<String>, source::SourceError> {
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    import_snapshot(&mut tx, snapshot).await?;

    let stores = statement::logical_stores::Query::fixed()
        .bind(statement::logical_stores::Params {})
        .fetch_all(&mut *tx)
        .await?;
    if let Some(store) = stores
        .iter()
        .find(|store| !store.outbox && !routes.contains_key(&store.schema_name))
    {
        return Err(logical::transient_message(&format!(
            "store {} was created while the slot was created; creating the slot again",
            store.schema_name
        )));
    }

    for (schema, route) in routes {
        if *route == logical::Route::Skipped {
            continue;
        }

        let values = template::Values::new().store(&store_name(schema)?);
        let found = statement::store_has_commits::Query::render(&values)
            .bind(statement::store_has_commits::Params {})
            .fetch_optional(&mut *tx)
            .await?;
        if found.is_some() {
            return Ok(Some(schema.clone()));
        }
    }
    tx.rollback().await?;

    Ok(None)
}

/// Whether any store this source sequences holds a commit.
pub(super) async fn stores_hold_commits(
    pool: &PgPool,
    routes: &HashMap<String, logical::Route>,
) -> Result<bool, source::SourceError> {
    for (schema, route) in routes {
        if *route == logical::Route::Skipped {
            continue;
        }

        let values = template::Values::new().store(&store_name(schema)?);
        let found = statement::store_has_commits::Query::render(&values)
            .bind(statement::store_has_commits::Params {})
            .fetch_optional(pool)
            .await?;
        if found.is_some() {
            return Ok(true);
        }
    }

    Ok(false)
}

/// Stores a new slot's consistent point as the token, unless a token is stored.
pub(super) async fn store_initial_token(
    pool: &PgPool,
    consistent_point: lsn::Lsn,
) -> Result<(), source::SourceError> {
    statement::store_initial_token::Query::fixed()
        .bind(statement::store_initial_token::Params {
            source: logical::KIND.as_str(),
            token: &progress::encode_token(consistent_point),
        })
        .execute(pool)
        .await?;

    Ok(())
}

/// The logical token stored in `pges.sequencer`, if any.
pub(super) async fn stored_token(pool: &PgPool) -> Result<Option<Vec<u8>>, source::SourceError> {
    let row = statement::logical_stored_token::Query::fixed()
        .bind(statement::logical_stored_token::Params {})
        .fetch_optional(pool)
        .await?;
    let Some(statement::logical_stored_token::Row {
        source,
        source_token: token,
    }) = row
    else {
        return Ok(None);
    };

    Ok(
        token
            .filter(|token| source.as_deref() == Some(logical::KIND.as_str()) && !token.is_empty()),
    )
}

/// Ends the walsender still holding the slot, which would otherwise keep it until `wal_sender_timeout`.
pub(super) async fn terminate_holder(
    pool: &PgPool,
    slot: &name::SlotName,
) -> Result<(), source::SourceError> {
    statement::terminate_holder::Query::fixed()
        .bind(statement::terminate_holder::Params {
            slot: slot.as_str(),
        })
        .execute(pool)
        .await?;

    Ok(())
}

/// Makes the transaction `tx` just began see the snapshot a new slot exported. Nothing may run in `tx`
/// before.
pub(super) async fn import_snapshot(
    tx: &mut PgConnection,
    snapshot: &name::SnapshotName,
) -> Result<(), source::SourceError> {
    let snapshot = template::SnapshotName::new(snapshot.as_str()).ok_or_else(|| {
        source::SourceError::Invalid(format!("{snapshot:?} is not a snapshot name"))
    })?;

    tx.execute(statement::REPEATABLE_READ.sql()).await?;
    tx.execute(statement::SET_SNAPSHOT.render_text(&template::Values::new().snapshot(&snapshot)))
        .await?;

    Ok(())
}

/// The store name of a schema in the routes. Every schema routed to a store was checked against the
/// store-name rule when the routes were read.
pub(super) fn store_name(schema: &str) -> Result<store::StoreName, source::SourceError> {
    store::StoreName::parse(schema)
        .map_err(|_| source::SourceError::Invalid(format!("{schema:?} is not a store name")))
}

pub(super) async fn connect(
    replication: &config::Config,
) -> Result<connection::ReplicationConnection, source::SourceError> {
    connection::ReplicationConnection::connect(replication)
        .await
        .map_err(|error| match error {
            error::ConnectError::InvalidConfig(error) => {
                source::SourceError::Fatal(Box::new(error))
            }
            error => logical::transient(error),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_invalidated_slot_halts_and_a_foreign_slot_is_invalid() {
        let slot = slot_name(7).unwrap();
        let state = |database: &str, plugin: &str, reason: Option<&str>| SlotState {
            database: Some(database.to_owned()),
            plugin: Some(plugin.to_owned()),
            failover: connection::Failover::Disabled,
            activity: SlotActivity::Inactive,
            invalidation_reason: reason.map(str::to_owned),
            confirmed_flush: None,
        };

        assert!(state("app", "pgoutput", None).check(&slot, "app").is_ok());
        let Err(source::SourceError::Halt(error)) =
            state("app", "pgoutput", Some("wal_removed")).check(&slot, "app")
        else {
            panic!("an invalidated slot must halt");
        };
        assert_eq!(
            error.downcast_ref::<logical::SlotLost>(),
            Some(&logical::SlotLost::Invalidated {
                slot: "pges_7".to_owned(),
                reason: "wal_removed".to_owned(),
            })
        );
        assert!(matches!(
            state("other", "pgoutput", None).check(&slot, "app"),
            Err(source::SourceError::Invalid(_))
        ));
        assert!(matches!(
            state("app", "test_decoding", None).check(&slot, "app"),
            Err(source::SourceError::Invalid(_))
        ));
    }

    #[test]
    fn a_slot_confirmed_past_the_token_is_ahead() {
        let slot = slot_name(7).unwrap();
        let state = |confirmed: Option<u64>| SlotState {
            database: Some("app".to_owned()),
            plugin: Some("pgoutput".to_owned()),
            failover: connection::Failover::Enabled,
            activity: SlotActivity::Inactive,
            invalidation_reason: None,
            confirmed_flush: confirmed.map(lsn::Lsn::new),
        };
        let token = lsn::Lsn::new(0x200);

        assert_eq!(state(Some(0x200)).ahead_of(&slot, token), None);
        assert_eq!(state(Some(0x100)).ahead_of(&slot, token), None);
        assert_eq!(state(None).ahead_of(&slot, token), None);
        assert_eq!(
            state(Some(0x201)).ahead_of(&slot, token),
            Some(logical::SlotLost::Ahead {
                slot: "pges_7".to_owned(),
                token,
                confirmed: lsn::Lsn::new(0x201),
            })
        );
    }

    #[test]
    fn a_new_slot_gets_failover_only_when_asked() {
        assert_eq!(
            logical::LogicalConfig::default().failover,
            logical::SlotFailover::Keep
        );
        assert_eq!(
            logical::SlotFailover::Keep.for_new_slot(),
            connection::Failover::Disabled
        );
        for failover in [
            connection::Failover::Enabled,
            connection::Failover::Disabled,
        ] {
            assert_eq!(
                logical::SlotFailover::Set(failover).for_new_slot(),
                failover
            );
        }
    }

    #[test]
    fn slot_names_follow_the_database_oid() {
        assert_eq!(slot_name(16_384).unwrap().as_str(), "pges_16384");
    }
}

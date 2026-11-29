//! The replication slot and the database around it: naming, checks, creation, and the statements that run
//! before streaming.

use std::time::Duration;

use sqlx::{Connection, Executor, PgConnection, PgPool};
use tokio::time::Instant;

use pges_core::{lsn, store};
use pges_postgres::sql::{template, typed::Query as _};
use pges_replication::{config, connection, error, name, stream};

use crate::{backoff, logical, source, sql::statement};

use super::{progress, route};

/// The output plugin every slot of the source uses.
pub(super) const PLUGIN: &str = "pgoutput";

/// The first pause before `START_REPLICATION` is tried again while a previous walsender still holds the
/// slot: terminating it takes a few milliseconds.
const START_RETRY_MIN: Duration = Duration::from_millis(10);
/// The longest pause between those tries.
const START_RETRY_MAX: Duration = Duration::from_secs(1);
/// The pauses between those tries.
const START_RETRY: backoff::Doubling = backoff::Doubling::new(START_RETRY_MIN, START_RETRY_MAX);

/// The source's slot and the connections that manage it: everything before streaming. It holds no stream
/// state.
pub(super) struct Slot {
    pool: PgPool,
    replication: config::Config,
    /// [`logical::LogicalConfig::slot`], or `pges_<oid>` once the database was read.
    name: Option<name::SlotName>,
}

pub(super) struct Database {
    oid: i64,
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
    invalidation_reason: Option<String>,
    pub(super) failover: connection::Failover,
    pub(super) activity: SlotActivity,
    confirmed_flush: Option<lsn::Lsn>,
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
        if self.database.as_deref() != Some(database) || self.plugin.as_deref() != Some(PLUGIN) {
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

impl Slot {
    pub(super) fn new(
        pool: PgPool,
        replication: config::Config,
        name: Option<name::SlotName>,
    ) -> Self {
        Self {
            pool,
            replication,
            name,
        }
    }

    /// Names the slot, reads the stores, repairs the publication and reads the slot's state.
    pub(super) async fn prepare(
        &mut self,
        routes: &mut route::Routes,
    ) -> Result<Prepared, source::SourceError> {
        let database = database(&self.pool).await?;
        let slot = match &self.name {
            Some(slot) => slot.clone(),
            None => {
                let slot = slot_name(database.oid)?;
                self.name = Some(slot.clone());
                slot
            }
        };
        routes.refresh(&self.pool).await?;
        ensure_publication(&self.pool, routes).await?;
        let existing = slot_state(&self.pool, &slot).await?;

        Ok(Prepared {
            database,
            slot,
            existing,
        })
    }

    /// A replication connection, checked to reach the pool's database.
    pub(super) async fn connect_checked(
        &self,
        database: &Database,
    ) -> Result<connection::ReplicationConnection, source::SourceError> {
        let mut replication = self.connect().await?;
        let identity = replication
            .identify_system()
            .await
            .map_err(logical::transient)?;
        if identity.database.as_deref() != Some(database.name.as_str()) {
            return Err(source::SourceError::Invalid(format!(
                "the replication connection reaches database {:?}, the pool {:?}",
                identity.database, database.name
            )));
        }

        Ok(replication)
    }

    /// Sets the slot's failover setting. ALTER_REPLICATION_SLOT waits while another process uses the slot,
    /// which a running sequencer never stops doing, so a slot in use is refused instead. The check runs once
    /// the replication connection is open, so a sequencer has little time to take the slot before the ALTER.
    pub(super) async fn alter_failover(
        &self,
        replication: &mut connection::ReplicationConnection,
        slot: &name::SlotName,
        failover: connection::Failover,
    ) -> Result<logical::Bootstrap, source::SourceError> {
        let activity = slot_state(&self.pool, slot)
            .await?
            .map(|state| state.activity);
        if activity == Some(SlotActivity::Active) {
            return Err(logical::transient_message(&format!(
                "replication slot {slot} is in use; stop the sequencers to change its failover setting"
            )));
        }

        replication
            .alter_slot_failover(slot, failover)
            .await
            .map_err(logical::transient)?;

        Ok(logical::Bootstrap::FailoverChanged)
    }

    /// Creates the slot and checks, in the snapshot exported at its consistent point, that no store holds a
    /// commit yet: those committed before the slot and would never be delivered. Then stores the consistent
    /// point as the token, unless one is stored. If a store holds a commit, or the check or the store
    /// fails, the slot is dropped again. [`logical::Bootstrap::Exists`]: another process created it meanwhile.
    pub(super) async fn create(
        &self,
        replication: &mut connection::ReplicationConnection,
        slot: &name::SlotName,
        failover: logical::SlotFailover,
        routes: &route::Routes,
    ) -> Result<logical::Bootstrap, source::SourceError> {
        let created = match replication
            .create_slot_with(
                slot,
                failover.for_new_slot(),
                connection::SlotSnapshot::Export,
            )
            .await
        {
            Ok(created) => created,
            Err(error::CommandError::Server(server))
                if server.code == error::SqlState::DUPLICATE_OBJECT =>
            {
                return Ok(logical::Bootstrap::Exists);
            }
            Err(error) => return Err(logical::transient(error)),
        };

        let checked = match &created.snapshot {
            Some(snapshot) => commits_before_slot(&self.pool, snapshot, routes).await,
            None => Err(logical::transient_message(
                "the new slot exported no snapshot",
            )),
        };
        let checked = match checked {
            Ok(None) => store_initial_token(&self.pool, created.consistent_point)
                .await
                .map(|()| None),
            other => other,
        };
        let error = match checked {
            Ok(None) => return Ok(logical::Bootstrap::Created),
            Ok(Some(store)) => logical::halt(logical::SlotLost::CommitsBeforeSlot {
                slot: slot.to_string(),
                store,
            }),
            Err(error) => error,
        };
        // The exported snapshot ends with the next command on this connection, so the drop comes after the
        // check.
        if let Err(dropped) = replication
            .drop_slot(slot, connection::DropWait::NoWait)
            .await
        {
            return Err(source::SourceError::Fatal(
                format!(
                    "replication slot {slot} was created but could not be checked ({error}) nor dropped \
                     ({dropped}); drop it before sequencing"
                )
                .into(),
            ));
        }

        Err(error)
    }

    /// Halts with [`logical::SlotLost::Ahead`] if the slot was confirmed past the stored token. The source confirms
    /// only stored tokens, so on a healthy server the slot is at or behind the token (behind after a
    /// crash, when the slot's position was not saved yet).
    ///
    /// A slot the source creates has its consistent point stored as the token at once. A slot without a
    /// token therefore comes from a source that failed before storing it, or the token's transaction was
    /// lost together with the commits after it; only the stores tell. Without commits there is nothing to
    /// lose. Without a token the stored one is read again first: a bootstrap may have created the slot and
    /// stored its consistent point after the caller read the token. It is read after `state`, and a token is
    /// stored before the slot is confirmed to it, so a token read later is never behind the slot.
    pub(super) async fn check_confirmed(
        &self,
        state: &SlotState,
        slot: &name::SlotName,
        token: Option<lsn::Lsn>,
        routes: &route::Routes,
    ) -> Result<(), source::SourceError> {
        let token = match token {
            Some(token) => Some(token),
            None => stored_token(&self.pool)
                .await?
                .map(|token| progress::decode_token(&token))
                .transpose()?
                .flatten(),
        };
        let Some(lost) = state.ahead_of(slot, token.unwrap_or(lsn::Lsn::ZERO)) else {
            return Ok(());
        };
        if token.is_none() && !stores_hold_commits(&self.pool, routes).await? {
            return Ok(());
        }

        Err(logical::halt(lost))
    }

    /// `START_REPLICATION` from the token. While the slot is still active for another process (a previous
    /// leader, or this source's previous connection), ends that process and tries again.
    pub(super) async fn start(
        &self,
        mut replication: connection::ReplicationConnection,
        slot: &name::SlotName,
        token: Option<lsn::Lsn>,
        timeout: Duration,
    ) -> Result<stream::ReplicationStream, source::SourceError> {
        let options = connection::StartOptions::new(slot.clone(), logical::PUBLICATION)
            .start_at(token.unwrap_or(lsn::Lsn::ZERO));
        let deadline = Instant::now() + timeout;
        let mut pause = START_RETRY;

        loop {
            terminate_holder(&self.pool, slot).await?;

            let error = match replication.start(&options).await {
                Ok(stream) => return Ok(stream),
                Err(error) => error,
            };
            let in_use = matches!(
                &error,
                error::CommandError::Server(server) if server.code == error::SqlState::OBJECT_IN_USE
            );
            if !in_use || Instant::now() >= deadline {
                return Err(self.start_failed(slot, token, error).await);
            }

            tokio::time::sleep(pause.pause()).await;
            replication = self.connect().await?;
        }
    }

    /// Turns a failed `START_REPLICATION` into a halt if the slot was lost meanwhile.
    async fn start_failed(
        &self,
        slot: &name::SlotName,
        token: Option<lsn::Lsn>,
        error: error::CommandError,
    ) -> source::SourceError {
        match slot_state(&self.pool, slot).await {
            Ok(Some(state)) => state
                .invalidated(slot)
                .map_or_else(|| logical::transient(error), logical::halt),
            Ok(None) if token.is_some() => logical::halt(logical::SlotLost::Missing {
                slot: slot.to_string(),
            }),
            _ => logical::transient(error),
        }
    }

    pub(super) fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub(super) fn name(&self) -> Option<&name::SlotName> {
        self.name.as_ref()
    }

    /// A replication connection, unchecked.
    pub(super) async fn connect(
        &self,
    ) -> Result<connection::ReplicationConnection, source::SourceError> {
        connect(&self.replication).await
    }
}

fn slot_name(oid: i64) -> Result<name::SlotName, source::SourceError> {
    name::SlotName::new(format!("pges_{oid}"))
        .map_err(|error| source::SourceError::Invalid(error.to_string()))
}

async fn database(pool: &PgPool) -> Result<Database, source::SourceError> {
    let row = statement::logical_database::Query::fixed()
        .bind(statement::logical_database::Params {})
        .fetch_one(pool)
        .await?;

    Ok(Database {
        oid: row.oid,
        name: row.name,
    })
}

async fn slot_state(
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
fn not_null<T>(value: Option<T>, column: &str) -> Result<T, source::SourceError> {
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
async fn ensure_publication(
    pool: &PgPool,
    routes: &route::Routes,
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
    for (schema, _) in routes.stores() {
        if published.iter().any(|published| published == schema) {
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
async fn commits_before_slot(
    pool: &PgPool,
    snapshot: &name::SnapshotName,
    routes: &route::Routes,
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
        .find(|store| !store.outbox && !routes.contains(&store.schema_name))
    {
        return Err(logical::transient_message(&format!(
            "store {} was created while the slot was created; creating the slot again",
            store.schema_name
        )));
    }

    for (schema, _) in routes.stores() {
        let values = template::Values::new().store(&store_name(schema)?);
        let found = statement::store_has_commits::Query::render(&values)
            .bind(statement::store_has_commits::Params {})
            .fetch_optional(&mut *tx)
            .await?;
        if found.is_some() {
            return Ok(Some(schema.to_owned()));
        }
    }
    tx.rollback().await?;

    Ok(None)
}

/// Whether any store this source sequences holds a commit.
async fn stores_hold_commits(
    pool: &PgPool,
    routes: &route::Routes,
) -> Result<bool, source::SourceError> {
    for (schema, _) in routes.stores() {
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
async fn store_initial_token(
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
async fn terminate_holder(pool: &PgPool, slot: &name::SlotName) -> Result<(), source::SourceError> {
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

async fn connect(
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
    fn start_retries_pause_from_10_ms_doubling_up_to_1_s() {
        let mut retry = START_RETRY;
        let pauses: Vec<_> = std::iter::repeat_with(|| retry.pause()).take(9).collect();

        let ms = Duration::from_millis;
        assert_eq!(
            pauses,
            [
                ms(10),
                ms(20),
                ms(40),
                ms(80),
                ms(160),
                ms(320),
                ms(640),
                ms(1000),
                ms(1000)
            ]
        );
    }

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

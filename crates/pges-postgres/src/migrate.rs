//! Embedded, checksummed migrations.
//!
//! Three kinds of scope are versioned separately, each with its own rows in `pges.migrations` and
//! `pges.scopes`:
//!
//! - the shared `pges` schema, once per database ([`SHARED`], applied by [`run_shared`]);
//! - each store schema ([`STORE`], applied by [`run_store`], which also creates the store);
//! - the outbox of a store created with [`store::Outbox::Enabled`], scope `<store>.outbox` ([`OUTBOX`],
//!   applied by [`run_store`] when it creates the store).
//!
//! [`run_all`] migrates the shared scope and every existing store; [`status`] reports where each scope
//! stands.
//!
//! Every migration runs in its own transaction holding the migration lock, a row lock on the `pges` row of
//! `pges.scopes` (before the shared schema exists, the advisory lock `hashtext('pges.migrate')`), so
//! concurrent runners apply each migration once. A store's migrations also hold the store's maintenance
//! lock, so they never run while an [`Admin`](crate::admin::Admin) operation of the store does. A run waits
//! for these locks for at most [`MigrateConfig::lock_wait`] in all, then fails with
//! [`MigrateError::LockTimeout`]. A migration statement waits at most one second for a table lock; the
//! migration is then rolled back and tried again, up to 8 times in about 13 seconds, before it fails with
//! [`MigrateError::Failed`] (SQLSTATE `55P03`). Store migrations run with `SET LOCAL search_path` set to the
//! store, so their SQL uses unqualified names. On a connection already in a transaction, each migration is
//! a savepoint, and these `SET LOCAL` settings stay set until that transaction ends. A migration that was
//! already applied is compared with the embedded text by its SHA-256 checksum; an edited migration fails with
//! [`MigrateError::ChecksumMismatch`].
//!
//! Migrations are expand/contract: a database migrated by a newer release stays usable by older releases
//! down to the scope's `min_compatible` version. A runner whose newest migration is below `min_compatible`
//! refuses to run with [`MigrateError::CrateTooOld`].

use std::{collections::BTreeMap, fmt};

use futures_util::future::BoxFuture;
use sha2::{Digest, Sha256};
use sqlx::{Connection, Executor, PgConnection};

use pges_core::{interval, store as core_store};

use crate::{
    admin, error, lock,
    sql::{statement, template, typed::Query as _},
    store,
};

/// The scope name of the shared `pges` schema.
pub const SHARED_SCOPE: &str = "pges";

/// How the runner applies migrations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct MigrateConfig {
    /// How long one run ([`run_shared`], [`run_store`], [`run`] or [`run_all`]) waits in all for the migration
    /// lock, and the maintenance locks of the stores it migrates, while other sessions hold them, before it
    /// fails with [`MigrateError::LockTimeout`]. Only time spent
    /// waiting counts, not time spent applying migrations. Default [`lock::DEFAULT_WAIT`] (60 s). A run
    /// that finds every migration applied takes no lock and never waits.
    pub lock_wait: interval::Interval,
}

impl MigrateConfig {
    /// The same configuration, waiting at most `wait` for the migration lock.
    #[must_use]
    pub fn with_lock_wait(mut self, wait: interval::Interval) -> Self {
        self.lock_wait = wait;
        self
    }
}

impl Default for MigrateConfig {
    fn default() -> Self {
        Self {
            lock_wait: lock::DEFAULT_WAIT,
        }
    }
}

/// One embedded migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    version: SchemaVersion,
    name: &'static str,
    sql: &'static str,
    min_compatible: SchemaVersion,
}

impl Migration {
    /// The migration's version within its scope, starting at 1.
    pub const fn version(&self) -> SchemaVersion {
        self.version
    }

    /// The migration's name, such as `0001_init`.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// The SQL text.
    pub const fn sql(&self) -> &'static str {
        self.sql
    }

    /// The oldest schema version of the scope that crates must support once this migration is applied.
    pub const fn min_compatible(&self) -> SchemaVersion {
        self.min_compatible
    }

    /// The SHA-256 of the SQL text, as stored in `pges.migrations.checksum`.
    pub fn checksum(&self) -> [u8; 32] {
        Sha256::digest(self.sql.as_bytes()).into()
    }
}

/// A scope's schema version: the version of a migration, or of the newest one applied to a scope.
/// Migrations of a scope are numbered from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SchemaVersion(i32);

impl SchemaVersion {
    /// No migration: the version of a scope that does not exist yet.
    pub const NONE: Self = Self(0);

    /// The number.
    pub const fn get(self) -> i32 {
        self.0
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Migrations of the shared `pges` schema, in order.
pub const SHARED: &[Migration] = &[Migration {
    version: SchemaVersion(1),
    name: "0001_init",
    sql: include_str!("../migrations/pges/0001_init.sql"),
    min_compatible: SchemaVersion(1),
}];

/// Migrations of every store schema, in order.
pub const STORE: &[Migration] = &[Migration {
    version: SchemaVersion(1),
    name: "0001_init",
    sql: include_str!("../migrations/store/0001_init.sql"),
    min_compatible: SchemaVersion(1),
}];

/// Migrations of the outbox of a store created with [`store::Outbox::Enabled`], scope `<store>.outbox`,
/// in order. They are applied with the store, in the transaction that creates it; a store created without the
/// outbox never gets them.
pub const OUTBOX: &[Migration] = &[Migration {
    version: SchemaVersion(1),
    name: "opt_outbox",
    sql: include_str!("../migrations/store/opt_outbox.sql"),
    min_compatible: SchemaVersion(1),
}];

/// The migrations the runner applies to each kind of scope: [`SHARED`], [`STORE`] and [`OUTBOX`], or a test's.
#[derive(Debug, Clone, Copy)]
struct Catalog {
    shared: &'static [Migration],
    store: &'static [Migration],
    outbox: &'static [Migration],
}

const EMBEDDED: Catalog = Catalog {
    shared: SHARED,
    store: STORE,
    outbox: OUTBOX,
};

/// The scope of a store's outbox migrations: `<store>.outbox`. Store names cannot contain a `.`, so it is
/// never a store's own scope.
pub(crate) fn outbox_scope(store: &core_store::StoreName) -> String {
    format!("{store}.{OUTBOX_SCOPE_SUFFIX}")
}

/// Applies every [`SHARED`] migration the database does not have yet.
///
/// Fails if an applied migration was edited, or if the database requires a newer crate. Fails with
/// [`MigrateError::SharedSchemaNotOwned`], before it reads or writes anything in the schema, when a schema
/// `pges` exists and the current role (`current_user`) is not its owner, whatever the schema holds: migrate
/// as the owner, or `SET ROLE` to it first.
///
/// Run it on a connection outside a transaction. Each migration then runs in a transaction of its own, which a
/// dropped future rolls back. On a connection already inside a transaction, each is a savepoint instead, and a
/// future dropped while one begins rolls back the caller's whole transaction without its `Transaction`
/// knowing, so its commit does nothing.
pub fn run_shared<'a>(
    conn: &'a mut PgConnection,
    config: MigrateConfig,
) -> BoxFuture<'a, Result<(), MigrateError>> {
    Box::pin(async move {
        let mut wait = lock::LockWait::new(config.lock_wait);
        migrate_scope(conn, Target::Shared, EMBEDDED, &mut wait).await
    })
}

/// Creates the store `name` from `definition` if it does not exist, then applies every [`STORE`] migration it
/// does not have yet, and every [`OUTBOX`] migration of a store with the outbox. [`run_shared`] must have run
/// first.
///
/// Store creation is one transaction: the schema, its `pges.stores` row, every [`STORE`] migration and the
/// options in `definition` (with the outbox, every [`OUTBOX`] migration), so a store never exists part-way
/// migrated. The definition of an existing
/// store is never changed, and `definition` is then not read. A database holds stores of one outbox kind; a
/// store whose [`store::StoreDefinition::outbox`] differs from the existing stores' fails with
/// [`MigrateError::OutboxMismatch`]. Creating a store without the outbox fails with [`MigrateError::Failed`]
/// (SQLSTATE 42501) when the `pges` publication exists and the role lacks the privileges of its owner, which
/// adding the store's `commits` to it needs. Without the publication the store is created outside it, and the
/// logical source adds it.
///
/// Each store migration also holds the store's maintenance lock, so it never runs while an
/// [`Admin`](crate::admin::Admin) operation of the store does. It waits for that lock as for the migration
/// lock, within [`MigrateConfig::lock_wait`].
///
/// Unlike [`run_shared`], it does not check who owns the schema `pges`: it trusts the schema the owner
/// migrated, so a role granted the store creator's privileges there can create stores without owning it. Call
/// it alone only after the owner ran [`run_shared`] (or [`run`]); on a database whose `pges` may belong to
/// someone else, run [`run`], which checks first. It does check the shared scope's version, before it changes
/// anything: [`MigrateError::SharedSchemaMissing`] or [`MigrateError::SharedSchemaBehind`] until the owner
/// migrated it to this crate's version, [`MigrateError::CrateTooOld`] or [`MigrateError::ChecksumMismatch`]
/// (scope `pges`) as [`run_shared`] would fail.
///
/// Run it on a connection outside a transaction. Each migration then runs in a transaction of its own, which a
/// dropped future rolls back. On a connection already inside a transaction, each is a savepoint instead, and a
/// future dropped while one begins rolls back the caller's whole transaction without its `Transaction`
/// knowing, so its commit does nothing.
pub fn run_store<'a>(
    conn: &'a mut PgConnection,
    name: &'a core_store::StoreName,
    definition: &'a store::StoreDefinition,
    config: MigrateConfig,
) -> BoxFuture<'a, Result<(), MigrateError>> {
    Box::pin(create_or_migrate_store(
        conn, name, definition, config, EMBEDDED,
    ))
}

/// Runs [`run_shared`], then [`run_store`]. [`MigrateConfig::lock_wait`] bounds both together.
///
/// Run it on a connection outside a transaction. Each migration then runs in a transaction of its own, which a
/// dropped future rolls back. On a connection already inside a transaction, each is a savepoint instead, and a
/// future dropped while one begins rolls back the caller's whole transaction without its `Transaction`
/// knowing, so its commit does nothing.
pub fn run<'a>(
    conn: &'a mut PgConnection,
    name: &'a core_store::StoreName,
    definition: &'a store::StoreDefinition,
    config: MigrateConfig,
) -> BoxFuture<'a, Result<(), MigrateError>> {
    Box::pin(async move {
        let mut wait = lock::LockWait::new(config.lock_wait);
        migrate_scope(conn, Target::Shared, EMBEDDED, &mut wait).await?;
        migrate_store(conn, name, Some(definition), EMBEDDED, &mut wait).await
    })
}

/// Migrates the whole database: runs [`run_shared`], then applies the missing [`STORE`] and [`OUTBOX`]
/// migrations of every existing store, in name order. It creates no store. [`MigrateConfig::lock_wait`]
/// bounds the whole run.
///
/// Run it as the owner of the schema `pges`, as [`run_shared`] requires, before a release that needs the new
/// schema starts; another role fails with [`MigrateError::SharedSchemaNotOwned`] before anything changes. It
/// stops at the first scope that fails; the scopes migrated before stay migrated, and running it again
/// continues. [`status`] shows where each scope stands.
///
/// It migrates every store as the same role. A store migration creates and alters that store's objects, so
/// the role must own them as well: a store another role created, whose schema it may not create in or whose
/// tables it does not own, fails with [`MigrateError::Failed`] (SQLSTATE 42501) when it has a migration to
/// apply. Migrate such a store with [`run_store`] as its owner first; `run_all` then finds it current.
///
/// Run it on a connection outside a transaction, as [`run`].
pub fn run_all(
    conn: &mut PgConnection,
    config: MigrateConfig,
) -> BoxFuture<'_, Result<(), MigrateError>> {
    Box::pin(async move {
        let mut wait = lock::LockWait::new(config.lock_wait);
        migrate_scope(conn, Target::Shared, EMBEDDED, &mut wait).await?;
        for store_name in store_names(conn).await.map_err(MigrateError::database)? {
            migrate_store(conn, &store_name, None, EMBEDDED, &mut wait).await?;
        }

        Ok(())
    })
}

/// Reports where each scope of the database stands against this crate's migrations: the shared scope, then
/// each store by name, each store's outbox scope right after the store. It changes nothing and takes no lock.
///
/// A database without the shared schema reports only the shared scope, as [`ScopeState::Missing`].
pub async fn status(conn: &mut PgConnection) -> Result<Vec<ScopeStatus>, error::DbError> {
    let shared = scope_status(conn, Scope::Shared).await?;
    if shared.state == ScopeState::Missing {
        return Ok(vec![shared]);
    }

    let mut report = vec![shared];
    for store_name in store_names(conn).await? {
        report.push(scope_status(conn, Scope::Store(store_name.clone())).await?);
        let outbox = scope_status(conn, Scope::Outbox(store_name)).await?;
        if outbox.state != ScopeState::Missing {
            report.push(outbox);
        }
    }

    Ok(report)
}

/// Where a scope stands against this crate's migrations, as [`status`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScopeStatus {
    /// The scope.
    pub scope: Scope,
    /// Its schema version: the newest migration applied, by this crate or a newer release.
    /// [`SchemaVersion::NONE`] if the scope does not exist.
    pub schema_version: SchemaVersion,
    /// The oldest schema version crates must support to use it. [`SchemaVersion::NONE`] if the scope does not
    /// exist.
    pub min_compatible: SchemaVersion,
    /// The newest migration this crate embeds for the scope.
    pub embedded: SchemaVersion,
    /// The embedded migrations not applied yet, in order: what [`run_all`] would apply.
    pub pending: Vec<Migration>,
    /// What that means for this crate.
    pub state: ScopeState,
}

/// A migration scope.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Scope {
    /// The shared `pges` schema.
    Shared,
    /// A store's schema.
    Store(core_store::StoreName),
    /// A store's outbox, scope `<store>.outbox`.
    Outbox(core_store::StoreName),
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shared => f.write_str(SHARED_SCOPE),
            Self::Store(store_name) => f.write_str(store_name.as_str()),
            Self::Outbox(store_name) => f.write_str(&outbox_scope(store_name)),
        }
    }
}

/// How a scope compares with this crate's migrations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum ScopeState {
    /// Every embedded migration is applied, and no newer one.
    Current,
    /// A newer release migrated the scope further, and it still supports this crate.
    Ahead,
    /// Embedded migrations are missing: [`run_all`] applies them. This crate refuses to open a store whose
    /// scopes are behind.
    Behind,
    /// The scope's `min_compatible` is above this crate's newest migration: a newer release retired this one.
    CrateTooOld,
    /// An applied migration differs from the embedded one with this version.
    ChecksumMismatch(SchemaVersion),
    /// The scope does not exist: the shared schema was never migrated.
    Missing,
}

/// The migrations could not be applied.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MigrateError {
    /// The shared `pges` schema is missing; run [`run_shared`] first.
    #[error("the shared pges schema is missing; run the shared migrations first")]
    SharedSchemaMissing,
    /// The shared `pges` schema is older than this crate needs, so [`run_store`] changed nothing; its owner
    /// runs [`run_shared`] (or [`run_all`]) first.
    #[error(
        "the shared pges schema is at version {database}, this crate needs {required}; run the shared \
         migrations first"
    )]
    SharedSchemaBehind {
        /// The shared scope's schema version in the database.
        database: SchemaVersion,
        /// The schema version this crate needs for it.
        required: SchemaVersion,
    },
    /// The schema `pges` belongs to another role than the migrating one (`current_user`). A schema's owner
    /// may drop any table in it and put its own in its place, whose triggers then run as each role that
    /// writes to it, so the runner neither reads nor writes it, whatever it holds. Nothing was changed.
    /// Migrate as `owner` (a login role that inherits from a NOLOGIN owner runs `SET ROLE <owner>` first),
    /// or drop the schema if nobody should own it. Being a superuser or a member of `owner` is not enough.
    #[error(
        "schema pges belongs to {owner}, not to the migrating role; migrate as {owner} (SET ROLE {owner}) or \
         drop the schema"
    )]
    SharedSchemaNotOwned {
        /// The schema's owner.
        owner: String,
    },
    /// An applied migration differs from the embedded one.
    #[error("migration {version} ({name}) of scope {scope} was applied with a different text")]
    ChecksumMismatch {
        /// The scope.
        scope: String,
        /// The migration's version.
        version: SchemaVersion,
        /// The migration's name.
        name: &'static str,
    },
    /// The database was migrated by a release that no longer supports this crate's schema version.
    #[error(
        "scope {scope} requires schema version {min_compatible} or newer; this crate knows {crate_version}"
    )]
    CrateTooOld {
        /// The scope.
        scope: String,
        /// The oldest schema version the database still supports.
        min_compatible: SchemaVersion,
        /// The newest schema version this crate knows.
        crate_version: SchemaVersion,
    },
    /// The store would be created with [`store::StoreDefinition::outbox`] set differently from the database's
    /// other stores. A database is sequenced by one kind of source, so either every store has the outbox or
    /// none has. Nothing was created.
    #[error(
        "store {store} cannot be created with outbox {outbox:?}: the database's other stores differ"
    )]
    OutboxMismatch {
        /// The store that was not created.
        store: core_store::StoreName,
        /// Its outbox setting.
        outbox: store::Outbox,
    },
    /// A migration's SQL failed. A statement that kept timing out waiting for a table lock fails with SQLSTATE
    /// `55P03`, after the migration was rolled back and tried again for about 13 seconds; nothing of it is
    /// applied, and running the migrations again retries.
    #[error("migration {version} ({name}) of scope {scope} failed")]
    Failed {
        /// The scope.
        scope: String,
        /// The migration's version.
        version: SchemaVersion,
        /// The migration's name.
        name: &'static str,
        /// The database error.
        source: error::DbError,
    },
    /// The migration lock, or a store's maintenance lock, stayed taken by another session for longer than
    /// [`MigrateConfig::lock_wait`]. The migrations applied before the wait stay applied; running it again
    /// continues.
    #[error(transparent)]
    LockTimeout(lock::LockTimeout),
    /// The runner's own queries failed.
    #[error(transparent)]
    Database(error::DbError),
}

impl MigrateError {
    fn database(source: sqlx::Error) -> Self {
        Self::Database(source.into())
    }

    /// A statement timed out waiting for a table lock (SQLSTATE 55P03), and the migration was rolled back.
    fn is_lock_not_available(&self) -> bool {
        let code = match self {
            Self::Failed { source, .. } | Self::Database(source) => source.code(),
            _ => None,
        };

        admin::is_lock_not_available(code.as_deref())
    }
}

/// The newest version of `migrations`: the schema version this crate needs a scope at, and the one it
/// compares the scope's `min_compatible` with. [`SchemaVersion::NONE`] for no migrations.
pub fn latest_version(migrations: &[Migration]) -> SchemaVersion {
    migrations.last().map_or(SchemaVersion::NONE, |m| m.version)
}

/// The scopes [`crate_too_old`] and [`schema_behind`] read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Scopes<'a> {
    /// The shared `pges` scope and one store's.
    OneStore(&'a core_store::StoreName),
    /// The shared `pges` scope and every store's.
    AllStores,
}

/// A scope that no longer supports this crate: a newer release migrated it and raised its `min_compatible`
/// above this crate's newest migration.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CrateTooOld {
    /// `pges`, a store's name, or a store's outbox scope (`<store>.outbox`).
    pub scope: String,
    /// The oldest schema version the scope still supports.
    pub min_compatible: SchemaVersion,
    /// The newest schema version this crate knows for the scope.
    pub crate_version: SchemaVersion,
}

/// Finds a scope that no longer supports this crate, the check [`store::Store::open`] makes at start: the
/// shared scope first, then stores by name, each store's outbox scope right after the store. `None` when every
/// scope read supports it.
///
/// Subscriptions and the sequencer run it after a lease renewal or acquire was refused. Both carry the same
/// check, so a process this crate's version cannot serve any more loses its lease within one renewal, a
/// standby takes none, and either stops instead of standing by.
pub async fn crate_too_old(
    conn: &mut PgConnection,
    scopes: Scopes<'_>,
) -> Result<Option<CrateTooOld>, error::DbError> {
    let (shared_version, store_version, outbox_version) = (
        latest_version(SHARED),
        latest_version(STORE),
        latest_version(OUTBOX),
    );
    let store = match scopes {
        Scopes::OneStore(store) => Some(store.as_str()),
        Scopes::AllStores => None,
    };
    let row = statement::too_old::Query::fixed()
        .bind(statement::too_old::Params {
            shared_version: shared_version.get(),
            store_version: store_version.get(),
            store,
            outbox_version: outbox_version.get(),
        })
        .fetch_optional(conn)
        .await?;

    Ok(row.map(|row| CrateTooOld {
        crate_version: if row.scope == SHARED_SCOPE {
            shared_version
        } else if row.scope.ends_with(&format!(".{OUTBOX_SCOPE_SUFFIX}")) {
            outbox_version
        } else {
            store_version
        },
        scope: row.scope,
        min_compatible: SchemaVersion(row.min_compatible),
    }))
}

/// A scope whose schema is older than this crate needs: the release's migrations have not run on it yet.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SchemaBehind {
    /// `pges`, a store's name, or a store's outbox scope (`<store>.outbox`).
    pub scope: String,
    /// The scope's schema version in the database.
    pub database: SchemaVersion,
    /// The schema version this crate needs for the scope.
    pub required: SchemaVersion,
}

/// Finds a scope whose schema is older than this crate needs, the check [`store::Store::open`] makes at start
/// ([`store::OpenError::SchemaBehind`]): the shared scope first, then stores by name, each store's outbox scope
/// right after the store. `None` when every scope read is at this crate's version or newer.
///
/// Subscriptions and the sequencer run it after a lease renewal or acquire was refused, as [`crate_too_old`]:
/// both statements also refuse while a scope is behind, so a process started before the migrations ran
/// takes no lease, and stops instead of running its statements on the older schema.
pub async fn schema_behind(
    conn: &mut PgConnection,
    scopes: Scopes<'_>,
) -> Result<Option<SchemaBehind>, error::DbError> {
    let (shared_version, store_version, outbox_version) = (
        latest_version(SHARED),
        latest_version(STORE),
        latest_version(OUTBOX),
    );
    let store = match scopes {
        Scopes::OneStore(store) => Some(store.as_str()),
        Scopes::AllStores => None,
    };
    let row = statement::behind::Query::fixed()
        .bind(statement::behind::Params {
            shared_version: shared_version.get(),
            store_version: store_version.get(),
            store,
            outbox_version: outbox_version.get(),
        })
        .fetch_optional(conn)
        .await?;

    Ok(row.map(|row| SchemaBehind {
        required: if row.scope == SHARED_SCOPE {
            shared_version
        } else if row.scope.ends_with(&format!(".{OUTBOX_SCOPE_SUFFIX}")) {
            outbox_version
        } else {
            store_version
        },
        scope: row.scope,
        database: SchemaVersion(row.schema_version),
    }))
}

/// How a scope's schema compares with what this crate needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Compatibility {
    Compatible,
    Missing,
    Behind {
        database: SchemaVersion,
        required: SchemaVersion,
    },
    CrateTooOld {
        min_compatible: SchemaVersion,
        crate_version: SchemaVersion,
    },
    ChecksumMismatch {
        version: SchemaVersion,
    },
}

/// Compares a scope in the database with `migrations`: its schema version, its compatibility window and the
/// checksums of the migrations both know.
pub(crate) async fn compatibility(
    conn: &mut PgConnection,
    scope: &str,
    migrations: &[Migration],
) -> Result<Compatibility, sqlx::Error> {
    let Some(row) = scope_row(conn, scope).await? else {
        return Ok(Compatibility::Missing);
    };
    let crate_version = latest_version(migrations);
    let applied = applied_migrations(conn, scope).await?;

    Ok(
        match compare(row.schema_version, row.min_compatible, migrations, &applied) {
            ScopeState::CrateTooOld => Compatibility::CrateTooOld {
                min_compatible: row.min_compatible,
                crate_version,
            },
            ScopeState::Behind => Compatibility::Behind {
                database: row.schema_version,
                required: crate_version,
            },
            ScopeState::ChecksumMismatch(version) => Compatibility::ChecksumMismatch { version },
            ScopeState::Missing => Compatibility::Missing,
            ScopeState::Current | ScopeState::Ahead => Compatibility::Compatible,
        },
    )
}

/// SQLSTATE raised by `pges.check_one_source_kind` when a store's outbox flag differs from the other
/// stores'.
const OUTBOX_MISMATCH: &str = "PGE02";

const OUTBOX_SCOPE_SUFFIX: &str = "outbox";

/// Recorded with each migration the runner applies (`pges.migrations.crate_version`), to tell which release
/// migrated a database.
const CRATE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Whether every migration is applied, failing on an edited one.
fn is_current(
    scope: &str,
    migrations: &[Migration],
    applied: &BTreeMap<SchemaVersion, Vec<u8>>,
) -> Result<bool, MigrateError> {
    let mut current = true;
    for migration in migrations {
        match applied.get(&migration.version) {
            Some(checksum) => verify_checksum(scope, migration, checksum)?,
            None => current = false,
        }
    }

    Ok(current)
}

fn verify_checksum(
    scope: &str,
    migration: &Migration,
    checksum: &[u8],
) -> Result<(), MigrateError> {
    if checksum == migration.checksum() {
        return Ok(());
    }

    Err(MigrateError::ChecksumMismatch {
        scope: scope.to_owned(),
        version: migration.version,
        name: migration.name,
    })
}

async fn ensure_supported(
    conn: &mut PgConnection,
    scope: &str,
    crate_version: SchemaVersion,
) -> Result<(), MigrateError> {
    let row = statement::min_compatible::Query::fixed()
        .bind(statement::min_compatible::Params { scope })
        .fetch_optional(conn)
        .await
        .map_err(MigrateError::database)?;

    match row.map(|row| SchemaVersion(row.min_compatible)) {
        Some(min_compatible) if min_compatible > crate_version => Err(MigrateError::CrateTooOld {
            scope: scope.to_owned(),
            min_compatible,
            crate_version,
        }),
        _ => Ok(()),
    }
}

/// Refuses to migrate a store while the shared scope is missing, behind this crate, retired it, or holds an
/// edited migration: the store's migrations may depend on the shared schema of the same release.
async fn ensure_shared_current(
    conn: &mut PgConnection,
    catalog: Catalog,
) -> Result<(), MigrateError> {
    let compatibility = compatibility(conn, SHARED_SCOPE, catalog.shared)
        .await
        .map_err(MigrateError::database)?;

    match compatibility {
        Compatibility::Compatible => Ok(()),
        Compatibility::Missing => Err(MigrateError::SharedSchemaMissing),
        Compatibility::Behind { database, required } => {
            Err(MigrateError::SharedSchemaBehind { database, required })
        }
        Compatibility::CrateTooOld {
            min_compatible,
            crate_version,
        } => Err(MigrateError::CrateTooOld {
            scope: SHARED_SCOPE.to_owned(),
            min_compatible,
            crate_version,
        }),
        Compatibility::ChecksumMismatch { version } => Err(MigrateError::ChecksumMismatch {
            scope: SHARED_SCOPE.to_owned(),
            version,
            name: catalog
                .shared
                .iter()
                .find(|migration| migration.version == version)
                .map_or("", |migration| migration.name),
        }),
    }
}

/// Refuses a `pges` schema that belongs to another role than `current_user`. It reads the catalog only, so
/// nothing in the schema (a `pges.migrations` its owner filled in, a view in place of a table) can make it
/// pass, and it runs before the runner reads or writes the schema.
async fn ensure_shared_schema_owned(conn: &mut PgConnection) -> Result<(), MigrateError> {
    let row = statement::shared_schema_owner::Query::fixed()
        .bind(statement::shared_schema_owner::Params {})
        .fetch_optional(conn)
        .await
        .map_err(MigrateError::database)?;

    match row {
        Some(row) if row.owned != Some(true) => Err(MigrateError::SharedSchemaNotOwned {
            owner: row.owner.unwrap_or_default(),
        }),
        _ => Ok(()),
    }
}

/// What one pass of the runner migrates.
#[derive(Debug, Clone, Copy)]
enum Target<'a> {
    Shared,
    /// A store, created from the definition if it does not exist. Without one, a missing store is skipped.
    Store(
        &'a core_store::StoreName,
        Option<&'a store::StoreDefinition>,
    ),
    Outbox(&'a core_store::StoreName),
}

impl Target<'_> {
    fn scope(&self) -> String {
        match self {
            Self::Shared => SHARED_SCOPE.to_owned(),
            Self::Store(store_name, _) => store_name.as_str().to_owned(),
            Self::Outbox(store_name) => outbox_scope(store_name),
        }
    }

    fn migrations(&self, catalog: Catalog) -> &'static [Migration] {
        match self {
            Self::Shared => catalog.shared,
            Self::Store(..) => catalog.store,
            Self::Outbox(_) => catalog.outbox,
        }
    }

    fn store(&self) -> Option<&core_store::StoreName> {
        match self {
            Self::Shared => None,
            Self::Store(store_name, _) | Self::Outbox(store_name) => Some(store_name),
        }
    }
}

/// How one try at a migration ended.
enum Attempt {
    /// Applied, or found applied.
    Done,
    /// Created the store with every migration of its scopes.
    Created,
    /// A lock was taken by another session; nothing was done.
    Busy(lock::Lock),
}

/// [`run_store`] with the migrations of `catalog`.
async fn create_or_migrate_store(
    conn: &mut PgConnection,
    store_name: &core_store::StoreName,
    definition: &store::StoreDefinition,
    config: MigrateConfig,
    catalog: Catalog,
) -> Result<(), MigrateError> {
    ensure_shared_current(conn, catalog).await?;
    let mut wait = lock::LockWait::new(config.lock_wait);

    migrate_store(conn, store_name, Some(definition), catalog, &mut wait).await
}

/// Migrates a store's scope, then its outbox scope.
async fn migrate_store(
    conn: &mut PgConnection,
    store_name: &core_store::StoreName,
    definition: Option<&store::StoreDefinition>,
    catalog: Catalog,
    wait: &mut lock::LockWait,
) -> Result<(), MigrateError> {
    migrate_scope(conn, Target::Store(store_name, definition), catalog, wait).await?;
    migrate_scope(conn, Target::Outbox(store_name), catalog, wait).await
}

/// Applies the migrations of one scope that are missing, each in a transaction of its own. A migration whose
/// statement times out waiting for a table lock is rolled back and tried again ([`admin::LockRetry`]).
async fn migrate_scope(
    conn: &mut PgConnection,
    target: Target<'_>,
    catalog: Catalog,
    wait: &mut lock::LockWait,
) -> Result<(), MigrateError> {
    let scope = target.scope();
    let migrations = target.migrations(catalog);
    let latest = latest_version(migrations);

    if let Target::Shared = target {
        ensure_shared_schema_owned(conn).await?;
    }
    let exists = match target {
        Target::Store(store_name, definition) => {
            let exists = store_exists(conn, store_name.as_str()).await?;
            if !exists && definition.is_none() {
                return Ok(());
            }
            exists
        }
        Target::Shared | Target::Outbox(_) => true,
    };
    if exists {
        let applied = applied_migrations(conn, &scope)
            .await
            .map_err(MigrateError::database)?;
        // A store created without the outbox has no outbox scope, and never gets one.
        if let Target::Outbox(_) = target
            && applied.is_empty()
        {
            return Ok(());
        }
        if is_current(&scope, migrations, &applied)? {
            return ensure_supported(conn, &scope, latest).await;
        }
    }

    for migration in migrations {
        let mut retry = admin::LockRetry::new();
        loop {
            match migrate_one(conn, target, catalog, &scope, migration, latest, wait).await {
                Ok(Attempt::Done) => break,
                Ok(Attempt::Created) => return Ok(()),
                Ok(Attempt::Busy(busy)) => {
                    wait.busy();
                    if wait.exhausted() {
                        return Err(lock_timeout(conn, busy, wait).await);
                    }
                    wait.pause().await;
                }
                Err(error) if error.is_lock_not_available() && retry.can_retry() => {
                    retry.pause().await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    Ok(())
}

/// Applies one migration in a transaction of its own, unless it is applied already, or creates a missing
/// store with all of its migrations. The transaction holds the migration lock and, for a store's scopes, the
/// store's maintenance lock; it is rolled back as soon as either is taken by another session, so a waiting
/// runner holds neither.
async fn migrate_one(
    conn: &mut PgConnection,
    target: Target<'_>,
    catalog: Catalog,
    scope: &str,
    migration: &Migration,
    latest: SchemaVersion,
    wait: &mut lock::LockWait,
) -> Result<Attempt, MigrateError> {
    let mut tx = conn.begin().await.map_err(MigrateError::database)?;
    if let Some(busy) = try_locks(&mut tx, target)
        .await
        .map_err(MigrateError::database)?
    {
        tx.rollback().await.map_err(MigrateError::database)?;
        return Ok(Attempt::Busy(busy));
    }
    wait.taken();
    tx.execute(statement::MIGRATE_SESSION.sql())
        .await
        .map_err(MigrateError::database)?;

    if let Target::Store(store_name, definition) = target
        && !store_exists(&mut tx, scope).await?
    {
        let Some(definition) = definition else {
            return Ok(Attempt::Done);
        };
        create_store(&mut tx, store_name, definition, catalog).await?;
        tx.commit().await.map_err(MigrateError::database)?;
        return Ok(Attempt::Created);
    }

    let applied = applied_migrations(&mut tx, scope)
        .await
        .map_err(MigrateError::database)?;
    if let Some(checksum) = applied.get(&migration.version) {
        verify_checksum(scope, migration, checksum)?;
        return Ok(Attempt::Done);
    }
    if !applied.is_empty() {
        ensure_supported(&mut tx, scope, latest).await?;
    }

    if let Some(store_name) = target.store() {
        set_search_path(&mut tx, store_name).await?;
    }
    apply(&mut tx, scope, migration).await?;
    tx.commit().await.map_err(MigrateError::database)?;

    Ok(Attempt::Done)
}

/// Tries the locks a migration of `target` holds: the migration lock, then for a store's scopes the store's
/// maintenance lock. `None`: both taken until the transaction ends; otherwise the lock that was busy.
async fn try_locks(
    conn: &mut PgConnection,
    target: Target<'_>,
) -> Result<Option<lock::Lock>, sqlx::Error> {
    if !try_lock(conn).await? {
        return Ok(Some(lock::Lock::Migration));
    }
    let Some(store_name) = target.store() else {
        return Ok(None);
    };

    let taken = statement::migrate_maintain_lock::Query::fixed()
        .bind(statement::migrate_maintain_lock::Params {
            store: store_name.as_str(),
        })
        .fetch_one(conn)
        .await?
        .pg_try_advisory_xact_lock;

    Ok((!taken).then(|| lock::Lock::Maintenance(store_name.clone())))
}

/// The error of a run whose lock wait ran out while `busy` was taken, naming its holder.
async fn lock_timeout(
    conn: &mut PgConnection,
    busy: lock::Lock,
    wait: &lock::LockWait,
) -> MigrateError {
    let holder = match &busy {
        lock::Lock::Maintenance(store_name) => {
            admin::maintain_lock_holder(conn, store_name.as_str()).await
        }
        _ => lock_holder(conn).await,
    };

    match holder {
        Ok(holder) => MigrateError::LockTimeout(lock::LockTimeout {
            lock: busy,
            waited: wait.waited(),
            holder,
        }),
        Err(error) => MigrateError::database(error),
    }
}

/// Tries the migration lock once: the `pges` row of `pges.scopes`, which only roles with `UPDATE` on the
/// table can lock. Before the first shared migration created the table, an advisory lock stands for it; the
/// row is then locked too if the table exists by the time the advisory lock is taken, so a runner never holds
/// only the advisory lock while another holds the row.
async fn try_lock(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    if !scopes_table_exists(conn).await? {
        let locked = statement::migrate_bootstrap_lock::Query::fixed()
            .bind(statement::migrate_bootstrap_lock::Params {})
            .fetch_one(&mut *conn)
            .await?
            .pg_try_advisory_xact_lock;
        if !locked || !scopes_table_exists(conn).await? {
            return Ok(locked);
        }
    }

    let row = statement::migrate_lock::Query::fixed()
        .bind(statement::migrate_lock::Params {})
        .fetch_optional(conn)
        .await?;

    Ok(row.is_some())
}

/// The session holding the migration lock, if PostgreSQL shows one.
async fn lock_holder(conn: &mut PgConnection) -> Result<Option<lock::LockHolder>, sqlx::Error> {
    let row = if scopes_table_exists(conn).await? {
        statement::migrate_lock_holder::Query::fixed()
            .bind(statement::migrate_lock_holder::Params {})
            .fetch_optional(conn)
            .await?
            .map(|row| (row.pid, row.role))
    } else {
        statement::migrate_bootstrap_holder::Query::fixed()
            .bind(statement::migrate_bootstrap_holder::Params {})
            .fetch_optional(conn)
            .await?
            .map(|row| (row.pid, row.role))
    };

    Ok(row.and_then(|(pid, role)| lock::LockHolder::from_row(pid, role)))
}

async fn scopes_table_exists(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    Ok(statement::scopes_table_exists::Query::fixed()
        .bind(statement::scopes_table_exists::Params {})
        .fetch_one(conn)
        .await?
        .exists)
}

/// Applied migrations of a scope by version, with their checksums. Empty before the shared schema exists.
async fn applied_migrations(
    conn: &mut PgConnection,
    scope: &str,
) -> Result<BTreeMap<SchemaVersion, Vec<u8>>, sqlx::Error> {
    let table_exists = statement::migrations_table_exists::Query::fixed()
        .bind(statement::migrations_table_exists::Params {})
        .fetch_one(&mut *conn)
        .await?
        .exists;
    if !table_exists {
        return Ok(BTreeMap::new());
    }

    let rows = statement::applied_migrations::Query::fixed()
        .bind(statement::applied_migrations::Params { scope })
        .fetch_all(conn)
        .await?;

    Ok(rows
        .into_iter()
        .map(|row| (SchemaVersion(row.version), row.checksum))
        .collect())
}

/// The stores of the database, by name.
async fn store_names(conn: &mut PgConnection) -> Result<Vec<core_store::StoreName>, sqlx::Error> {
    let rows = statement::list_stores::Query::fixed()
        .bind(statement::list_stores::Params {})
        .fetch_all(conn)
        .await?;

    rows.into_iter()
        .map(|row| {
            core_store::StoreName::parse(row.schema_name)
                .map_err(|error| sqlx::Error::Decode(error.into()))
        })
        .collect()
}

/// A scope's row in `pges.scopes`.
struct ScopeRow {
    schema_version: SchemaVersion,
    min_compatible: SchemaVersion,
}

async fn scope_row(conn: &mut PgConnection, scope: &str) -> Result<Option<ScopeRow>, sqlx::Error> {
    let scopes_exist = scopes_table_exists(conn).await?;
    if !scopes_exist {
        return Ok(None);
    }

    let row = statement::scope::Query::fixed()
        .bind(statement::scope::Params { scope })
        .fetch_optional(conn)
        .await?;

    Ok(row.map(|row| ScopeRow {
        schema_version: SchemaVersion(row.schema_version),
        min_compatible: SchemaVersion(row.min_compatible),
    }))
}

async fn scope_status(conn: &mut PgConnection, scope: Scope) -> Result<ScopeStatus, sqlx::Error> {
    let migrations = match &scope {
        Scope::Shared => SHARED,
        Scope::Store(_) => STORE,
        Scope::Outbox(_) => OUTBOX,
    };
    let name = scope.to_string();
    let row = scope_row(conn, &name).await?;
    let applied = applied_migrations(conn, &name).await?;
    let pending = migrations
        .iter()
        .filter(|migration| !applied.contains_key(&migration.version))
        .copied()
        .collect();
    let (schema_version, min_compatible, state) = match row {
        Some(row) => (
            row.schema_version,
            row.min_compatible,
            compare(row.schema_version, row.min_compatible, migrations, &applied),
        ),
        None => (
            SchemaVersion::NONE,
            SchemaVersion::NONE,
            ScopeState::Missing,
        ),
    };

    Ok(ScopeStatus {
        scope,
        schema_version,
        min_compatible,
        embedded: latest_version(migrations),
        pending,
        state,
    })
}

/// Where an existing scope stands against `migrations`. A crate the scope no longer supports comes first,
/// then a scope behind the crate, then an edited migration.
fn compare(
    schema_version: SchemaVersion,
    min_compatible: SchemaVersion,
    migrations: &[Migration],
    applied: &BTreeMap<SchemaVersion, Vec<u8>>,
) -> ScopeState {
    let crate_version = latest_version(migrations);
    if min_compatible > crate_version {
        return ScopeState::CrateTooOld;
    }
    if schema_version < crate_version {
        return ScopeState::Behind;
    }

    let edited = migrations.iter().find(|migration| {
        applied
            .get(&migration.version)
            .is_some_and(|checksum| checksum.as_slice() != migration.checksum())
    });
    match edited {
        Some(migration) => ScopeState::ChecksumMismatch(migration.version),
        None if schema_version > crate_version => ScopeState::Ahead,
        None => ScopeState::Current,
    }
}

async fn store_exists(conn: &mut PgConnection, store: &str) -> Result<bool, MigrateError> {
    let shared_exists = statement::stores_table_exists::Query::fixed()
        .bind(statement::stores_table_exists::Params {})
        .fetch_one(&mut *conn)
        .await
        .map_err(MigrateError::database)?
        .exists;
    if !shared_exists {
        return Err(MigrateError::SharedSchemaMissing);
    }

    let row = statement::store_exists::Query::fixed()
        .bind(statement::store_exists::Params { store })
        .fetch_one(conn)
        .await
        .map_err(MigrateError::database)?;

    Ok(row.exists)
}

/// Creates a store and applies every migration of its scope, and with the outbox every migration of its
/// outbox scope, in the caller's transaction: a store exists only at the crate's version, never part-way.
async fn create_store(
    conn: &mut PgConnection,
    store_name: &core_store::StoreName,
    definition: &store::StoreDefinition,
    catalog: Catalog,
) -> Result<(), MigrateError> {
    let store = store_name.as_str();
    let Some(first) = catalog.store.first() else {
        return Ok(());
    };
    let values = template::Values::new().store(store_name);

    conn.execute(statement::CREATE_SCHEMA.render_text(&values))
        .await
        .map_err(|e| failed(store, first, e))?;
    statement::insert_store::Query::fixed()
        .bind(statement::insert_store::Params {
            store,
            outbox: definition.outbox == store::Outbox::Enabled,
            max_clock_skew: store::interval(definition.max_clock_skew),
            max_txn_age: store::interval(definition.max_txn_age.get()),
        })
        .execute(&mut *conn)
        .await
        .map_err(|e| match error::sqlstate(&e).as_deref() {
            Some(OUTBOX_MISMATCH) => MigrateError::OutboxMismatch {
                store: store_name.clone(),
                outbox: definition.outbox,
            },
            _ => failed(store, first, e),
        })?;
    set_search_path(conn, store_name).await?;
    statement::set_stream_partitions::Query::fixed()
        .bind(statement::set_stream_partitions::Params {
            partitions: &definition.stream_partitions.get().to_string(),
        })
        .execute(&mut *conn)
        .await
        .map_err(|e| failed(store, first, e))?;

    for migration in catalog.store {
        apply(conn, store, migration).await?;
    }
    if definition.outbox == store::Outbox::Enabled {
        let scope = outbox_scope(store_name);
        for migration in catalog.outbox {
            apply(conn, &scope, migration).await?;
        }
    }

    Ok(())
}

async fn set_search_path(
    conn: &mut PgConnection,
    store: &core_store::StoreName,
) -> Result<(), MigrateError> {
    let set = statement::SET_SEARCH_PATH.render_text(&template::Values::new().store(store));
    conn.execute(set).await.map_err(MigrateError::database)?;

    Ok(())
}

/// Runs a migration's SQL, records it and moves the scope's compatibility window. The caller holds the
/// transaction and the lock.
async fn apply(
    conn: &mut PgConnection,
    scope: &str,
    migration: &Migration,
) -> Result<(), MigrateError> {
    conn.execute(migration.sql)
        .await
        .map_err(|e| failed(scope, migration, e))?;
    statement::record_migration::Query::fixed()
        .bind(statement::record_migration::Params {
            version: migration.version.0,
            scope,
            name: migration.name,
            checksum: &migration.checksum(),
            crate_version: CRATE_VERSION,
        })
        .execute(&mut *conn)
        .await
        .map_err(|e| failed(scope, migration, e))?;
    statement::set_scope_version::Query::fixed()
        .bind(statement::set_scope_version::Params {
            scope,
            schema_version: migration.version.0,
            min_compatible: migration.min_compatible.0,
        })
        .execute(&mut *conn)
        .await
        .map_err(|e| failed(scope, migration, e))?;

    Ok(())
}

fn failed(scope: &str, migration: &Migration, source: sqlx::Error) -> MigrateError {
    MigrateError::Failed {
        scope: scope.to_owned(),
        version: migration.version,
        name: migration.name,
        source: source.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrations_are_numbered_from_one_without_gaps() {
        for migrations in [SHARED, STORE, OUTBOX] {
            for (i, migration) in migrations.iter().enumerate() {
                assert_eq!(
                    migration.version.get() as usize,
                    i + 1,
                    "{}",
                    migration.name
                );
                assert!(migration.min_compatible <= migration.version);
            }
        }
    }

    #[test]
    fn checksums_are_sha256_of_the_text() {
        let checksum = SHARED[0].checksum();

        assert_eq!(checksum.len(), 32);
        assert_ne!(checksum, STORE[0].checksum());
    }

    /// Store and outbox scopes with a second migration each, as a later release has.
    const TWO_EACH: Catalog = Catalog {
        shared: SHARED,
        store: &[
            STORE[0],
            Migration {
                version: SchemaVersion(2),
                name: "0002_second",
                sql: "CREATE TABLE second_store ()",
                min_compatible: SchemaVersion(1),
            },
        ],
        outbox: &[
            OUTBOX[0],
            Migration {
                version: SchemaVersion(2),
                name: "0002_second",
                sql: "CREATE TABLE second_outbox ()",
                min_compatible: SchemaVersion(1),
            },
        ],
    };

    /// A second store migration that fails.
    const SECOND_FAILS: Catalog = Catalog {
        store: &[
            STORE[0],
            Migration {
                version: SchemaVersion(2),
                name: "0002_fails",
                sql: "SELECT 1 / 0",
                min_compatible: SchemaVersion(1),
            },
        ],
        ..TWO_EACH
    };

    async fn create(conn: &mut PgConnection, catalog: Catalog) -> Result<(), MigrateError> {
        let definition = store::StoreDefinition {
            outbox: store::Outbox::Enabled,
            ..store::StoreDefinition::default()
        };

        create_or_migrate_store(
            conn,
            &pges_core::store_name!("es"),
            &definition,
            MigrateConfig::default(),
            catalog,
        )
        .await
    }

    /// Store creation applies every migration of the store's scope and of its outbox scope, in the
    /// transaction that creates it.
    #[tokio::test]
    async fn a_new_store_gets_every_migration() -> anyhow::Result<()> {
        let db = pges_testing::TestDb::new().await?;
        let mut conn = db.connect().await?;

        create(&mut conn, TWO_EACH).await?;

        let applied: Vec<(String, i32, String)> = sqlx::query_as(
            "SELECT scope, version, name FROM pges.migrations WHERE scope <> 'pges' ORDER BY 1, 2",
        )
        .fetch_all(&mut conn)
        .await?;
        assert_eq!(
            applied,
            [
                ("es".into(), 1, "0001_init".into()),
                ("es".into(), 2, "0002_second".into()),
                ("es.outbox".into(), 1, "opt_outbox".into()),
                ("es.outbox".into(), 2, "0002_second".into()),
            ]
        );
        let versions: Vec<(String, i32)> = sqlx::query_as(
            "SELECT scope, schema_version FROM pges.scopes WHERE scope <> 'pges' ORDER BY 1",
        )
        .fetch_all(&mut conn)
        .await?;
        assert_eq!(versions, [("es".into(), 2), ("es.outbox".into(), 2)]);
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT relname::text FROM pg_class
             WHERE relnamespace = 'es'::regnamespace AND relname LIKE 'second_%' ORDER BY 1",
        )
        .fetch_all(&mut conn)
        .await?;
        assert_eq!(tables, ["second_outbox", "second_store"]);
        let crate_versions: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT crate_version FROM pges.migrations")
                .fetch_all(&mut conn)
                .await?;
        assert_eq!(crate_versions, [CRATE_VERSION]);

        conn.close().await?;
        db.cleanup().await
    }

    /// A store whose later migration fails is not created at all: no schema, no `pges.stores` row, no
    /// recorded migration. Before, the first migration was committed on its own, which left the store behind.
    #[tokio::test]
    async fn a_store_is_never_created_part_way() -> anyhow::Result<()> {
        let db = pges_testing::TestDb::new().await?;
        let mut conn = db.connect().await?;

        let error = create(&mut conn, SECOND_FAILS).await.unwrap_err();

        let MigrateError::Failed { scope, version, .. } = &error else {
            panic!("{error:?}");
        };
        assert_eq!((scope.as_str(), *version), ("es", SchemaVersion(2)));
        let (schemas, stores, migrations): (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM pg_namespace WHERE nspname = 'es'),
                    (SELECT count(*) FROM pges.stores),
                    (SELECT count(*) FROM pges.migrations WHERE scope <> 'pges')",
        )
        .fetch_one(&mut conn)
        .await?;
        assert_eq!((schemas, stores, migrations), (0, 0, 0));

        create(&mut conn, TWO_EACH).await?;
        let status = scope_status(&mut conn, Scope::Store(pges_core::store_name!("es"))).await?;
        assert_eq!(status.schema_version, SchemaVersion(2));

        conn.close().await?;
        db.cleanup().await
    }

    /// A store creator running a release with a shared migration the owner has not applied yet is refused
    /// before anything changes, instead of failing in a store migration that needs the new shared schema.
    #[tokio::test]
    async fn a_store_is_not_created_on_a_shared_schema_behind_the_crate() -> anyhow::Result<()> {
        const SHARED_AHEAD: Catalog = Catalog {
            shared: &[
                SHARED[0],
                Migration {
                    version: SchemaVersion(2),
                    name: "0002_second",
                    sql: "CREATE TABLE pges.second ()",
                    min_compatible: SchemaVersion(1),
                },
            ],
            ..TWO_EACH
        };
        let db = pges_testing::TestDb::new().await?;
        let mut conn = db.connect().await?;

        let error = create(&mut conn, SHARED_AHEAD).await.unwrap_err();

        assert!(
            matches!(
                error,
                MigrateError::SharedSchemaBehind {
                    database: SchemaVersion(1),
                    required: SchemaVersion(2),
                }
            ),
            "{error:?}"
        );
        let stores: i64 = sqlx::query_scalar("SELECT count(*) FROM pges.stores")
            .fetch_one(&mut conn)
            .await?;
        assert_eq!(stores, 0);

        conn.close().await?;
        db.cleanup().await
    }

    #[test]
    fn the_outbox_scope_is_never_a_store_scope() {
        let scope = outbox_scope(&pges_core::store_name!("es"));

        assert_eq!(scope, "es.outbox");
        assert!(core_store::StoreName::parse(scope).is_err());
    }
}

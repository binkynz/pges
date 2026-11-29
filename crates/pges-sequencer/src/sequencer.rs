//! The sequencer: one leader per database writes every store's log.

use std::{
    collections::BTreeSet, fmt, future::Future, num::NonZeroUsize, pin::Pin, sync::Arc,
    time::Duration,
};

use pges_postgres::sql::typed::Query as _;
use sqlx::{Connection, PgPool, Postgres, pool::PoolConnection, postgres::types::PgInterval};
use tokio::time::Instant;

use pges_core::{interval, lsn, store};
use pges_postgres::{error::DbResult as _, migrate};

#[cfg(feature = "watch-notify")]
use crate::notify;
use crate::{lease, log, source, sql::statement, watch};

/// Orders committed appends into each store's log, gap-free, as the single leader of its database.
///
/// Run one or more sequencers per database; they elect a leader through the lease row `pges.sequencer`. The
/// others wait in standby and take over once the leader's lease expires, or at once when the leader shuts
/// down gracefully.
///
/// Each batch is one transaction that starts with a fence check (`SELECT … FOR SHARE` on the lease row with
/// this term's fence), so a sequencer that lost its lease cannot write: a takeover bumps the fence, and
/// waits for a batch that already holds the row lock. Positions are assigned per store in source order and
/// carry on from the newest log row (or the coarse high-water mark, if `prune_log` removed the newest rows),
/// so they stay gap-free and unique across takeovers and restarts.
///
/// About once a second ([`SequencerConfig::token_interval`]) a batch also stores the source's resume token
/// and the coarse high-water marks (`pges.stores.last_position`, `categories.last_position`). After a
/// restart, commits the source delivers again are dropped against the log rows written since then.
///
/// The live high-water marks are announced in process through [`Sequencer::watch`].
///
/// ```no_run
/// # async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
/// use pges_sequencer::{outbox, sequencer};
///
/// let source = outbox::OutboxSource::new(pool.clone(), outbox::OutboxConfig::default());
/// let sequencer = sequencer::Sequencer::new(pool, source, sequencer::SequencerConfig::default());
/// let watch = sequencer.watch();
/// let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
/// let running = tokio::spawn(sequencer.run(async {
///     let _ = stopped.await;
/// }));
///
/// // ... later: finish the current batch, store the token, release the lease.
/// let _ = stop.send(());
/// running.await??;
/// # let _ = watch;
/// # Ok(())
/// # }
/// ```
pub struct Sequencer<S> {
    pool: PgPool,
    source: S,
    config: SequencerConfig,
    ttl: PgInterval,
    watch: watch::Watch,
}

impl<S: source::Source> Sequencer<S> {
    /// A sequencer reading from `source` and writing through `pool`. Every [`SequencerConfig`] is valid.
    ///
    /// Size `pool` as the sum of:
    ///
    /// - one connection for the leader;
    /// - the connections the source uses through it (the logical source reads the slot, the stores and the
    ///   publication through it);
    /// - one for `NOTIFY`, with the `watch-notify` feature and `SequencerConfig::notify` enabled.
    pub fn new(pool: PgPool, source: S, config: SequencerConfig) -> Self {
        Self {
            pool,
            source,
            ttl: pg_interval(config.lease.ttl()),
            config,
            watch: watch::Watch::new(),
        }
    }

    /// The channels this sequencer announces on. Take it before [`Sequencer::run`].
    pub fn watch(&self) -> watch::Watch {
        self.watch.clone()
    }

    /// Runs until `shutdown` resolves or a fatal error occurs.
    ///
    /// The sequencer waits in standby while another one holds the lease, leads once it acquires it, and
    /// returns to standby if it loses it. Database and transient source errors are retried every
    /// [`SequencerConfig::retry_interval`] and reported through [`watch::Watch::status`] as
    /// [`Status::Recovering`]; they do not end the run.
    ///
    /// On shutdown a leader finishes its current batch, stores its token and high-water marks, closes the
    /// source and releases the lease, so a standby takes over at once. `shutdown` is checked between
    /// batches, and while the source opens.
    ///
    /// Fails with the [`RunError`]s that need an operator: [`RunError::Halted`],
    /// [`RunError::SourceMismatch`], a fatal, halting or invalid [`source::SourceError`],
    /// [`RunError::UnknownStore`], [`RunError::InvalidStoreName`] and [`RunError::PositionOverflow`]. The
    /// status then becomes [`Status::Halted`] with the same error, which is why it is returned in an
    /// [`Arc`]; after a shutdown it becomes [`Status::Stopped`]. When the future is dropped before it returns
    /// (a panic, an aborted task), it becomes [`Status::Abandoned`].
    pub async fn run<F>(self, shutdown: F) -> Result<(), Arc<RunError>>
    where
        F: Future<Output = ()> + Send,
    {
        let Self {
            pool,
            mut source,
            config,
            ttl,
            watch,
        } = self;
        let mut ending = Ending {
            watch: &watch,
            status: Status::Abandoned,
        };
        #[cfg(feature = "watch-notify")]
        let notifier = notify::Notifier::default();
        let ctx = Ctx {
            pool: &pool,
            config: &config,
            ttl,
            watch: &watch,
            #[cfg(feature = "watch-notify")]
            notifier: match config.notify {
                Notify::Enabled => Some(&notifier),
                Notify::Disabled => None,
            },
        };
        let mut shutdown = std::pin::pin!(shutdown);

        let sequencing = standby(&ctx, &mut source, shutdown.as_mut());
        #[cfg(feature = "watch-notify")]
        let result = tokio::select! {
            result = sequencing => result,
            never = notifier.run(&pool) => match never {},
        };
        #[cfg(not(feature = "watch-notify"))]
        let result = sequencing.await;
        let result = result.map_err(Arc::new);
        ending.status = match &result {
            Ok(()) => Status::Stopped,
            Err(error) => Status::Halted(Arc::clone(error)),
        };

        result
    }
}

impl<S> fmt::Debug for Sequencer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sequencer")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// How a [`Sequencer`] batches, leases and retries. Start from [`SequencerConfig::default`] and change
/// fields.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SequencerConfig {
    /// Most commits per batch transaction. Default 1000.
    pub batch_size: NonZeroUsize,
    /// How long the lease lasts without renewal, and how often the leader renews it. A standby takes over
    /// [`Lease::ttl`] after the leader stopped renewing. Default [`Lease::DEFAULT`]: 10 s, renewed every 5 s.
    pub lease: Lease,
    /// How often a standby tries to acquire the lease. Default 1 s.
    pub acquire_interval: interval::Interval,
    /// How often the resume token and the coarse high-water marks are stored. A restart replays at most
    /// about this much. Default [`TokenInterval::Every`] 1 s.
    pub token_interval: TokenInterval,
    /// Pause before retrying after an error. Default 1 s.
    pub retry_interval: interval::Interval,
    /// How many ids of each store's commits the dedupe window keeps beyond those sequenced since the last
    /// stored token: a term starts with up to this many of the store's newest log rows, and after each
    /// stored token the window shrinks back to this many. Covers sources that replay further back than
    /// their token. Default 1024.
    pub dedupe_tail: usize,
    /// The address announced in `pges.sequencer.leader` while leading (the watch endpoint). Default none.
    pub leader: Option<String>,
    /// Whether each batch is announced with `NOTIFY pges_<store>` (one per store the batch wrote to, payload
    /// [`Notice`](pges_core::high_water::Notice)). Default [`Notify::Enabled`].
    #[cfg(feature = "watch-notify")]
    pub notify: Notify,
}

impl Default for SequencerConfig {
    fn default() -> Self {
        Self {
            batch_size: NonZeroUsize::new(1000).unwrap_or(NonZeroUsize::MIN),
            lease: Lease::DEFAULT,
            acquire_interval: interval!(1 s),
            token_interval: TokenInterval::default(),
            retry_interval: interval!(1 s),
            dedupe_tail: 1024,
            leader: None,
            #[cfg(feature = "watch-notify")]
            notify: Notify::Enabled,
        }
    }
}

/// How often a [`Sequencer`] stores the source's resume token and the coarse high-water marks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TokenInterval {
    /// With every batch: a restart replays nothing already sequenced, at the cost of a write per batch.
    EveryBatch,
    /// Once this long has passed since the last store, in the next batch or alone when idle. A restart
    /// replays at most about this much.
    Every(interval::Interval),
}

impl TokenInterval {
    /// How long after the last store the next is due: zero for [`TokenInterval::EveryBatch`].
    fn period(self) -> Duration {
        match self {
            Self::EveryBatch => Duration::ZERO,
            Self::Every(interval) => interval.get(),
        }
    }
}

impl Default for TokenInterval {
    /// Every second.
    fn default() -> Self {
        Self::Every(interval!(1 s))
    }
}

/// A lease's time to live, and how often its holder renews it: always more often than it expires.
///
/// ```
/// use pges_core::interval;
/// use pges_sequencer::sequencer;
///
/// let lease = sequencer::Lease::new(interval!(10 s));
/// assert_eq!(lease.renew(), std::time::Duration::from_secs(5));
///
/// const FAST: sequencer::Lease = match sequencer::Lease::with_renew(interval!(800 ms), interval!(200 ms)) {
///     Some(lease) => lease,
///     None => panic!("renew must be shorter than the lease"),
/// };
/// assert_eq!(FAST.ttl(), interval!(800 ms));
///
/// assert_eq!(sequencer::Lease::with_renew(interval!(1 s), interval!(1 s)), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Lease {
    ttl: interval::Interval,
    renew: Duration,
}

impl Lease {
    /// 10 s, renewed every 5 s.
    pub const DEFAULT: Self = Self::new(interval!(10 s));

    /// A lease of `ttl`, renewed every half of it.
    pub const fn new(ttl: interval::Interval) -> Self {
        Self {
            ttl,
            renew: match ttl.get().checked_div(2) {
                Some(half) => half,
                None => ttl.get(),
            },
        }
    }

    /// A lease of `ttl`, renewed every `renew`; `None` unless `renew` is shorter than `ttl`.
    pub const fn with_renew(ttl: interval::Interval, renew: interval::Interval) -> Option<Self> {
        if renew.get().as_nanos() >= ttl.get().as_nanos() {
            return None;
        }

        Some(Self {
            ttl,
            renew: renew.get(),
        })
    }

    /// How long the lease lasts without renewal.
    pub const fn ttl(self) -> interval::Interval {
        self.ttl
    }

    /// How often the holder renews it: shorter than [`Lease::ttl`], and never zero.
    pub const fn renew(self) -> Duration {
        self.renew
    }
}

impl Default for Lease {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Whether a [`Sequencer`] sends `NOTIFY pges_<store>` after each batch that wrote to the store's log.
///
/// The notification is sent after the batch committed, in a statement and transaction of its own on another
/// connection, so it never holds up or fails the log write: a failure is logged and the notification
/// dropped. Its payload is a [`Notice`](pges_core::high_water::Notice). Notifications of batches that
/// follow each other quickly may be merged into one.
#[cfg(feature = "watch-notify")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Notify {
    /// Notify after every batch that wrote rows.
    Enabled,
    /// Do not notify.
    Disabled,
}

/// What a [`Sequencer`] is doing, announced through [`watch::Watch::status`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Status {
    /// Waiting for the lease; another sequencer may hold it.
    Standby,
    /// Holding the lease with this fence and sequencing: the source is open and the stores are loaded.
    Leading(Fence),
    /// Retrying after an error; it keeps its lease if it can renew it in time.
    Recovering(Arc<RunError>),
    /// [`Sequencer::run`] returned this [`RunError`]: sequencing stopped on an error that needs an operator.
    /// Alert on it. If the source halted (for example its replication slot was lost),
    /// `pges.sequencer.halted` holds the reason, and every sequencer refuses to start until it is cleared.
    Halted(Arc<RunError>),
    /// [`Sequencer::run`] returned after a shutdown. A leader released its lease, so a standby takes over at
    /// once.
    Stopped,
    /// The future of [`Sequencer::run`] was dropped before it returned: a panic, or an aborted task. The
    /// lease is not released, so a standby takes over only once it expires. Alert on it.
    Abandoned,
}

/// A leadership term's fence: `pges.sequencer.fence`, bumped by every acquisition. Higher is newer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fence(u64);

impl Fence {
    /// The number.
    pub const fn get(self) -> u64 {
        self.0
    }

    pub(crate) fn new(fence: i64) -> Self {
        Self(u64::try_from(fence).unwrap_or(0))
    }

    pub(crate) fn sql(self) -> i64 {
        i64::try_from(self.0).unwrap_or(i64::MAX)
    }
}

impl fmt::Display for Fence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Why sequencing failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RunError {
    /// A database error. Retried.
    #[error(transparent)]
    Database(#[from] pges_postgres::error::DbError),
    /// The source failed. Retried for database and transient source errors; fatal otherwise.
    #[error(transparent)]
    Source(#[from] source::SourceError),
    /// `pges.sequencer.halted` is set: sequencing stopped for a reason an operator must resolve (for
    /// example an invalidated replication slot, then `resequence`). Fatal.
    #[error("sequencing is halted: {0}")]
    Halted(String),
    /// The stored token was written by another kind of source. Fatal: switching sources needs an operator.
    #[error("the stored token belongs to source {stored:?}, not {configured:?}")]
    SourceMismatch {
        /// The kind stored in `pges.sequencer.source`.
        stored: String,
        /// The configured source's [`source::Source::kind`].
        configured: source::SourceKind,
    },
    /// The source delivered a commit for a store that `pges.stores` does not list. Fatal.
    #[error("the source delivered a commit for unknown store {0}")]
    UnknownStore(store::StoreId),
    /// `pges.stores` lists a schema name that is not a valid store name. Fatal.
    #[error("pges.stores lists an invalid store name {0:?}")]
    InvalidStoreName(String),
    /// A store's positions would pass `i64::MAX`. Fatal.
    #[error("store {0} ran out of positions")]
    PositionOverflow(store::StoreId),
    /// A row of a store's log, or its `pges.stores` row, breaks an invariant of the schema, such as a
    /// negative position. Fatal.
    #[error("store {store} has an invalid row: {reason}")]
    Corrupt {
        /// The store.
        store: store::StoreId,
        /// What is wrong.
        reason: &'static str,
    },
    /// A migration raised the shared or a store's `min_compatible` above this crate's schema version while
    /// the sequencer ran: the database no longer supports this release. Found on the next lease renewal or
    /// attempt to take the lease, which the database then refuses: a leader releases its lease, and a
    /// standby does not take it. Fatal.
    #[error(
        "scope {scope} requires schema version {min_compatible} or newer; this crate knows {crate_version}"
    )]
    CrateTooOld {
        /// `pges` or a store's name.
        scope: String,
        /// The oldest schema version the scope still supports.
        min_compatible: migrate::SchemaVersion,
        /// The newest schema version this crate knows for the scope.
        crate_version: migrate::SchemaVersion,
    },
    /// The shared scope's or a store's schema is older than this crate needs: the release's migrations have
    /// not run on it yet. Found on the next lease renewal or attempt to take the lease, which the database then
    /// refuses: a leader releases its lease, and a standby does not take it. Fatal. Run the migrations, then
    /// start the sequencer again.
    #[error("scope {scope} is at schema version {database}; this crate needs {required}")]
    SchemaBehind {
        /// `pges`, a store's name, or a store's outbox scope (`<store>.outbox`).
        scope: String,
        /// The scope's schema version in the database.
        database: migrate::SchemaVersion,
        /// The schema version this crate needs for the scope.
        required: migrate::SchemaVersion,
    },
}

impl RunError {
    /// Whether the sequencer retries after this error (showing [`Status::Recovering`]) instead of stopping:
    /// database errors and the source's database and transient errors.
    pub fn is_retried(&self) -> bool {
        match self {
            Self::Database(_) => true,
            Self::Source(error) => matches!(
                error,
                source::SourceError::Database(_) | source::SourceError::Transient(_)
            ),
            _ => false,
        }
    }
}

struct Ctx<'a> {
    pool: &'a PgPool,
    config: &'a SequencerConfig,
    ttl: PgInterval,
    watch: &'a watch::Watch,
    #[cfg(feature = "watch-notify")]
    notifier: Option<&'a notify::Notifier>,
}

/// The lease as one sequencer holds it.
struct Term {
    conn: PoolConnection<Postgres>,
    fence: Fence,
    times: LeaseTimes,
}

/// When a term renews its lease, and past when the lease may have expired. Plain state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LeaseTimes {
    /// Past this local instant the lease may have expired; never sequence after it without renewing.
    deadline: Instant,
    renew_at: Instant,
}

impl LeaseTimes {
    /// The times of `lease` taken or renewed by a statement sent at `sent`, counted from `sent`: the
    /// server started its clock no earlier.
    fn after(lease: Lease, sent: Instant) -> Self {
        Self {
            deadline: sent + lease.ttl().get(),
            renew_at: sent + lease.renew(),
        }
    }
}

/// Sets a run's final status when it ends, and [`Status::Abandoned`] when its future is dropped before it
/// returns: a watcher (an in-process waker, the gRPC watch server) must not take a dropped run for a live
/// leader.
struct Ending<'a> {
    watch: &'a watch::Watch,
    status: Status,
}

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        self.watch
            .set_status(std::mem::replace(&mut self.status, Status::Abandoned));
    }
}

enum Ended {
    Shutdown,
    LeaseLost,
}

enum Wake {
    Shutdown,
    Renew,
    Persist,
    Ready(Result<(), source::SourceError>),
}

/// Waits for the lease, leads while holding it, and waits again after losing it.
async fn standby<S: source::Source>(
    ctx: &Ctx<'_>,
    source: &mut S,
    mut shutdown: Pin<&mut impl Future<Output = ()>>,
) -> Result<(), RunError> {
    loop {
        ctx.watch.set_status(Status::Standby);

        // Only waiting for a connection races the shutdown. The acquire statement runs to completion: if
        // it were dropped after the lease was taken, standbys would wait for that lease to expire.
        let conn = tokio::select! {
            biased;
            () = shutdown.as_mut() => return Ok(()),
            conn = ctx.pool.acquire() => conn,
        };
        let acquired = match conn {
            Ok(conn) => acquire(ctx, conn).await,
            Err(error) => Err(pges_postgres::error::DbError::from(error).into()),
        };
        match acquired {
            Ok(Some(mut term)) => match lead(ctx, source, &mut term, shutdown.as_mut()).await? {
                Ended::Shutdown => return Ok(()),
                Ended::LeaseLost => {
                    if let Some(error) = incompatible(ctx).await {
                        release(ctx, &mut term).await;
                        return Err(error);
                    }
                    ctx.watch.set_status(Status::Standby);
                }
            },
            Ok(None) => {}
            Err(error) if !error.is_retried() => return Err(error),
            Err(error) => ctx.watch.set_status(Status::Recovering(Arc::new(error))),
        }

        tokio::select! {
            biased;
            () = shutdown.as_mut() => return Ok(()),
            () = tokio::time::sleep(ctx.config.acquire_interval.get()) => {}
        }
    }
}

async fn acquire(
    ctx: &Ctx<'_>,
    mut conn: PoolConnection<Postgres>,
) -> Result<Option<Term>, RunError> {
    let sent = Instant::now();
    let acquired = match lease::acquire(&mut conn, ctx.ttl, ctx.config.leader.as_deref())
        .await
        .db()?
    {
        lease::Acquire::Taken(acquired) => acquired,
        lease::Acquire::Held => return Ok(None),
        lease::Acquire::Incompatible => {
            drop(conn);
            return match incompatible(ctx).await {
                Some(error) => Err(error),
                None => Ok(None),
            };
        }
    };
    if let Some(reason) = acquired.halted {
        if let Err(error) = lease::release(&mut conn, acquired.fence).await {
            tracing::warn!(
                error = &error as &dyn std::error::Error,
                "could not release the lease of a halted sequencer; it expires by itself"
            );
        }
        return Err(RunError::Halted(reason));
    }

    Ok(Some(Term {
        conn,
        fence: acquired.fence,
        times: extended(ctx, sent),
    }))
}

/// Leads one term, then closes the source and, unless the lease was lost, releases it.
async fn lead<S: source::Source>(
    ctx: &Ctx<'_>,
    source: &mut S,
    term: &mut Term,
    shutdown: Pin<&mut impl Future<Output = ()>>,
) -> Result<Ended, RunError> {
    let ended = lead_term(ctx, source, term, shutdown).await;

    // Closed before the lease is released, so the next leader finds the slot free.
    source.close().await;
    match &ended {
        Ok(Ended::LeaseLost) => {}
        Ok(Ended::Shutdown) | Err(_) => release(ctx, term).await,
    }

    ended
}

/// Sequences while holding the lease, recovering from errors while the lease can still be renewed.
async fn lead_term<S: source::Source>(
    ctx: &Ctx<'_>,
    source: &mut S,
    term: &mut Term,
    mut shutdown: Pin<&mut impl Future<Output = ()>>,
) -> Result<Ended, RunError> {
    loop {
        let error = match sequence(ctx, source, term, shutdown.as_mut()).await {
            Ok(ended) => return Ok(ended),
            Err(error) if !error.is_retried() => {
                if let RunError::Source(source::SourceError::Halt(reason)) = &error {
                    record_halt(ctx, term, &reason.to_string()).await;
                }
                return Err(error);
            }
            Err(error) => error,
        };
        ctx.watch.set_status(Status::Recovering(Arc::new(error)));

        loop {
            tokio::select! {
                biased;
                () = shutdown.as_mut() => return Ok(Ended::Shutdown),
                () = tokio::time::sleep(ctx.config.retry_interval.get()) => {}
            }
            if Instant::now() >= term.times.deadline {
                return Ok(Ended::LeaseLost);
            }

            match reconnect(ctx, term).await {
                Ok(true) => break,
                Ok(false) => return Ok(Ended::LeaseLost),
                Err(error) => ctx.watch.set_status(Status::Recovering(Arc::new(error))),
            }
        }
    }
}

/// After a refused renewal or acquire: why the database does not support this crate, if that is why
/// ([`RunError::CrateTooOld`] or [`RunError::SchemaBehind`]). Both check every scope, as the sequencer writes
/// to every store. `None` also when the check fails: a term then ends as a lost lease and a standby tries
/// again, and the next renewal or acquire checks again.
async fn incompatible(ctx: &Ctx<'_>) -> Option<RunError> {
    let mut conn = ctx.pool.acquire().await.ok()?;

    if let Some(too_old) = migrate::crate_too_old(&mut conn, migrate::Scopes::AllStores)
        .await
        .ok()?
    {
        return Some(RunError::CrateTooOld {
            scope: too_old.scope,
            min_compatible: too_old.min_compatible,
            crate_version: too_old.crate_version,
        });
    }
    let behind = migrate::schema_behind(&mut conn, migrate::Scopes::AllStores)
        .await
        .ok()??;

    Some(RunError::SchemaBehind {
        scope: behind.scope,
        database: behind.database,
        required: behind.required,
    })
}

/// Gives the lease up, on the term's connection or, if that one failed, on a new one.
async fn release(ctx: &Ctx<'_>, term: &mut Term) {
    fail_point!("sequencer-release");
    let released = lease::end(&mut term.conn, ctx.pool, term.fence, lease::End::Release).await;
    if let Err(error) = released {
        tracing::warn!(
            error = &error as &dyn std::error::Error,
            "could not release the lease; it expires by itself"
        );
    }
}

/// Records the halt under the term's fence, on the term's connection or, if that one failed, on a new one.
async fn record_halt(ctx: &Ctx<'_>, term: &mut Term, reason: &str) {
    let recorded = lease::end(
        &mut term.conn,
        ctx.pool,
        term.fence,
        lease::End::Halt(reason),
    )
    .await;
    if let Err(error) = recorded {
        tracing::error!(
            error = &error as &dyn std::error::Error,
            reason,
            "the halt could not be recorded"
        );
    }
}

/// Replaces the term's connection and renews the lease on it. `false`: the lease is gone.
async fn reconnect(ctx: &Ctx<'_>, term: &mut Term) -> Result<bool, RunError> {
    term.conn = ctx.pool.acquire().await.db()?;

    renew(ctx, term).await
}

async fn renew(ctx: &Ctx<'_>, term: &mut Term) -> Result<bool, RunError> {
    let sent = Instant::now();
    if !lease::renew(&mut term.conn, term.fence, ctx.ttl)
        .await
        .db()?
    {
        return Ok(false);
    }

    term.times = extended(ctx, sent);
    Ok(true)
}

/// The term's times after its lease was taken or renewed by a statement sent at `sent`, announced to
/// watchers.
fn extended(ctx: &Ctx<'_>, sent: Instant) -> LeaseTimes {
    let times = LeaseTimes::after(ctx.config.lease, sent);
    ctx.watch.set_lease_deadline(times.deadline);

    times
}

/// The state of a term since it (re)started: everything is read again from the database after an error.
struct Leader {
    logs: log::Logs,
    /// The token stored in `pges.sequencer`, if it belongs to this kind of source.
    stored: Option<Vec<u8>>,
    /// The token of the newest committed batch.
    latest: Option<Vec<u8>>,
    token_due: TokenDue,
}

impl Leader {
    fn is_dirty(&self) -> bool {
        self.logs.is_dirty() || self.latest != self.stored
    }

    fn stored_state(&self) -> Stored {
        if self.is_dirty() {
            Stored::Behind
        } else {
            Stored::Current
        }
    }

    fn persist_at(&self) -> Option<Instant> {
        self.token_due.persist_at(self.stored_state())
    }
}

/// When the source's token and the coarse marks are next due to be stored:
/// [`SequencerConfig::token_interval`] after the last store, if anything changed since. Plain state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TokenDue {
    stored_at: Instant,
    period: Duration,
}

/// Whether the stored token and marks are those of the newest batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stored {
    Current,
    Behind,
}

impl TokenDue {
    fn new(interval: TokenInterval, now: Instant) -> Self {
        Self {
            stored_at: now,
            period: interval.period(),
        }
    }

    fn stored(&mut self, now: Instant) {
        self.stored_at = now;
    }

    /// When the next store is due: `None` while the stored token is current, or for a token interval too
    /// long for an `Instant`, which never comes due.
    fn persist_at(self, stored: Stored) -> Option<Instant> {
        match stored {
            Stored::Current => None,
            Stored::Behind => self.stored_at.checked_add(self.period),
        }
    }

    /// Whether a batch committing at `now` stores the token and the marks.
    fn persist_due(self, stored: Stored, now: Instant) -> bool {
        self.persist_at(stored).is_some_and(|at| now >= at)
    }
}

/// Sequences batches until shutdown, a lost lease, or an error.
async fn sequence<S: source::Source>(
    ctx: &Ctx<'_>,
    source: &mut S,
    term: &mut Term,
    mut shutdown: Pin<&mut impl Future<Output = ()>>,
) -> Result<Ended, RunError> {
    let Some(stored) = lease::stored_token(&mut term.conn, term.fence).await.db()? else {
        return Ok(Ended::LeaseLost);
    };
    let kind = source.kind();
    let token = match (stored.source, stored.token) {
        (Some(stored_kind), token) if stored_kind == kind.as_str() => token,
        (Some(stored_kind), Some(token)) if !token.is_empty() => {
            return Err(RunError::SourceMismatch {
                stored: stored_kind,
                configured: kind,
            });
        }
        _ => None,
    };
    if let Some(ended) = open(ctx, source, term, shutdown.as_mut(), token.as_deref()).await? {
        return Ok(ended);
    }
    let mut leader = Leader {
        logs: log::Logs::load(&mut term.conn, ctx.config.dedupe_tail).await?,
        latest: token.clone(),
        stored: token,
        token_due: TokenDue::new(ctx.config.token_interval, Instant::now()),
    };
    publish(ctx, term, &leader.logs, leader.logs.store_ids()).await?;
    ctx.watch.set_status(Status::Leading(term.fence));

    loop {
        if Instant::now() >= term.times.renew_at {
            if !renew(ctx, term).await? {
                return Ok(Ended::LeaseLost);
            }
            continue;
        }

        let persist_at = leader.persist_at();
        let wake = tokio::select! {
            biased;
            () = shutdown.as_mut() => Wake::Shutdown,
            () = tokio::time::sleep_until(term.times.renew_at) => Wake::Renew,
            () = tokio::time::sleep_until(persist_at.unwrap_or(term.times.renew_at)), if persist_at.is_some() => {
                Wake::Persist
            }
            ready = source.ready() => Wake::Ready(ready),
        };

        let kept = match wake {
            Wake::Shutdown => {
                if leader.is_dirty()
                    && let Err(error) = persist(source, term, &mut leader).await
                {
                    tracing::warn!(
                        error = &error as &dyn std::error::Error,
                        "could not store the token at shutdown; the next leader resumes from the last stored one"
                    );
                }
                return Ok(Ended::Shutdown);
            }
            Wake::Renew => continue,
            Wake::Persist => persist(source, term, &mut leader).await?,
            Wake::Ready(ready) => {
                ready?;
                batch(ctx, source, term, &mut leader).await?
            }
        };
        if !kept {
            return Ok(Ended::LeaseLost);
        }
    }
}

/// Opens the source while renewing the lease and watching for shutdown: opening can take long, for example
/// while a previous leader's walsender still holds the slot. `Some`: the term ended before the source opened.
async fn open<S: source::Source>(
    ctx: &Ctx<'_>,
    source: &mut S,
    term: &mut Term,
    mut shutdown: Pin<&mut impl Future<Output = ()>>,
    token: Option<&[u8]>,
) -> Result<Option<Ended>, RunError> {
    let mut opening = std::pin::pin!(source.open(token));

    loop {
        tokio::select! {
            biased;
            () = shutdown.as_mut() => return Ok(Some(Ended::Shutdown)),
            opened = &mut opening => {
                opened?;
                return Ok(None);
            }
            () = tokio::time::sleep_until(term.times.renew_at) => {
                if !renew(ctx, term).await? {
                    return Ok(Some(Ended::LeaseLost));
                }
            }
        }
    }
}

/// One batch transaction: fence, source, log rows, and the token when it is due. `false`: fenced out.
async fn batch<S: source::Source>(
    ctx: &Ctx<'_>,
    source: &mut S,
    term: &mut Term,
    leader: &mut Leader,
) -> Result<bool, RunError> {
    let mut tx = term.conn.begin().await.db()?;
    if !lease::hold_fence(&mut tx, term.fence).await.db()? {
        tx.rollback().await.db()?;
        return Ok(false);
    }

    let batch = source.next(&mut tx, ctx.config.batch_size).await?;
    fail_point!("sequencer-batch-read");
    let kind = source.kind();
    let fence = term.fence;
    let write = async {
        leader.logs.load_missing(&mut tx, &batch.commits).await?;
        let touched = leader.logs.write(&mut tx, &batch.commits).await?;
        fail_point!("sequencer-batch-written");
        leader.latest = Some(batch.token);

        let persist_now = leader
            .token_due
            .persist_due(leader.stored_state(), Instant::now());
        if persist_now && !store_token(kind, fence, &mut tx, leader).await? {
            tx.rollback().await.db()?;
            return Ok(None);
        }
        tx.commit().await.db()?;

        Ok(Some((touched, persist_now)))
    };
    let Some((touched, persist_now)) = while_busy(source, write).await? else {
        return Ok(false);
    };
    fail_point!("sequencer-batch-committed");

    if persist_now {
        persisted(source, leader).await?;
    }
    if !touched.is_empty() {
        publish(ctx, term, &leader.logs, touched.keys().copied()).await?;
        #[cfg(feature = "watch-notify")]
        queue_notices(ctx, &leader.logs, &touched);
    }

    Ok(true)
}

/// Stores the newest token and the coarse high-water marks in a transaction of their own. `false`: fenced
/// out.
async fn persist<S: source::Source>(
    source: &mut S,
    term: &mut Term,
    leader: &mut Leader,
) -> Result<bool, RunError> {
    let kind = source.kind();
    let fence = term.fence;
    let mut tx = term.conn.begin().await.db()?;
    let write = async {
        if !store_token(kind, fence, &mut tx, leader).await? {
            tx.rollback().await.db()?;
            return Ok(false);
        }
        tx.commit().await.db()?;

        Ok(true)
    };
    if !while_busy(source, write).await? {
        return Ok(false);
    }

    persisted(source, leader).await?;
    Ok(true)
}

/// Runs a batch's database work while the source keeps its own connection alive
/// ([`source::Source::keep_alive`]), however long the work takes.
async fn while_busy<S: source::Source, T>(
    source: &mut S,
    work: impl Future<Output = Result<T, RunError>>,
) -> Result<T, RunError> {
    let mut work = std::pin::pin!(work);

    tokio::select! {
        biased;
        result = &mut work => result,
        Err(error) = source.keep_alive() => Err(error.into()),
    }
}

async fn store_token(
    kind: source::SourceKind,
    fence: Fence,
    tx: &mut sqlx::PgConnection,
    leader: &Leader,
) -> Result<bool, RunError> {
    let token = leader.latest.as_deref().unwrap_or_default();
    if !lease::store_token(tx, fence, kind.as_str(), token)
        .await
        .db()?
    {
        return Ok(false);
    }
    leader.logs.persist(tx).await.db()?;

    Ok(true)
}

/// After the transaction holding [`store_token`] committed: everything up to the token is durable.
async fn persisted<S: source::Source>(source: &mut S, leader: &mut Leader) -> Result<(), RunError> {
    leader.logs.persisted();
    leader.stored = leader.latest.clone();
    leader.token_due.stored(Instant::now());

    let token = leader.stored.clone().unwrap_or_default();
    source.ack(&token).await?;

    Ok(())
}

/// Queues a notification for every store the batch wrote to, with the marks [`publish`] just announced.
#[cfg(feature = "watch-notify")]
fn queue_notices(ctx: &Ctx<'_>, logs: &log::Logs, touched: &log::Touched) {
    let Some(notifier) = ctx.notifier else {
        return;
    };

    for (id, categories) in touched {
        let high_water = ctx.watch.high_water(*id).borrow().clone();
        if let Some(schema) = logs.schema(*id) {
            notifier.queue(*id, schema, high_water, categories);
        }
    }
}

/// Announces the stores' high-water marks with the WAL position read after their log rows committed.
async fn publish(
    ctx: &Ctx<'_>,
    term: &mut Term,
    logs: &log::Logs,
    stores: impl IntoIterator<Item = store::StoreId>,
) -> Result<(), RunError> {
    let row = statement::wal_insert_lsn::Query::fixed()
        .bind(statement::wal_insert_lsn::Params {})
        .fetch_one(&mut *term.conn)
        .await
        .db()?;
    let lsn = u64::try_from(row.lsn).ok().map(lsn::Lsn::new);

    for id in stores.into_iter().collect::<BTreeSet<_>>() {
        if let Some(high_water) = logs.high_water(id, lsn) {
            ctx.watch.publish(id, high_water);
        }
    }

    Ok(())
}

/// A lease time to live as a PostgreSQL `interval`. [`interval::Interval::MAX`] fits in its microseconds.
pub(crate) fn pg_interval(ttl: interval::Interval) -> PgInterval {
    PgInterval {
        months: 0,
        days: 0,
        microseconds: i64::try_from(ttl.get().as_micros()).unwrap_or(i64::MAX),
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn the_token_is_due_an_interval_after_the_last_store_once_something_changed() {
        let start = Instant::now();
        let second = Duration::from_secs(1);
        let mut due = TokenDue::new(TokenInterval::Every(interval!(1 s)), start);

        assert_eq!(due.persist_at(Stored::Current), None);
        assert!(!due.persist_due(Stored::Current, start + second * 10));
        assert_eq!(due.persist_at(Stored::Behind), Some(start + second));
        assert!(!due.persist_due(Stored::Behind, start + second / 2));
        assert!(due.persist_due(Stored::Behind, start + second));

        due.stored(start + second * 3);
        assert_eq!(due.persist_at(Stored::Behind), Some(start + second * 4));
    }

    #[test]
    fn with_every_batch_the_token_is_due_whenever_something_changed() {
        let start = Instant::now();
        let due = TokenDue::new(TokenInterval::EveryBatch, start);

        assert!(due.persist_due(Stored::Behind, start));
        assert!(!due.persist_due(Stored::Current, start));
    }

    #[test]
    fn a_lease_is_renewed_halfway_and_expires_after_its_ttl_from_when_the_statement_was_sent() {
        let sent = Instant::now();

        let times = LeaseTimes::after(Lease::DEFAULT, sent);
        assert_eq!(times.deadline, sent + Duration::from_secs(10));
        assert_eq!(times.renew_at, sent + Duration::from_secs(5));

        let fast = Lease::with_renew(interval!(800 ms), interval!(200 ms)).unwrap();
        let times = LeaseTimes::after(fast, sent);
        assert_eq!(times.deadline, sent + Duration::from_millis(800));
        assert_eq!(times.renew_at, sent + Duration::from_millis(200));
    }

    proptest! {
        /// The batch's rule and the idle wake-up agree: a store is due exactly from the instant the
        /// sequencer sleeps until.
        #[test]
        fn a_store_is_due_exactly_from_its_instant(
            period_ms in prop::option::of(0_u64..100_000),
            stored_ms in 0_u64..100_000,
            now_ms in 0_u64..300_000,
        ) {
            let start = Instant::now();
            let interval = match period_ms {
                None => TokenInterval::EveryBatch,
                Some(ms) => TokenInterval::Every(
                    interval::Interval::new(Duration::from_millis(ms.max(1))).unwrap(),
                ),
            };
            let mut due = TokenDue::new(interval, start);
            due.stored(start + Duration::from_millis(stored_ms));
            let now = start + Duration::from_millis(now_ms);

            let at = due.persist_at(Stored::Behind).unwrap();
            prop_assert_eq!(due.persist_due(Stored::Behind, now), now >= at);
            prop_assert_eq!(at - (start + Duration::from_millis(stored_ms)), interval.period());
            prop_assert!(!due.persist_due(Stored::Current, now));
        }

        /// A lease is always renewed before its deadline.
        #[test]
        fn a_lease_is_renewed_before_it_may_expire(ttl_ms in 2_u64..100_000, renew_ms in 1_u64..100_000) {
            let sent = Instant::now();
            let ttl = interval::Interval::new(Duration::from_millis(ttl_ms)).unwrap();
            let renew = interval::Interval::new(Duration::from_millis(renew_ms)).unwrap();

            for lease in [Some(Lease::new(ttl)), Lease::with_renew(ttl, renew)].into_iter().flatten() {
                let times = LeaseTimes::after(lease, sent);
                prop_assert!(times.renew_at < times.deadline);
                prop_assert_eq!(times.deadline - sent, ttl.get());
            }
        }
    }
}

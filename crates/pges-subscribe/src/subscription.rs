//! Subscriptions: a named cursor over one or several categories of a store, with a lease so one consumer
//! runs at a time, delivering batches to a handler.

use std::{
    borrow::Cow, fmt, future::Future, marker::PhantomData, num::NonZeroU32, str::FromStr,
    sync::Arc, time::Duration,
};

use futures_util::FutureExt;
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
};

use pges_core::{category, event, frame, interval, non_empty, position};
use pges_postgres::{migrate, store};

use crate::{backfill, handler, read, replica, waker};

mod checkpoint;
mod ctx;
mod definition;
pub(crate) mod deliver;
pub(crate) mod lease;
mod runner;
mod setup;
mod shard;

/// Starts subscriptions and backfills from a [`store::Store`]:
/// `store.subscription(subscription_name!("jobs-board.v3"))`,
/// `store.backfill(subscription_name!("jobs-board.v3.assignee"), until)`. Sealed: implemented for
/// [`store::Store`] only.
pub trait StoreExt: sealed::Store {
    /// A subscription named `name`, to configure and run. See [`Builder`].
    fn subscription(&self, name: SubscriptionName) -> Builder<NoScope>;

    /// A backfill named `name`: a one-off replay of some categories up to `until`. See
    /// [`backfill::Builder`].
    fn backfill(
        &self,
        name: SubscriptionName,
        until: impl Into<backfill::Until>,
    ) -> backfill::Builder<NoScope>;
}

impl StoreExt for store::Store {
    fn subscription(&self, name: SubscriptionName) -> Builder<NoScope> {
        Builder::new(self, name)
    }

    fn backfill(
        &self,
        name: SubscriptionName,
        until: impl Into<backfill::Until>,
    ) -> backfill::Builder<NoScope> {
        backfill::Builder::new(self, name, until)
    }
}

/// The name of a subscription or a backfill: `^[a-z][a-z0-9_.-]{0,99}$`, such as `jobs-board.v3`.
///
/// Put the read model's version in it, so a new version starts its own cursor. Subscriptions and backfills
/// have a namespace each.
///
/// Write a literal name with [`subscription_name!`](crate::subscription_name), which checks it at compile
/// time. Parse a name read at run time with [`SubscriptionName::parse`].
///
/// ```
/// use pges_subscribe::subscription;
///
/// const BOARD: subscription::SubscriptionName = pges_subscribe::subscription_name!("jobs-board.v3");
/// let configured = subscription::SubscriptionName::parse("jobs-board.v4")?;
///
/// assert_eq!(BOARD.as_str(), "jobs-board.v3");
/// assert_eq!(configured.as_str(), "jobs-board.v4");
/// assert_eq!(
///     subscription::SubscriptionName::parse("Jobs"),
///     Err(subscription::SubscriptionNameError::InvalidStart)
/// );
/// # Ok::<(), subscription::SubscriptionNameError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubscriptionName(Cow<'static, str>);

impl SubscriptionName {
    /// Longest allowed name, in bytes.
    pub const MAX_LEN: usize = 100;

    /// Validates a static name. It is a `const fn`; for a literal,
    /// [`subscription_name!`](crate::subscription_name) turns an invalid name into a compile error instead.
    pub const fn new(name: &'static str) -> Result<Self, SubscriptionNameError> {
        match validate_name(name) {
            Ok(()) => Ok(Self(Cow::Borrowed(name))),
            Err(error) => Err(error),
        }
    }

    /// Validates a name read at run time, such as from configuration.
    pub fn parse(name: impl Into<String>) -> Result<Self, SubscriptionNameError> {
        let name = name.into();
        validate_name(&name)?;

        Ok(Self(Cow::Owned(name)))
    }

    /// The name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A name `validate_name` accepted.
    pub(crate) const fn from_validated(name: &'static str) -> Self {
        Self(Cow::Borrowed(name))
    }
}

impl fmt::Display for SubscriptionName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SubscriptionName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for SubscriptionName {
    type Err = SubscriptionNameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::parse(name)
    }
}

impl TryFrom<String> for SubscriptionName {
    type Error = SubscriptionNameError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::parse(name)
    }
}

/// Why a subscription or backfill name is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SubscriptionNameError {
    /// The name is empty.
    #[error("subscription name is empty")]
    Empty,
    /// The name is longer than [`SubscriptionName::MAX_LEN`] bytes.
    #[error("subscription name is longer than 100 bytes")]
    TooLong,
    /// The name does not start with `a`–`z`.
    #[error("subscription name must start with a lowercase ASCII letter")]
    InvalidStart,
    /// The name contains a byte other than `a`–`z`, `0`–`9`, `_`, `.` or `-`.
    #[error("subscription name may only contain a-z, 0-9, _, . and -")]
    InvalidCharacter,
}

/// A [`SubscriptionName`] from a literal, checked at compile time.
///
/// The macro expands to a block with a `const` item that checks the name, so an invalid name is a compile
/// error (`cargo check` reports it too) and never a run-time panic.
///
/// ```
/// let board = pges_subscribe::subscription_name!("jobs-board.v3");
///
/// assert_eq!(board.as_str(), "jobs-board.v3");
/// ```
///
/// ```compile_fail
/// let invalid = pges_subscribe::subscription_name!("Jobs Board");
/// ```
#[macro_export]
macro_rules! subscription_name {
    ($name:expr $(,)?) => {{
        const NAME: $crate::subscription::SubscriptionName =
            match $crate::__private::is_valid_subscription_name($name) {
                true => $crate::__private::subscription_name($name),
                #[allow(clippy::panic)]
                false => ::core::panic!(
                    "invalid subscription name: it must match ^[a-z][a-z0-9_.-]{{0,99}}$"
                ),
            };

        NAME
    }};
}

/// How many shards a [sharded](Builder::sharded) subscription has: 1 to [`Shards::MAX`].
///
/// Write a literal with [`shards!`](crate::shards), which checks it at compile time; a number known only
/// at run time goes through [`Shards::new`].
///
/// ```
/// use pges_subscribe::subscription;
///
/// let eight = pges_subscribe::shards!(8);
///
/// assert_eq!(eight.get(), 8);
/// assert_eq!(subscription::Shards::new(0), None);
/// assert_eq!(subscription::Shards::new(1025), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Shards(u16);

impl Shards {
    /// One shard: not sharded.
    pub const ONE: Self = Self(1);

    /// The most shards a subscription can have: 1024 (`subscriptions.shards`).
    pub const MAX: Self = Self(1024);

    /// `shards`, or `None` unless it is between 1 and [`Shards::MAX`].
    pub const fn new(shards: u16) -> Option<Self> {
        if shards >= Self::ONE.0 && shards <= Self::MAX.0 {
            Some(Self(shards))
        } else {
            None
        }
    }

    /// The number.
    pub const fn get(self) -> u16 {
        self.0
    }

    /// The number as the `int2` `subscriptions.shards` stores; [`Shards::MAX`] fits.
    pub(crate) const fn to_i16(self) -> i16 {
        self.0.cast_signed()
    }
}

impl fmt::Display for Shards {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// [`Shards`] from a literal, checked at compile time.
///
/// ```compile_fail
/// let none = pges_subscribe::shards!(0);
/// ```
#[macro_export]
macro_rules! shards {
    ($shards:expr $(,)?) => {{
        const SHARDS: $crate::subscription::Shards =
            match $crate::subscription::Shards::new($shards) {
                ::core::option::Option::Some(shards) => shards,
                #[allow(clippy::panic)]
                ::core::option::Option::None => {
                    ::core::panic!("invalid number of shards: it must be between 1 and 1024")
                }
            };

        SHARDS
    }};
}

/// The categories of a [`Builder`] (and a [`backfill::Builder`]) are not chosen yet: it cannot run.
#[derive(Debug)]
pub enum NoScope {}

/// The [`Builder`] (or [`backfill::Builder`]) reads the categories it was given, at least one.
#[derive(Debug)]
pub enum Listed {}

/// The [`Builder`] reads every category of the store ([`Builder::all_categories`]).
#[derive(Debug)]
pub enum AllCategories {}

/// A choice of categories a [`Builder`] can run with: [`Listed`] or [`AllCategories`]. Sealed.
pub trait Scope: sealed::Sealed {}

impl Scope for Listed {}
impl Scope for AllCategories {}

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::Listed {}
    impl Sealed for super::AllCategories {}

    pub trait Store {}

    impl Store for super::store::Store {}

    /// A tuple of event types: [`Categories`](super::Categories) is implemented for them only.
    pub trait Tuple {}
}

/// Configures a subscription. Choose its categories first ([`Builder::category`], [`Builder::categories_of`],
/// [`Builder::categories`] or [`Builder::all_categories`]); only then can it run, with [`Builder::run_pg`] or
/// [`Builder::run`], then [`Subscription::spawn`] or [`Subscription::run_until`]. The type parameter tracks
/// that choice, so a subscription without categories, or one that mixes listed categories with
/// `all_categories`, does not compile:
///
/// ```compile_fail
/// # async fn example(store: pges_postgres::store::Store, h: impl pges_subscribe::handler::Handler + 'static) {
/// use pges_subscribe::subscription::StoreExt;
///
/// // No categories: there is no `run` to call.
/// store.subscription(pges_subscribe::subscription_name!("nothing")).run(h);
/// # }
/// ```
///
/// A subscription is a row in the store's `subscriptions` table, keyed by its [`SubscriptionName`]: its
/// cursor (the position of the last event handled), its categories, and a lease. Only the lease holder reads
/// and checkpoints; other instances of the same subscription stand by and take over when the lease lapses or
/// is released.
///
/// # Pool size
///
/// Every subscription of a store shares the store's pool with the store's other users. Give it at least:
///
/// - the connections the application's appends and reads use at once, plus
/// - for each subscription on the store: 1 (the handler's transaction for [`Builder::run_pg`]; reads,
///   checkpoints and lease renewals in turn for [`Builder::run`]), plus the connections its waker keeps
///   ([`waker::Waker::store_connections`]: 1 for a `NotifyWaker` on the store's pool, 0 otherwise).
///
/// An instance of a [sharded](Builder::sharded) subscription reads its shards at the same time, and calls
/// its handler for one shard at a time: give it one more connection per shard it may hold.
///
/// A waker that only borrows a connection while it checks, such as a `PollWaker`, adds a short wait, not a
/// connection of its own. At start a subscription checks only its own share, against the pool's
/// `max_connections` ([`SubscribeError::PoolTooSmall`]); it cannot see the other users. A pool smaller than
/// the sum makes renewals wait for a connection, and a lease can lapse while its holder waits.
pub struct Builder<S = NoScope> {
    store: store::Store,
    name: SubscriptionName,
    listed: Vec<category::CategoryName>,
    scope: read::Scope,
    shards: Shards,
    start: Start,
    redefine: Option<Start>,
    lease: interval::Interval,
    batch_size: NonZeroU32,
    on_unknown: event::OnUnknown,
    retry: RetryPolicy,
    waker: Option<Box<dyn waker::DynWaker>>,
    acquire_interval: interval::Interval,
    retry_interval: interval::Interval,
    max_idle: interval::Interval,
    missing_commit_timeout: interval::Interval,
    replica: Option<replica::Replica>,
    chosen: PhantomData<fn() -> S>,
}

impl Builder<NoScope> {
    /// A subscription of `store` named `name`. The same as `store.subscription(name)` with [`StoreExt`].
    pub fn new(store: &store::Store, name: SubscriptionName) -> Self {
        Self {
            store: store.clone(),
            name,
            listed: Vec::new(),
            scope: read::Scope::Listed,
            shards: Shards::ONE,
            start: Start::Beginning,
            redefine: None,
            lease: DEFAULT_LEASE,
            batch_size: DEFAULT_BATCH_SIZE,
            on_unknown: event::OnUnknown::Fail,
            retry: RetryPolicy::default(),
            waker: None,
            acquire_interval: DEFAULT_ACQUIRE_INTERVAL,
            retry_interval: DEFAULT_RETRY_INTERVAL,
            max_idle: DEFAULT_MAX_IDLE,
            missing_commit_timeout: DEFAULT_MISSING_COMMIT_TIMEOUT,
            replica: None,
            chosen: PhantomData,
        }
    }

    /// Reads `E`'s category.
    pub fn category<E: event::Event>(self) -> Builder<Listed> {
        self.listed([E::CATEGORY])
    }

    /// Reads the categories of every event type in the tuple `C`, for example `(JobEvent, OrderEvent)`.
    pub fn categories_of<C: Categories>(self) -> Builder<Listed> {
        self.listed(C::names())
    }

    /// Reads the categories `names`, at least one. Write literal names with
    /// [`category!`](pges_core::category!) and the list with [`non_empty!`](pges_core::non_empty!):
    /// `.categories(non_empty![category!("jobs"), category!("orders")])`. Whether they are registered in
    /// the store is checked when the subscription starts ([`SubscribeError::UnknownCategory`]).
    pub fn categories(self, names: non_empty::NonEmpty<category::CategoryName>) -> Builder<Listed> {
        self.listed(names)
    }

    /// Reads every category of the store, in store position order, including categories registered after
    /// the subscription started. It cannot be combined with listed categories.
    ///
    /// Batches hold events of any category: read them with
    /// [`batch::Batch::iter`](crate::batch::Batch::iter), or decode one category at a time with
    /// [`batch::Batch::decode`](crate::batch::Batch::decode), which skips the others. A cursor behind the
    /// retention horizon of any category fails with [`SubscribeError::CursorBeforeHorizon`].
    pub fn all_categories(self) -> Builder<AllCategories> {
        let mut builder = self.scoped();
        builder.scope = read::Scope::All;

        builder
    }

    fn listed(self, names: impl IntoIterator<Item = category::CategoryName>) -> Builder<Listed> {
        let mut builder = self.scoped();
        builder.listed.extend(names);

        builder
    }
}

impl Builder<Listed> {
    /// Adds `E`'s category.
    pub fn category<E: event::Event>(mut self) -> Self {
        self.listed.push(E::CATEGORY);
        self
    }

    /// Adds the categories of every event type in the tuple `C`.
    pub fn categories_of<C: Categories>(mut self) -> Self {
        self.listed.extend(C::names());
        self
    }

    /// Adds the categories `names`. Whether they are registered in the store is checked when the
    /// subscription starts.
    pub fn categories(mut self, names: impl IntoIterator<Item = category::CategoryName>) -> Self {
        self.listed.extend(names);
        self
    }
}

impl<S> Builder<S> {
    /// Splits the subscription into `shards` shards by stream (default [`Shards::ONE`], not sharded). Each
    /// shard has its own cursor and lease, and gets the events of the streams that hash to it, so several
    /// instances handle one subscription in parallel. Write a literal with [`shards!`](crate::shards).
    ///
    /// Events of one stream stay in order, as each stream belongs to one shard. Events of different streams
    /// are in position order within a shard only: a handler sees no order between streams of other shards,
    /// so it must not depend on one. A stream's shard is fixed by its id and the number of shards: the first
    /// 8 bytes of the SHA-256 of the id's 16 bytes, read as a big-endian integer without its sign bit,
    /// modulo `shards`.
    ///
    /// Instances share the shards fairly by themselves. Each running instance of the subscription takes at
    /// most its share, `shards` divided by the number of live instances and rounded up, from the free
    /// shards; an instance holding more than its share releases the rest after its current batch. A new
    /// instance therefore gets shards from the others within a few [`Builder::acquire_interval`]s, and the
    /// shards of an instance that died are taken over once their leases lapse. One instance handles its
    /// shards' batches one at a time, through its one handler; run more instances (processes, or several
    /// subscriptions with the same name in one process) for parallel handlers.
    ///
    /// The number of shards is part of the definition: changing it needs [`Builder::redefine`], which moves
    /// every shard's cursor to the given start. Otherwise the run fails with
    /// [`SubscribeError::ShardsChanged`].
    pub fn sharded(mut self, shards: Shards) -> Self {
        self.shards = shards;
        self
    }

    /// Where a new subscription starts. Ignored once the subscription exists; see [`Builder::redefine`].
    /// Default [`Start::Beginning`].
    pub fn start(mut self, start: Start) -> Self {
        self.start = start;
        self
    }

    /// Accepts a change of definition: when the stored categories or number of shards differ from the
    /// requested ones, store the new ones and move the cursor of every shard to `start`. Instances still
    /// running the old definition lose their leases. Without it such a change fails with
    /// [`SubscribeError::DefinitionChanged`] or [`SubscribeError::ShardsChanged`].
    pub fn redefine(mut self, start: Start) -> Self {
        self.redefine = Some(start);
        self
    }

    /// How long the lease lasts without renewal. Default 15 s.
    ///
    /// The holder renews it once less than half of it is left: with a checkpoint where possible, otherwise
    /// on a connection of the store's pool, also while a failed batch waits for its retry and while a
    /// [`run`](Builder::run) handler runs. A [`run_pg`](Builder::run_pg) batch holds a lock on the
    /// subscription's row instead, which keeps the lease until its transaction ends, and renews the lease
    /// when it checkpoints. A batch slower than the lease therefore keeps it. A renewal that finds another
    /// instance took over stops a `run` batch from being checkpointed; the handler's call still finishes
    /// first.
    ///
    /// The lease is what a standby waits out after the holder's process died. A `run_pg` batch's lock goes
    /// with its connection: when the holder's host vanishes without closing it, the server notices only
    /// when the connection is found dead. The batch's transaction sets the session's TCP keepalives from
    /// the lease (probes after a third of it, about 5/6 of it in all, at least 4 s) so that happens within
    /// about one lease over TCP; over a Unix socket they do nothing. A live client's kernel answers the
    /// probes, however slowly its handler reads. The lapsed lease of a holder
    /// that hangs inside its handler, connected, is not taken over either, as it would not be with a renewal
    /// on the side; `idle_in_transaction_session_timeout` on the role bounds that, at the cost of ending any
    /// handler that pauses longer between statements.
    pub fn lease(mut self, lease: interval::Interval) -> Self {
        self.lease = lease;
        self
    }

    /// The most commits read per category per batch. A batch can hold up to this many commits of each
    /// category. A sharded subscription counts the commits of every shard, so a shard's batch holds about
    /// this many divided by the shards. Default 1024: a larger batch costs fewer reads per event while
    /// catching up, and a subscription that keeps up gets small batches anyway.
    pub fn batch_size(mut self, batch_size: NonZeroU32) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// What [`batch::Batch::decode`](crate::batch::Batch::decode) does with event types or versions the code
    /// does not know. Default [`event::OnUnknown::Fail`].
    pub fn on_unknown(mut self, on_unknown: event::OnUnknown) -> Self {
        self.on_unknown = on_unknown;
        self
    }

    /// How often a batch is retried after [`handler::HandlerError::Transient`].
    pub fn on_error(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// What tells the caught-up subscription that new events may exist. Call it once; to combine several,
    /// pass a [`waker::Wakers`]. Without a waker, a caught-up subscription reads the log again every 500 ms
    /// ([`waker::recheck::Recheck`]). Whatever the waker, it also reads the log after
    /// [`Builder::max_idle`] without a wake-up.
    pub fn waker(mut self, waker: impl waker::Waker + 'static) -> Self {
        self.waker = Some(Box::new(waker));
        self
    }

    /// How often a standby tries to take the lease. Default 1 s.
    pub fn acquire_interval(mut self, interval: interval::Interval) -> Self {
        self.acquire_interval = interval;
        self
    }

    /// The pause after a database or waker error before trying again. Default 1 s.
    pub fn retry_interval(mut self, interval: interval::Interval) -> Self {
        self.retry_interval = interval;
        self
    }

    /// The longest a caught-up subscription waits for its waker before it reads the log anyway. Default 30 s.
    ///
    /// A waker can stay quiet without failing: a `NotifyWaker` (`wake-notify`) whose connection died
    /// silently (a half-open TCP connection) never hears another notification. Its holder still renews the
    /// lease, so no standby takes over. This backstop bounds how late such a subscription delivers, at the
    /// cost of one read of the log per `max_idle` while nothing is appended. It applies to each shard of
    /// [`Builder::sharded`] on its own.
    pub fn max_idle(mut self, max_idle: interval::Interval) -> Self {
        self.max_idle = max_idle;
        self
    }

    /// How long the commit of a log row may stay missing for no known reason before the subscription fails
    /// with [`SubscribeError::Corrupt`]. Default 10 s.
    ///
    /// A source can sequence a commit before it is visible, while its writer still waits for a synchronous
    /// standby, so a missing commit is read again until it appears. Raise it when standbys can hold commits
    /// back for longer; lower it to report a commit that is gone for good sooner.
    pub fn missing_commit_timeout(mut self, timeout: interval::Interval) -> Self {
        self.missing_commit_timeout = timeout;
        self
    }

    /// Reads the log and the commits from a streaming replica of the store's database instead of the
    /// store's pool: a [`replica::Replica`], or its pool alone (no fallback). Checkpoints, leases and the
    /// handler's transaction stay on the store's pool.
    ///
    /// Before each read the subscription waits until the replica has replayed the WAL position the waker
    /// reported (the sequencer's position after the batch that woke it), or, for a waker that reports none,
    /// the primary's current WAL insert position. It waits however long the replica lags, unless the
    /// replica has a [fallback](replica::Replica::fallback). A pool whose server is not in recovery, such as
    /// a promoted replica, is read without waiting. See [`replica`].
    ///
    /// This holds for [`Builder::all_categories`] and for each shard of [`Builder::sharded`]: every shard
    /// waits and falls back on its own, and all of them take fallback permits from the same limit.
    pub fn replica(mut self, replica: impl Into<replica::Replica>) -> Self {
        self.replica = Some(replica.into());
        self
    }

    fn scoped<T>(self) -> Builder<T> {
        Builder {
            store: self.store,
            name: self.name,
            listed: self.listed,
            scope: self.scope,
            shards: self.shards,
            start: self.start,
            redefine: self.redefine,
            lease: self.lease,
            batch_size: self.batch_size,
            on_unknown: self.on_unknown,
            retry: self.retry,
            waker: self.waker,
            acquire_interval: self.acquire_interval,
            retry_interval: self.retry_interval,
            max_idle: self.max_idle,
            missing_commit_timeout: self.missing_commit_timeout,
            replica: self.replica,
            chosen: PhantomData,
        }
    }
}

impl<S: Scope> Builder<S> {
    /// Delivers batches to a projection in the same database, exactly once: the handler's writes and the
    /// checkpoint commit in one transaction ([`handler::PgHandler`]).
    ///
    /// The batch's transaction locks the subscription's row before the handler runs, and the lock keeps the
    /// lease until the transaction ends: no other instance takes over during a batch, however long it takes.
    ///
    /// The store's pool must allow at least 1 connection plus those the waker keeps
    /// ([`waker::Waker::store_connections`]); otherwise the run fails at start with
    /// [`SubscribeError::PoolTooSmall`].
    pub fn run_pg(self, handler: impl handler::PgHandler + 'static) -> Subscription {
        self.finish(setup::Delivery::Pg(Box::new(handler)))
    }

    /// Delivers batches to anything else, at least once: the checkpoint follows the handler
    /// ([`handler::Handler`]).
    ///
    /// The store's pool must allow at least 1 connection plus those the waker keeps
    /// ([`waker::Waker::store_connections`]); otherwise the run fails at start with
    /// [`SubscribeError::PoolTooSmall`].
    pub fn run(self, handler: impl handler::Handler + 'static) -> Subscription {
        self.finish(setup::Delivery::External(Box::new(handler)))
    }

    fn finish(self, delivery: setup::Delivery) -> Subscription {
        let waker = self
            .waker
            .unwrap_or_else(|| Box::new(waker::recheck::Recheck::default()));
        let pool_needs =
            BATCH_CONNECTIONS.saturating_add(waker::DynWaker::store_connections(&*waker));
        let (status, _) = watch::channel(Status {
            state: State::Starting,
            position: position::Position::BEGINNING,
            high_water: position::Position::BEGINNING,
            shards: Vec::new(),
        });

        Subscription {
            setup: setup::Setup {
                target: setup::Target {
                    store: self.store,
                    name: self.name,
                    categories: self.listed,
                    scope: self.scope,
                    shards: self.shards,
                },
                starting: setup::Starting {
                    start: self.start,
                    redefine: self.redefine,
                },
                paging: setup::Paging {
                    batch_size: self.batch_size.get(),
                    on_unknown: self.on_unknown,
                    missing_commit_timeout: self.missing_commit_timeout.get(),
                },
                leasing: setup::Leasing {
                    lease: self.lease.get(),
                    acquire_interval: self.acquire_interval.get(),
                },
                pacing: setup::Pacing {
                    retry: self.retry,
                    retry_interval: self.retry_interval.get(),
                    max_idle: self.max_idle.get(),
                },
                connections: setup::Connections {
                    pool_needs,
                    replica: self.replica,
                },
            },
            delivery,
            waker,
            status,
        }
    }
}

impl<S> fmt::Debug for Builder<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("name", &self.name)
            .field("categories", &self.listed)
            .finish_non_exhaustive()
    }
}

/// A configured subscription, ready to run.
pub struct Subscription {
    setup: setup::Setup,
    delivery: setup::Delivery,
    waker: Box<dyn waker::DynWaker>,
    status: watch::Sender<Status>,
}

impl Subscription {
    /// The subscription's status, updated as it runs.
    pub fn status(&self) -> watch::Receiver<Status> {
        self.status.subscribe()
    }

    /// Runs on a new task. See [`Subscription::run_until`] for what it does.
    pub fn spawn(self) -> SubscriptionHandle {
        let status = self.status();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(self.run_until(async {
            let _ = stopped.await;
        }));

        SubscriptionHandle {
            stop: Some(stop),
            task,
            status,
        }
    }

    /// Runs until `shutdown` resolves or a fatal error occurs.
    ///
    /// It checks the categories, creates the subscription row if needed (at [`Builder::start`]), then takes
    /// the lease, standing by while another instance holds it. As the lease holder it reads batches after
    /// the cursor, hands them to the handler, and checkpoints. Once caught up it waits for its waker.
    ///
    /// On shutdown it finishes the batch in hand, checkpoints it, releases the lease so a standby takes
    /// over at once, and returns `Ok`. A batch waiting to be retried after a transient handler error is not
    /// retried: the run stops at once and the batch is delivered again on the next start.
    ///
    /// Database and waker errors are retried every [`Builder::retry_interval`], shown as
    /// [`State::Recovering`]; a lost lease returns to standby. Every other error releases the lease and ends
    /// the run.
    ///
    /// The status becomes [`State::Stopped`] when the run returns, and also when its future is dropped
    /// before that (a panicking handler, an aborted task). A dropped run does not release its lease: a
    /// standby takes over once it lapses.
    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), SubscribeError> {
        let mut shutdown: runner::Shutdown = Box::pin(shutdown.fuse());
        let _stopped = runner::MarkStopped(self.status.clone());

        runner::run(self, &mut shutdown).await
    }
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("name", &self.setup.target.name)
            .field("categories", &self.setup.target.categories)
            .finish_non_exhaustive()
    }
}

/// A subscription running on its own task, from [`Subscription::spawn`]. Dropping the handle shuts the
/// subscription down without waiting for it.
#[derive(Debug)]
pub struct SubscriptionHandle {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), SubscribeError>>,
    status: watch::Receiver<Status>,
}

impl SubscriptionHandle {
    /// The current status.
    pub fn status(&self) -> Status {
        self.status.borrow().clone()
    }

    /// A receiver of status changes.
    pub fn status_changes(&self) -> watch::Receiver<Status> {
        self.status.clone()
    }

    /// Whether the subscription has stopped, after a shutdown or a fatal error.
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    /// Finishes the current batch, checkpoints, releases the lease and waits for the task. Returns the
    /// fatal error that stopped the subscription earlier, if one did.
    pub async fn shutdown(mut self) -> Result<(), SubscribeError> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }

        (&mut self.task)
            .await
            .map_err(|_| SubscribeError::Aborted)?
    }

    /// Waits for the subscription to stop by itself, which it does only on a fatal error.
    pub async fn join(mut self) -> Result<(), SubscribeError> {
        let result = (&mut self.task)
            .await
            .map_err(|_| SubscribeError::Aborted)?;
        self.stop.take();

        result
    }
}

/// Where a new subscription starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Start {
    /// Before the first event. If retention dropped events of a category it reads, the subscription fails
    /// with [`SubscribeError::CursorBeforeHorizon`].
    #[default]
    Beginning,
    /// After the store's newest event when the subscription is created.
    Now,
    /// After this position. If retention dropped an event of a category it reads after this position,
    /// the subscription fails with [`SubscribeError::CursorBeforeHorizon`].
    Position(position::Position),
    /// Before the first event retention kept: every event that still exists is delivered, and the events
    /// retention dropped are skipped. This is where a new read model starts in a store with retention.
    ///
    /// The events skipped are those of the categories whose retention horizon is at or below the newest
    /// position the store had assigned when the subscription is created (its newest event's, or a newer
    /// one of an event retention dropped), which covers every drop before it and any drop
    /// of those events while it catches up. The subscription stores that position as its `skip_through`.
    /// A later drop of events positioned after `skip_through`, while its cursor is behind them, still fails
    /// with [`SubscribeError::CursorBeforeHorizon`]: this includes events written before the subscription
    /// was created but sequenced after it.
    ///
    /// Limit: until a store-wide subscription has read past that position, an event missing at or below
    /// the retention horizon of such a category is taken as dropped and skipped. An event missing there
    /// for another reason, such as one deleted by hand, is skipped too, not reported as
    /// [`SubscribeError::Corrupt`].
    Retained,
}

/// How a batch is retried after [`handler::HandlerError::Transient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// The wait before the second attempt. It doubles for each further attempt, up to 30 s.
    pub backoff: interval::Interval,
    /// Attempts in total, the first included. When they run out the subscription stops with
    /// [`SubscribeError::HandlerFailed`].
    pub max_attempts: NonZeroU32,
}

impl RetryPolicy {
    /// A policy with this first backoff and number of attempts.
    pub fn new(backoff: interval::Interval, max_attempts: NonZeroU32) -> Self {
        Self {
            backoff,
            max_attempts,
        }
    }

    /// The wait after failed attempt `attempt` (1-based).
    pub(crate) fn wait(&self, attempt: u32) -> Duration {
        let factor = 1_u32 << attempt.saturating_sub(1).min(16);

        self.backoff.get().saturating_mul(factor).min(MAX_BACKOFF)
    }
}

impl Default for RetryPolicy {
    /// 100 ms backoff, 5 attempts.
    fn default() -> Self {
        Self {
            backoff: DEFAULT_BACKOFF,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
        }
    }
}

/// First backoff of [`RetryPolicy::default`]: short, as most transient errors (a serialization failure, a
/// lock timeout) clear at once.
const DEFAULT_BACKOFF: interval::Interval = pges_core::interval!(100 ms);

/// Attempts of [`RetryPolicy::default`]: with its 100 ms backoff, a batch is given up after about 1.5 s of
/// transient failures.
const DEFAULT_MAX_ATTEMPTS: NonZeroU32 = match NonZeroU32::new(5) {
    Some(attempts) => attempts,
    None => NonZeroU32::MIN,
};

/// The event types of a tuple of [`event::Event`]s, for [`Builder::categories_of`]. Implemented for tuples of
/// one to eight event types. Sealed.
pub trait Categories: sealed::Tuple {
    /// The categories of the tuple's event types, in order.
    fn names() -> non_empty::NonEmpty<category::CategoryName>;
}

macro_rules! categories_for_tuple {
    ($first:ident $(, $rest:ident)*) => {
        impl<$first: event::Event $(, $rest: event::Event)*> sealed::Tuple for ($first, $($rest,)*) {}

        impl<$first: event::Event $(, $rest: event::Event)*> Categories for ($first, $($rest,)*) {
            fn names() -> non_empty::NonEmpty<category::CategoryName> {
                non_empty::NonEmpty::new($first::CATEGORY, [$($rest::CATEGORY),*])
            }
        }
    };
}

categories_for_tuple!(A);
categories_for_tuple!(A, B);
categories_for_tuple!(A, B, C);
categories_for_tuple!(A, B, C, D);
categories_for_tuple!(A, B, C, D, E);
categories_for_tuple!(A, B, C, D, E, F);
categories_for_tuple!(A, B, C, D, E, F, G);
categories_for_tuple!(A, B, C, D, E, F, G, H);

/// What a subscription is doing, and how far it is.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Status {
    /// What it is doing.
    pub state: State,
    /// The cursor: the position of the last event handled (or skipped past) and checkpointed.
    pub position: position::Position,
    /// The store's newest position when the subscription last read the log.
    pub high_water: position::Position,
    /// The shards this instance holds, for a [sharded](Builder::sharded) subscription; empty otherwise.
    /// `position` is then the lowest cursor among them.
    pub shards: Vec<Shard>,
}

impl Status {
    /// How many positions the cursor is behind the last high-water mark read. Positions of other
    /// categories count too.
    pub fn lag(&self) -> u64 {
        self.high_water.get().saturating_sub(self.position.get())
    }
}

/// One shard of a [sharded](Builder::sharded) subscription, from 0 to the number of shards less one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Shard(u16);

impl Shard {
    /// The shard's number.
    pub fn get(self) -> u16 {
        self.0
    }
}

impl fmt::Display for Shard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// What a subscription is doing.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum State {
    /// Checking its definition.
    Starting,
    /// Another instance holds the lease; this one waits to take it over.
    Standby,
    /// It holds the lease and is reading or waiting for new events.
    Running,
    /// It is retrying after this error.
    Recovering(Arc<SubscribeError>),
    /// It has stopped: the run returned, or its future was dropped (a panicking handler, an aborted task).
    Stopped,
}

/// A subscription could not start or stopped with an error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SubscribeError {
    /// The store's pool allows fewer connections than the subscription holds at once. `run_pg` and `run`
    /// need 1, and a waker adds the connections it keeps ([`waker::Waker::store_connections`]; 1 for a
    /// `NotifyWaker` on the store's pool). Other users of the pool need their own on top; see
    /// [`Builder`], Pool size.
    #[error(
        "the store's pool allows {max_connections} connections; the subscription needs at least {needed}"
    )]
    PoolTooSmall {
        /// The pool's `max_connections`.
        max_connections: u32,
        /// What the subscription and its waker hold at once.
        needed: u32,
    },
    /// A requested category is not registered in the store.
    #[error("category {0} is not registered in the store")]
    UnknownCategory(category::CategoryName),
    /// The subscription exists with other categories, and [`Builder::redefine`] was not given.
    #[error("subscription categories changed from {stored:?} to {requested:?}")]
    DefinitionChanged {
        /// The stored category ids.
        stored: Vec<category::CategoryId>,
        /// The requested category ids.
        requested: Vec<category::CategoryId>,
    },
    /// The subscription exists with another number of shards, and [`Builder::redefine`] was not given.
    #[error("subscription shards changed from {stored} to {requested}")]
    ShardsChanged {
        /// The stored number of shards.
        stored: u16,
        /// The requested number of shards.
        requested: u16,
    },
    /// The cursor is behind a category's retention horizon: events after it were removed. Rebuild the read
    /// model under a new subscription created with [`Start::Retained`], which reads every event retention
    /// kept, starting from snapshots or another projection for the state the removed events built.
    #[error("cursor {cursor} is behind the retention horizon {horizon} of category {category}")]
    CursorBeforeHorizon {
        /// The category.
        category: category::CategoryId,
        /// The subscription's cursor.
        cursor: position::Position,
        /// The category's horizon.
        horizon: position::Position,
    },
    /// The handler failed with a fatal error, or a transient one on every attempt. Nothing of the batch was
    /// checkpointed.
    #[error("handler failed on the batch from position {first} to {last}")]
    HandlerFailed {
        /// The batch's first position.
        first: position::Position,
        /// The batch's last position (its cut).
        last: position::Position,
        /// The handler's error.
        source: handler::BoxError,
    },
    /// A stored event type id is missing from the store's `event_types`.
    #[error(
        "event at position {position} of category {category} has unknown event type id {type_id:?}"
    )]
    UnknownEventType {
        /// The event's position.
        position: position::Position,
        /// Its category.
        category: category::CategoryId,
        /// The stored id.
        type_id: frame::EventTypeId,
    },
    /// A commit's payload frame could not be decoded.
    #[error("commit at position {position} could not be decoded")]
    Frame {
        /// The commit's last position.
        position: position::Position,
        /// The frame error.
        source: frame::FrameError,
    },
    /// A stored row breaks an invariant of the schema.
    #[error("invalid row at position {position}: {reason}")]
    Corrupt {
        /// The commit's last position.
        position: position::Position,
        /// What is wrong.
        reason: &'static str,
    },
    /// A migration raised the shared or the store's `min_compatible` above this crate's schema version while
    /// the subscription ran: the database no longer supports this release. Found on the next lease renewal or
    /// attempt to take a lease, which the database then refuses: a holder releases its lease, and a standby
    /// does not take one.
    #[error(
        "scope {scope} requires schema version {min_compatible} or newer; this crate knows {crate_version}"
    )]
    CrateTooOld {
        /// `pges` or the store's name.
        scope: String,
        /// The oldest schema version the scope still supports.
        min_compatible: migrate::SchemaVersion,
        /// The newest schema version this crate knows for the scope.
        crate_version: migrate::SchemaVersion,
    },
    /// The shared scope's, the store's or its outbox scope's schema is older than this crate needs: the
    /// release's migrations have not run on it yet. Found on the next lease renewal or attempt to take a
    /// lease, which the database then refuses: a holder releases its lease, and a standby does not take one.
    /// Run the migrations, then start the subscription again.
    #[error("scope {scope} is at schema version {database}; this crate needs {required}")]
    SchemaBehind {
        /// `pges`, the store's name, or its outbox scope (`<store>.outbox`).
        scope: String,
        /// The scope's schema version in the database.
        database: migrate::SchemaVersion,
        /// The schema version this crate needs for the scope.
        required: migrate::SchemaVersion,
    },
    /// The waker failed. Retried, unless it read a corrupt log row ([`waker::WakeError::is_retried`]).
    #[error(transparent)]
    Wake(waker::WakeError),
    /// A database error. Retried.
    #[error(transparent)]
    Database(#[from] pges_postgres::error::DbError),
    /// The subscription's task panicked or was cancelled.
    #[error("the subscription task panicked or was cancelled")]
    Aborted,
}

impl SubscribeError {
    /// Whether the subscription retries after this error instead of stopping.
    pub fn is_retried(&self) -> bool {
        match self {
            Self::Database(_) => true,
            Self::Wake(error) => error.is_retried(),
            _ => false,
        }
    }
}

/// The longest wait between handler attempts: a handler that keeps failing is still retried about twice a
/// minute.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// [`Builder::lease`]'s default: a standby takes over within 15 s of its holder dying, and a holder renews
/// every 7.5 s or so.
pub(crate) const DEFAULT_LEASE: interval::Interval = pges_core::interval!(15 s);
/// [`Builder::acquire_interval`]'s default: a standby notices a free lease within a second.
const DEFAULT_ACQUIRE_INTERVAL: interval::Interval = pges_core::interval!(1 s);
/// [`Builder::retry_interval`]'s default: a database or waker outage costs one try a second.
const DEFAULT_RETRY_INTERVAL: interval::Interval = pges_core::interval!(1 s);
/// [`Builder::max_idle`]'s default: one read of the log per 30 s bounds how late a silent waker delivers.
const DEFAULT_MAX_IDLE: interval::Interval = pges_core::interval!(30 s);
/// [`Builder::missing_commit_timeout`]'s default, and a backfill's: far longer than a commit normally stays
/// invisible.
pub(crate) const DEFAULT_MISSING_COMMIT_TIMEOUT: interval::Interval = pges_core::interval!(10 s);
/// [`Builder::batch_size`]'s default: fewer reads per event while catching up, small batches once caught up.
const DEFAULT_BATCH_SIZE: NonZeroU32 = match NonZeroU32::new(1024) {
    Some(size) => size,
    None => NonZeroU32::MIN,
};

/// The store connections a subscription's batch holds at once: `run_pg`'s transaction, whose row lock keeps
/// the lease, or `run`'s reads, checkpoints and renewals in turn.
const BATCH_CONNECTIONS: u32 = 1;

/// `^[a-z][a-z0-9_.-]{0,99}$`, the CHECK on `subscriptions.name` and `backfills.name`. Names are bound, never
/// interpolated; the type gives a typed error instead of a constraint violation.
pub(crate) const fn validate_name(name: &str) -> Result<(), SubscriptionNameError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() {
        return Err(SubscriptionNameError::Empty);
    }
    if bytes.len() > SubscriptionName::MAX_LEN {
        return Err(SubscriptionNameError::TooLong);
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(SubscriptionNameError::InvalidStart);
    }

    let mut i = 1;
    while i < bytes.len() {
        match bytes[i] {
            b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' => {}
            _ => return Err(SubscriptionNameError::InvalidCharacter),
        }
        i += 1;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_waits_double_up_to_the_cap() {
        let policy = RetryPolicy::new(pges_core::interval!(100 ms), NonZeroU32::MIN);

        assert_eq!(policy.wait(1), Duration::from_millis(100));
        assert_eq!(policy.wait(2), Duration::from_millis(200));
        assert_eq!(policy.wait(4), Duration::from_millis(800));
        assert_eq!(policy.wait(40), MAX_BACKOFF);
    }

    #[test]
    fn lag_counts_positions_behind_the_high_water_mark() {
        let status = Status {
            state: State::Running,
            position: pges_core::position!(7),
            high_water: pges_core::position!(10),
            shards: Vec::new(),
        };

        assert_eq!(status.lag(), 3);
    }

    #[test]
    fn accepts_subscription_names_only() {
        let long: &'static str = "a".repeat(100).leak();
        let too_long: &'static str = "a".repeat(101).leak();

        assert!(SubscriptionName::new("jobs-board.v3").is_ok());
        assert!(SubscriptionName::new("a").is_ok());
        assert!(SubscriptionName::new(long).is_ok());
        assert_eq!(
            SubscriptionName::new(too_long),
            Err(SubscriptionNameError::TooLong)
        );
        assert_eq!(SubscriptionName::new(""), Err(SubscriptionNameError::Empty));
        assert_eq!(
            SubscriptionName::new("Jobs"),
            Err(SubscriptionNameError::InvalidStart)
        );
        assert_eq!(
            SubscriptionName::new("1jobs"),
            Err(SubscriptionNameError::InvalidStart)
        );
        assert_eq!(
            SubscriptionName::parse("jobs board"),
            Err(SubscriptionNameError::InvalidCharacter)
        );
        assert_eq!(
            "jobs-board.v3".parse::<SubscriptionName>(),
            Ok(crate::subscription_name!("jobs-board.v3"))
        );
        assert_eq!(
            SubscriptionName::try_from(String::from("jobs-board.v3")),
            Ok(crate::subscription_name!("jobs-board.v3"))
        );
    }

    #[test]
    fn shards_are_between_one_and_the_maximum() {
        assert_eq!(Shards::new(0), None);
        assert_eq!(Shards::new(1), Some(Shards::ONE));
        assert_eq!(Shards::new(1024), Some(Shards::MAX));
        assert_eq!(Shards::new(1025), None);
        assert_eq!(crate::shards!(8).get(), 8);
    }
}

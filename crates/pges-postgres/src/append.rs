//! Appending events (`sql/append/`).
//!
//! An append is one statement. When it returns no row, one follow-up query classifies why: a retry of an
//! append that already succeeded (returned as [`Outcome::Deduplicated`]), a version conflict, a stream in
//! another category or state, or a commit id at or below the stream's last one. Commit ids are always
//! generated on the client, so a lost response can be retried safely.

mod batch;
pub(crate) mod classify;
mod commit_id;
pub(crate) mod prepare;
mod retry;
pub(crate) mod single;
mod stream_row;

use std::{
    fmt,
    future::{Future, IntoFuture},
    ops::RangeInclusive,
    pin::Pin,
};

use sqlx::{Connection, PgConnection};

use pges_core::{aggregate, category, commit, event, metadata, stream, version};

use crate::{ambient, error, store, unit_of_work};

impl store::Store {
    /// Appends `events` to one stream, checking `expected` first.
    ///
    /// Returns a builder; `.await` it to run the append. Outside a [`unit_of_work::UnitOfWork`] the append
    /// commits on its own, and after a lost connection it is retried once on a new one: a retry of an append
    /// that already committed returns its original result with [`Outcome::Deduplicated`].
    pub fn append<'a, E: event::Event>(
        &'a self,
        stream: impl Into<stream::StreamRef>,
        expected: version::ExpectedVersion,
        events: &'a [E],
    ) -> Append<'a, E> {
        Append::new(Target::Pool(self), stream.into(), expected, events)
    }

    /// Appends on `conn`, which may be inside a transaction the caller owns (for example a projection's).
    ///
    /// The append is not retried after a lost connection, and after an error the caller must roll the
    /// transaction back. A crate-generated commit id that fell behind the stream's last one is replaced while
    /// the transaction holds the stream's row lock; outside a transaction that lock ends with its statement,
    /// so the append can still fail with [`AppendError::CommitIdOutOfOrder`] under heavy contention. Outside
    /// a transaction, an append with [`Append::snapshot_after`] runs in a transaction of its own, so its
    /// events and its snapshot commit together.
    pub fn append_in<'a, E: event::Event>(
        &'a self,
        conn: &'a mut PgConnection,
        stream: impl Into<stream::StreamRef>,
        expected: version::ExpectedVersion,
        events: &'a [E],
    ) -> Append<'a, E> {
        Append::new(
            Target::Connection {
                store: self,
                conn,
                state: None,
                lease: PoolLease::Unknown,
            },
            stream.into(),
            expected,
            events,
        )
    }

    /// Appends to several streams in one statement and one transaction: all succeed or none do.
    ///
    /// The entries are sorted by stream id, so concurrent calls lock streams in the same order. The statement
    /// is planned for its streams (a custom plan) whatever the planner's statistics and `plan_cache_mode`,
    /// so a batch locks only the partitions of `streams` its streams live in. A batch naming a stream twice
    /// fails with [`AppendError::DuplicateStream`]. The results are in entry order.
    pub fn append_many<'a>(
        &'a self,
        entries: impl IntoIterator<Item = AppendEntry<'a>>,
    ) -> AppendMany<'a> {
        AppendMany {
            target: Target::Pool(self),
            entries: entries.into_iter().collect(),
            metadata: metadata::Metadata::default(),
        }
    }
}

/// An append to one stream, run when awaited. Built by [`store::Store::append`],
/// [`store::Store::append_in`] and [`unit_of_work::UnitOfWork::append`].
#[must_use = "an append does nothing until it is awaited"]
pub struct Append<'a, E> {
    target: Target<'a>,
    stream: stream::StreamRef,
    expected: version::ExpectedVersion,
    events: &'a [E],
    metadata: metadata::Metadata,
    commit_id: Option<commit::CommitId>,
    snapshot: Option<prepare::SnapshotWrite>,
}

impl<'a, E: event::Event> Append<'a, E> {
    /// The commit's metadata, shared by its events. Fields it leaves unset are filled from the
    /// [`ambient::scope`] and, with the `otel` feature, the trace from the current span.
    pub fn metadata(mut self, metadata: metadata::Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Uses this commit id instead of generating one, so the caller can retry the append itself: an append
    /// with an id that already committed on this stream returns the original result with
    /// [`Outcome::Deduplicated`]. The id must be above the stream's last commit id, or the append fails with
    /// [`AppendError::CommitIdOutOfOrder`]; unlike a generated id, it is never replaced.
    pub fn commit_id(mut self, commit_id: commit::CommitId) -> Self {
        self.commit_id = Some(commit_id);
        self
    }

    /// Writes a snapshot of `state` (the aggregate after these events) in the same transaction, when the
    /// aggregate's [`aggregate::SnapshotPolicy`] fires: always for `Manual`, and for `EveryN(n)` when the
    /// stored snapshot is at least `n` versions behind.
    pub fn snapshot_after<A>(mut self, state: &A) -> Self
    where
        A: aggregate::Snapshotted<Event = E>,
    {
        self.snapshot = Some(prepare::SnapshotWrite::new(state));
        self
    }
}

impl<'a, E: event::Event> IntoFuture for Append<'a, E> {
    type Output = Result<AppendResult, AppendError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

/// The outcome of a successful append.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AppendResult {
    /// The stream appended to.
    pub stream_id: stream::StreamId,
    /// The commit holding the events.
    pub commit_id: commit::CommitId,
    /// The versions the events took.
    pub versions: RangeInclusive<version::Version>,
    /// Whether this call wrote the events or found them already written.
    pub outcome: Outcome,
}

impl AppendResult {
    /// The stream's version after the append.
    pub fn last_version(&self) -> version::Version {
        *self.versions.end()
    }

    /// What to expect for the next append to this stream.
    pub fn expected(&self) -> version::ExpectedVersion {
        version::ExpectedVersion::Exact(self.last_version())
    }
}

/// Whether an append wrote its events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// The events were written by this call.
    Appended,
    /// The commit id had already been written to this stream, by an earlier attempt of the same append;
    /// nothing was written and the original result is returned.
    Deduplicated,
}

/// One stream's part of [`store::Store::append_many`].
pub struct AppendEntry<'a> {
    stream: stream::StreamRef,
    expected: version::ExpectedVersion,
    events: Box<dyn prepare::EventBatch + 'a>,
}

impl<'a> AppendEntry<'a> {
    /// Appends `events` to `stream`, checking `expected` first.
    pub fn new<E: event::Event>(
        stream: impl Into<stream::StreamRef>,
        expected: version::ExpectedVersion,
        events: &'a [E],
    ) -> Self {
        Self {
            stream: stream.into(),
            expected,
            events: Box::new(prepare::Events(events)),
        }
    }
}

/// Appends to several streams, run when awaited. Built by [`store::Store::append_many`] and
/// [`unit_of_work::UnitOfWork::append_many`].
#[must_use = "an append does nothing until it is awaited"]
pub struct AppendMany<'a> {
    target: Target<'a>,
    entries: Vec<AppendEntry<'a>>,
    metadata: metadata::Metadata,
}

impl AppendMany<'_> {
    /// The metadata of every commit in the batch. Fields it leaves unset are filled as for
    /// [`Append::metadata`].
    pub fn metadata(mut self, metadata: metadata::Metadata) -> Self {
        self.metadata = metadata;
        self
    }
}

impl<E> fmt::Debug for Append<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Append")
            .field("stream", &self.stream)
            .field("expected", &self.expected)
            .field("events", &self.events.len())
            .field("metadata", &self.metadata)
            .field("commit_id", &self.commit_id)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for AppendEntry<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppendEntry")
            .field("stream", &self.stream)
            .field("expected", &self.expected)
            .field("category", &self.events.category())
            .field("events", &self.events.len())
            .finish()
    }
}

impl fmt::Debug for AppendMany<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppendMany")
            .field("entries", &self.entries)
            .field("metadata", &self.metadata)
            .finish_non_exhaustive()
    }
}

impl<'a> IntoFuture for AppendMany<'a> {
    type Output = Result<Vec<AppendResult>, AppendError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

/// An append failed. Nothing was written.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AppendError {
    /// The stream is not at the expected version. `actual` is `None` when the stream does not exist.
    #[error("stream {stream_id} is at version {actual:?}, expected {expected:?}")]
    Conflict {
        /// The stream.
        stream_id: stream::StreamId,
        /// What the append expected.
        expected: version::ExpectedVersion,
        /// The stream's version.
        actual: Option<version::Version>,
    },
    /// The stream exists in another category than the events'.
    #[error("stream {stream_id} belongs to category {stream_category}, not {event_category}")]
    CategoryMismatch {
        /// The stream.
        stream_id: stream::StreamId,
        /// The stream's category.
        stream_category: category::CategoryName,
        /// The events' category.
        event_category: category::CategoryName,
    },
    /// The stream was deleted.
    #[error("stream {0} was deleted")]
    StreamDeleted(stream::StreamId),
    /// The stream was archived and takes no more events.
    #[error("stream {0} is archived")]
    StreamArchived(stream::StreamId),
    /// A caller-supplied commit id is at or below the stream's last commit id.
    ///
    /// A commit id the crate generated is replaced instead: the append runs again with an id above the
    /// stream's last one, chosen while its transaction holds the stream's row lock, so the new id cannot
    /// fall behind. Only [`store::Store::append_in`] on a connection outside a transaction, where that lock
    /// ends with its statement, can still fail with this error for a generated id, after five new ids.
    /// Nothing was written, so the append can be retried.
    #[error("commit id {commit_id} is not above the last commit id of stream {stream_id}")]
    CommitIdOutOfOrder {
        /// The stream.
        stream_id: stream::StreamId,
        /// The rejected id.
        commit_id: commit::CommitId,
    },
    /// The commit id's timestamp is further from the database clock than `StoreConfig::max_clock_skew`.
    #[error("commit id {0} is outside the clock skew tolerance")]
    CommitIdSkew(commit::CommitId),
    /// A unit of work's transaction ended before the append: a savepoint begin on its connection failed or
    /// was dropped, which rolls back the whole transaction (see [`unit_of_work::UnitOfWork`]). Nothing was
    /// written.
    #[error("the unit of work's transaction has ended")]
    TransactionEnded,
    /// Two different appends used the same commit id. Inside a transaction the transaction is aborted.
    #[error("commit id {0} was already used by another append")]
    DuplicateCommit(commit::CommitId),
    /// More events than one commit can hold.
    #[error("a commit holds at most {max} events")]
    TooManyEvents {
        /// The limit, 32767.
        max: u16,
    },
    /// An append needs at least one event.
    #[error("an append needs at least one event")]
    NoEvents,
    /// [`store::Store::append_many`] was given the same stream twice.
    #[error("stream {0} appears twice in one append_many")]
    DuplicateStream(stream::StreamId),
    /// The events' category is not registered in the store.
    #[error("category {0} is not registered in the store")]
    UnknownCategory(category::CategoryName),
    /// No partition of the category takes the commit: its newest time leaf ends before the commit id's time,
    /// because [`Admin::maintain`](crate::admin::Admin::maintain) has not run for about
    /// [`LEAVES_AHEAD`](crate::admin::LEAVES_AHEAD) buckets. Nothing was written; inside a transaction the
    /// transaction is aborted. Run `maintain`, then retry. [`Admin::partition_headroom`](crate::admin::Admin::partition_headroom)
    /// tells how far ahead the leaves reach, so this can be alerted on before it happens. In an
    /// [`store::Store::append_many`], `commit_id` is that of the batch's first commit in the category.
    ///
    /// It is also returned when the category's partition of `commits` itself is missing (detached or dropped
    /// by hand). For a batch over several categories, the category is then read from PostgreSQL's error
    /// detail, which PostgreSQL leaves out when the role may not read `commits.category_id` or `commits` has
    /// row-level security; without it the error stays [`AppendError::Database`].
    #[error("no partition of category {category} takes commit id {commit_id}: run Admin::maintain")]
    NoPartition {
        /// The category.
        category: category::CategoryName,
        /// The commit id no partition takes.
        commit_id: commit::CommitId,
    },
    /// An event could not be encoded.
    #[error(transparent)]
    Encode(event::CodecError),
    /// The snapshot passed to [`Append::snapshot_after`] could not be encoded.
    #[error("could not encode the snapshot: {0}")]
    SnapshotEncode(event::BoxError),
    /// The append inside a [`unit_of_work::UnitOfWork`] needed to register its event type, which takes a
    /// second connection from the store's pool, but the pool has a single connection and the unit of work
    /// holds it. Call [`store::Store::register`] for the type before beginning, or use a larger pool.
    #[error(
        "registering the event types of category {0} needs a second pooled connection, and the pool has one"
    )]
    NoSpareConnection(category::CategoryName),
    /// A database error.
    #[error(transparent)]
    Database(error::DbError),
}

impl From<sqlx::Error> for AppendError {
    fn from(source: sqlx::Error) -> Self {
        Self::Database(source.into())
    }
}

impl From<store::RegisterError> for AppendError {
    fn from(error: store::RegisterError) -> Self {
        match error {
            store::RegisterError::UnknownCategory(name) => Self::UnknownCategory(name),
            store::RegisterError::Database(error) => Self::Database(error),
        }
    }
}

/// Where an append runs.
pub(crate) enum Target<'a> {
    /// A pooled connection, in autocommit.
    Pool(&'a store::Store),
    /// A connection that may be inside a transaction. `state` is the unit of work to mark failed when an
    /// error leaves the transaction unusable or partly written.
    Connection {
        store: &'a store::Store,
        conn: &'a mut PgConnection,
        state: Option<&'a mut unit_of_work::State>,
        lease: PoolLease,
    },
}

/// Whether `conn` of a [`Target::Connection`] is known to come from the store's pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolLease {
    /// A unit of work started by [`store::Store::begin`] holds one of the pool's connections.
    Held,
    /// The caller's own connection, from this pool or another.
    Unknown,
}

impl Target<'_> {
    fn store(&self) -> &store::Store {
        match self {
            Self::Pool(store) => store,
            Self::Connection { store, .. } => store,
        }
    }

    fn lease(&self) -> PoolLease {
        match self {
            Self::Pool(_) => PoolLease::Unknown,
            Self::Connection { lease, .. } => *lease,
        }
    }

    /// Refuses to run in autocommit what the unit of work meant to run in its transaction.
    fn check_open(&self) -> Result<(), AppendError> {
        match self {
            Self::Connection {
                state: Some(unit_of_work::State::Ended),
                ..
            } => Err(AppendError::TransactionEnded),
            _ => Ok(()),
        }
    }
}

impl<'a, E: event::Event> Append<'a, E> {
    pub(crate) fn new(
        target: Target<'a>,
        stream: stream::StreamRef,
        expected: version::ExpectedVersion,
        events: &'a [E],
    ) -> Self {
        Self {
            target,
            stream,
            expected,
            events,
            metadata: metadata::Metadata::default(),
            commit_id: None,
            snapshot: None,
        }
    }

    async fn run(self) -> Result<AppendResult, AppendError> {
        let Self {
            target,
            stream,
            expected,
            events,
            metadata,
            commit_id,
            snapshot,
        } = self;
        let metadata = ambient::resolve(metadata);
        if let Some(Err(error)) = snapshot.as_ref().map(|s| &s.state) {
            return Err(AppendError::SnapshotEncode(error.to_string().into()));
        }
        target.check_open()?;

        let store = target.store().clone();
        let mut prepared = prepare::prepare(
            &store,
            target.lease(),
            &prepare::Events(events),
            stream,
            expected,
            &metadata,
            commit_id,
        )
        .await?;

        let result = match target {
            Target::Pool(store) => {
                single::append_pooled(store, &mut prepared, snapshot.as_ref()).await
            }
            Target::Connection {
                store, conn, state, ..
            } => {
                // An append dropped while its statement runs leaves the statement's error, if it raises one,
                // unread on the connection, and sqlx returns it at the next statement. So the unit of work
                // counts as failed until the append ends without aborting the transaction.
                let state = FailedUntilRestored::mark(state);
                // Outside a transaction each statement would commit on its own: the events could commit
                // without their snapshot.
                let result = match snapshot.as_ref() {
                    Some(snapshot) if !conn.is_in_transaction() => {
                        single::append_with_snapshot(store, conn, &mut prepared, snapshot).await
                    }
                    snapshot => {
                        single::append_in_transaction(store, conn, &mut prepared, snapshot).await
                    }
                };
                if !result.as_ref().is_err_and(AppendError::aborts_transaction) {
                    state.restore();
                }

                result
            }
        };

        result
            .map_err(|error| classify::no_partition(error, &store, std::slice::from_ref(&prepared)))
    }
}

impl<'a> AppendMany<'a> {
    pub(crate) fn new(target: Target<'a>, entries: Vec<AppendEntry<'a>>) -> Self {
        Self {
            target,
            entries,
            metadata: metadata::Metadata::default(),
        }
    }

    async fn run(self) -> Result<Vec<AppendResult>, AppendError> {
        let Self {
            target,
            entries,
            metadata,
        } = self;
        let metadata = ambient::resolve(metadata);
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        target.check_open()?;

        if let Some(stream_id) = batch::first_duplicate(entries.iter().map(|entry| entry.stream.id))
        {
            return Err(AppendError::DuplicateStream(stream_id));
        }

        let store = target.store().clone();
        let lease = target.lease();
        let mut prepared = Vec::with_capacity(entries.len());
        for entry in entries {
            prepared.push(
                prepare::prepare(
                    &store,
                    lease,
                    entry.events.as_ref(),
                    entry.stream,
                    entry.expected,
                    &metadata,
                    None,
                )
                .await?,
            );
        }

        let result = match target {
            Target::Pool(store) => batch::append_many_pooled(store, &mut prepared).await,
            Target::Connection {
                store, conn, state, ..
            } => {
                // A batch that fails, or is dropped before it finishes, may have written some of its streams;
                // only a rollback undoes that. So the unit of work counts as failed until the batch succeeds.
                let state = FailedUntilRestored::mark(state);
                // Outside a transaction each statement would commit on its own: part of the batch could
                // commit before another part fails.
                let result = if conn.is_in_transaction() {
                    batch::append_many_with_custom_plans(store, conn, &mut prepared).await
                } else {
                    batch::append_many_in_own_transaction(store, conn, &mut prepared).await
                };
                if result.is_ok() {
                    state.restore();
                }

                result
            }
        };

        result.map_err(|error| classify::no_partition(error, &store, &prepared))
    }
}

impl AppendError {
    /// Whether the error left the surrounding transaction aborted.
    fn aborts_transaction(&self) -> bool {
        matches!(
            self,
            Self::CommitIdSkew(_)
                | Self::DuplicateCommit(_)
                | Self::NoPartition { .. }
                | Self::Database(_)
        )
    }
}

/// A unit of work's state while an append runs in its transaction: [`unit_of_work::State::Failed`] until
/// [`FailedUntilRestored::restore`] puts back the state it had. An append that is dropped, or fails in a way
/// that leaves the transaction unusable, leaves it failed.
struct FailedUntilRestored<'s> {
    state: Option<&'s mut unit_of_work::State>,
    before: Option<unit_of_work::State>,
}

impl<'s> FailedUntilRestored<'s> {
    fn mark(mut state: Option<&'s mut unit_of_work::State>) -> Self {
        let before = state.as_deref().copied();
        if let Some(state) = state.as_deref_mut() {
            *state = unit_of_work::State::Failed;
        }

        Self { state, before }
    }

    fn restore(self) {
        if let (Some(state), Some(before)) = (self.state, self.before) {
            *state = before;
        }
    }
}

/// `streams.state`, mirrored from its CHECK constraint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamState {
    Active,
    Archived,
    Deleted,
}

impl StreamState {
    pub(crate) fn from_code(code: i16) -> Option<Self> {
        match code {
            0 => Some(Self::Active),
            1 => Some(Self::Archived),
            2 => Some(Self::Deleted),
            _ => None,
        }
    }
}

pub(crate) fn to_i64(version: version::Version) -> i64 {
    version.to_i64()
}

pub(crate) fn to_version(value: i64) -> Option<version::Version> {
    version::Version::from_i64(value)
}

#[cfg(test)]
mod tests {
    use sqlx::Connection;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn a_unit_of_work_is_failed_until_its_append_restores_it() {
        for before in [unit_of_work::State::Open, unit_of_work::State::Failed] {
            let mut state = before;
            let marked = FailedUntilRestored::mark(Some(&mut state));
            marked.restore();
            assert_eq!(state, before);

            let mut state = before;
            {
                let _not_restored = FailedUntilRestored::mark(Some(&mut state));
            }
            assert_eq!(state, unit_of_work::State::Failed);
        }

        FailedUntilRestored::mark(None).restore();
    }

    /// `streams.state` accepts exactly the codes `StreamState` knows.
    #[tokio::test]
    async fn stream_states_mirror_the_check_constraint() -> anyhow::Result<()> {
        assert_eq!(StreamState::from_code(0), Some(StreamState::Active));
        assert_eq!(StreamState::from_code(1), Some(StreamState::Archived));
        assert_eq!(StreamState::from_code(2), Some(StreamState::Deleted));

        let db = pges_testing::TestDb::new().await?;
        let mut conn = db.connect().await?;
        // pges-testing links its own build of this crate, whose `store::Outbox` is another type here.
        pges_testing::create_store(
            &mut conn,
            &pges_core::store_name!("parity"),
            &pges_testing::definition(Default::default()),
        )
        .await?;
        for code in -1_i16..=3 {
            let id = Uuid::now_v7();
            let inserted = sqlx::query(
                "INSERT INTO parity.streams
                   (version, stream_id, first_commit_id, last_commit_id, category_id, state)
                 VALUES (1, $1, $1, $1, 1, $2)",
            )
            .bind(id)
            .bind(code)
            .execute(&mut conn)
            .await;

            assert_eq!(
                inserted.is_ok(),
                StreamState::from_code(code).is_some(),
                "state {code}"
            );
        }

        conn.close().await?;
        db.cleanup().await
    }
}

//! Handling commands: load an aggregate, decide on its state, append the events the decision returns.
//!
//! [`store::Store::handle`] handles a command on its own, [`unit_of_work::UnitOfWork::handle`] and
//! [`unit_of_work::WrappedUnitOfWork::handle`] inside a transaction. Each loads the aggregate, calls the
//! `decide` closure with its state, and appends the events `decide` returns with the version it loaded as the
//! expected version. When another append to the stream commits in between, the append fails with a version
//! conflict; the command then loads the aggregate again and calls `decide` again, up to
//! [`RetryPolicy::max_attempts`] times.
//!
//! `decide` returns `Err` to reject a command; nothing is appended then. The `pges` crate's docs have an
//! example (Commands), and `examples/examples/commands.rs` in the repository runs one.
//!
//! # Running a command again
//!
//! A command that failed with a lost connection may have been appended
//! ([`error::DbError::outcome_unknown`](crate::error::DbError::outcome_unknown)). To run it again safely, give
//! it a commit id with [`Handle::commit_id`] and run it again with the same id: when the stream already holds
//! a commit with that id, the command returns that commit, with [`append::Outcome::Deduplicated`], and does
//! not call `decide`.
//!
//! Commit ids increase within a stream, so a commit id only appends while it is above the stream's last
//! one. Generate it with [`commit::CommitId::generate`] just before handling the command the first time. When
//! another append with a later id commits first, a run with this id fails with
//! [`append::AppendError::CommitIdOutOfOrder`]: nothing was appended, and the command runs again only under a
//! new id. Without [`Handle::commit_id`], each append generates its own id, so conflicts are always retried,
//! but a command that failed with an unknown outcome cannot be told apart from one that did not append.

use std::{
    error, fmt,
    future::{Future, IntoFuture},
    num::NonZeroU32,
    pin::Pin,
};

use futures_util::{StreamExt, TryStreamExt};

use pges_core::{aggregate, commit, event, metadata, stream, version};

use crate::{append, catalog, load, read, sql::statement, store, unit_of_work};

impl store::Store {
    /// Handles a command on one stream: loads the aggregate, calls `decide` with its state, and appends the
    /// events it returns, expecting the version it loaded.
    ///
    /// Returns a builder; `.await` it to run the command. A version conflict loads the aggregate again and
    /// calls `decide` again, up to [`RetryPolicy::max_attempts`] times, so `decide` must have no effects of its
    /// own. Each append commits on its own, as [`store::Store::append`] does. See the [module](crate::command)
    /// docs.
    pub fn handle<A, F, R>(
        &self,
        stream: impl Into<stream::StreamRef>,
        decide: F,
    ) -> Handle<'_, A, F>
    where
        A: aggregate::Aggregate,
        F: FnMut(&A) -> Result<Vec<A::Event>, R> + Send,
    {
        Handle::new(Box::new(self), stream.into(), decide)
    }
}

impl<'u> unit_of_work::UnitOfWork<'u> {
    /// Handles a command on one stream inside the transaction. See [`store::Store::handle`].
    ///
    /// The aggregate is loaded in the transaction, as [`unit_of_work::UnitOfWork::load`] does, so the command
    /// sees the transaction's own appends, and takes no other connection. With
    /// [`Handle::snapshots`], the load saves no snapshot; the append writes it. A conflict leaves the unit of
    /// work usable; an error that aborts the transaction, or a command dropped before it completes, fails it,
    /// as for [`unit_of_work::UnitOfWork::append`].
    pub fn handle<A, F, R>(
        &mut self,
        stream: impl Into<stream::StreamRef>,
        decide: F,
    ) -> Handle<'_, A, F>
    where
        A: aggregate::Aggregate,
        F: FnMut(&A) -> Result<Vec<A::Event>, R> + Send,
    {
        Handle::new(Box::new(self), stream.into(), decide)
    }
}

impl<'u> unit_of_work::WrappedUnitOfWork<'u> {
    /// Handles a command on one stream inside the caller's transaction. See
    /// [`unit_of_work::UnitOfWork::handle`].
    pub fn handle<A, F, R>(
        &mut self,
        stream: impl Into<stream::StreamRef>,
        decide: F,
    ) -> Handle<'_, A, F>
    where
        A: aggregate::Aggregate,
        F: FnMut(&A) -> Result<Vec<A::Event>, R> + Send,
    {
        Handle::new(Box::new(self), stream.into(), decide)
    }
}

/// A command on one stream, run when awaited. Built by [`store::Store::handle`],
/// [`unit_of_work::UnitOfWork::handle`] and [`unit_of_work::WrappedUnitOfWork::handle`].
#[must_use = "a command does nothing until it is awaited"]
pub struct Handle<'a, A: aggregate::Aggregate, F> {
    target: Box<dyn Target<A::Event> + 'a>,
    stream: stream::StreamRef,
    decide: F,
    loader: Loader<A>,
    commit_id: Option<commit::CommitId>,
    metadata: metadata::Metadata,
    retry: RetryPolicy,
}

impl<'a, A: aggregate::Aggregate, F> Handle<'a, A, F> {
    /// Appends under this commit id, on every attempt, so the command can be run again after an unknown
    /// outcome. See [Running a command again](crate::command#running-a-command-again).
    pub fn commit_id(mut self, commit_id: commit::CommitId) -> Self {
        self.commit_id = Some(commit_id);
        self
    }

    /// The metadata of the command's commit. See [`append::Append::metadata`].
    pub fn metadata(mut self, metadata: metadata::Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// How often the command runs again after a version conflict. [`RetryPolicy::default`] otherwise.
    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Loads the aggregate from its snapshot ([`store::Store::load_snapshotted`]). With
    /// [`aggregate::SnapshotPolicy::EveryN`], the append also writes a snapshot of the state after the
    /// command's events when the stored one is that many versions behind ([`append::Append::snapshot_after`]).
    pub fn snapshots(mut self) -> Self
    where
        A: aggregate::Snapshotted,
    {
        self.loader = Loader {
            load: load::snapshotted::<A>,
            snapshot_after: snapshot_after::<A>,
        };
        self
    }
}

impl<'a, A, F, R> IntoFuture for Handle<'a, A, F>
where
    A: aggregate::Aggregate,
    F: FnMut(&A) -> Result<Vec<A::Event>, R> + Send + 'a,
    R: Send + 'a,
{
    type Output = Result<Handled<A::Event>, HandleError<R>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

impl<A: aggregate::Aggregate, F> fmt::Debug for Handle<'_, A, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("stream", &self.stream)
            .field("commit_id", &self.commit_id)
            .field("metadata", &self.metadata)
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}

/// What a handled command did.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Handled<E> {
    /// `decide` returned events, and they are in the stream.
    Committed {
        /// The append. [`append::Outcome::Deduplicated`] when a run with the same commit id had appended
        /// them; `result` and `events` are then that commit's.
        result: append::AppendResult,
        /// The command's events, in version order.
        events: Vec<E>,
    },
    /// `decide` returned no events, so nothing was appended.
    Unchanged {
        /// The stream's version `decide` saw; `None` when the stream does not exist.
        version: Option<version::Version>,
    },
}

impl<E> Handled<E> {
    /// The stream's version after the command; `None` when the stream does not exist.
    pub fn version(&self) -> Option<version::Version> {
        match self {
            Self::Committed { result, .. } => Some(result.last_version()),
            Self::Unchanged { version } => *version,
        }
    }
}

/// How often a command runs again after a version conflict. It runs again at once: a conflict means another
/// append to the stream committed, so loading the aggregate again finds a newer version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// Attempts in total, the first included. When the last one conflicts too, the command fails with
    /// [`HandleError::Conflict`].
    pub max_attempts: NonZeroU32,
}

impl RetryPolicy {
    /// A policy with this number of attempts.
    pub fn new(max_attempts: NonZeroU32) -> Self {
        Self { max_attempts }
    }
}

impl Default for RetryPolicy {
    /// 5 attempts.
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
        }
    }
}

/// A command failed. Nothing of it was appended, except when the error is an [`HandleError::Append`] whose
/// database error has an unknown outcome.
#[derive(Debug)]
#[non_exhaustive]
pub enum HandleError<R> {
    /// `decide` rejected the command with this error.
    Rejected(R),
    /// Each attempt conflicted with another append to the stream.
    Conflict {
        /// The stream.
        stream_id: stream::StreamId,
        /// The attempts made, [`RetryPolicy::max_attempts`].
        attempts: NonZeroU32,
        /// The last attempt's [`append::AppendError::Conflict`].
        source: append::AppendError,
    },
    /// The aggregate could not be loaded, or a deduplicated commit's events could not be read.
    Load(load::LoadError),
    /// The events could not be appended.
    Append(append::AppendError),
}

impl<R> fmt::Display for HandleError<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(_) => f.write_str("the command was rejected"),
            Self::Conflict {
                stream_id,
                attempts,
                ..
            } => write!(
                f,
                "stream {stream_id} changed during each of {attempts} attempts to handle the command"
            ),
            Self::Load(_) => f.write_str("could not load the aggregate"),
            Self::Append(_) => f.write_str("could not append the command's events"),
        }
    }
}

impl<R: error::Error + 'static> error::Error for HandleError<R> {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Rejected(source) => Some(source),
            Self::Conflict { source, .. } | Self::Append(source) => Some(source),
            Self::Load(source) => Some(source),
        }
    }
}

/// Attempts of [`RetryPolicy::default`]: each conflict means another command on the stream committed in
/// between, so five cover a burst of five commands on one stream.
const DEFAULT_MAX_ATTEMPTS: NonZeroU32 = match NonZeroU32::new(5) {
    Some(attempts) => attempts,
    None => NonZeroU32::MIN,
};

/// Where a command reads and appends: the store, or a unit of work's transaction.
trait Target<E: event::Event>: Send {
    fn store(&self) -> &store::Store;

    /// Whether the unit of work holds one of the store's pooled connections.
    fn lease(&self) -> append::PoolLease;

    /// Where the command reads, and the unit of work's state to restore once a read ends without aborting
    /// the transaction.
    fn reading(&mut self) -> (read::On<'_>, unit_of_work::FailedUntilRestored<'_>);

    fn append_events<'b>(
        &'b mut self,
        stream: stream::StreamRef,
        expected: version::ExpectedVersion,
        events: &'b [E],
    ) -> append::Append<'b, E>;
}

impl<E: event::Event> Target<E> for &store::Store {
    fn store(&self) -> &store::Store {
        self
    }

    fn lease(&self) -> append::PoolLease {
        append::PoolLease::Unknown
    }

    fn reading(&mut self) -> (read::On<'_>, unit_of_work::FailedUntilRestored<'_>) {
        (
            read::On::Pool,
            unit_of_work::FailedUntilRestored::mark(None),
        )
    }

    fn append_events<'b>(
        &'b mut self,
        stream: stream::StreamRef,
        expected: version::ExpectedVersion,
        events: &'b [E],
    ) -> append::Append<'b, E> {
        store::Store::append(self, stream, expected, events)
    }
}

impl<E: event::Event> Target<E> for &mut unit_of_work::UnitOfWork<'_> {
    fn store(&self) -> &store::Store {
        unit_of_work::UnitOfWork::store(self)
    }

    fn lease(&self) -> append::PoolLease {
        unit_of_work::UnitOfWork::lease(self)
    }

    fn reading(&mut self) -> (read::On<'_>, unit_of_work::FailedUntilRestored<'_>) {
        unit_of_work::UnitOfWork::reading(self)
    }

    fn append_events<'b>(
        &'b mut self,
        stream: stream::StreamRef,
        expected: version::ExpectedVersion,
        events: &'b [E],
    ) -> append::Append<'b, E> {
        unit_of_work::UnitOfWork::append(self, stream, expected, events)
    }
}

impl<E: event::Event> Target<E> for &mut unit_of_work::WrappedUnitOfWork<'_> {
    fn store(&self) -> &store::Store {
        unit_of_work::WrappedUnitOfWork::store(self)
    }

    fn lease(&self) -> append::PoolLease {
        unit_of_work::WrappedUnitOfWork::lease(self)
    }

    fn reading(&mut self) -> (read::On<'_>, unit_of_work::FailedUntilRestored<'_>) {
        unit_of_work::WrappedUnitOfWork::reading(self)
    }

    fn append_events<'b>(
        &'b mut self,
        stream: stream::StreamRef,
        expected: version::ExpectedVersion,
        events: &'b [E],
    ) -> append::Append<'b, E> {
        unit_of_work::WrappedUnitOfWork::append(self, stream, expected, events)
    }
}

/// How a command loads its aggregate and whether its append writes a snapshot.
struct Loader<A: aggregate::Aggregate> {
    load: load::LoadFn<A>,
    snapshot_after: SnapshotAfterFn<A>,
}

type CommandAppend<'b, A> = append::Append<'b, <A as aggregate::Aggregate>::Event>;

type SnapshotAfterFn<A> = for<'b> fn(CommandAppend<'b, A>, &'b A) -> CommandAppend<'b, A>;

fn no_snapshot<'b, A: aggregate::Aggregate>(
    append: CommandAppend<'b, A>,
    _state: &'b A,
) -> CommandAppend<'b, A> {
    append
}

/// Only [`aggregate::SnapshotPolicy::EveryN`]: `snapshot_after` writes a `Manual` aggregate's snapshot on
/// every append, which the application did not ask for.
fn snapshot_after<'b, A: aggregate::Snapshotted>(
    append: CommandAppend<'b, A>,
    state: &'b A,
) -> CommandAppend<'b, A> {
    match A::policy() {
        aggregate::SnapshotPolicy::EveryN(_) => append.snapshot_after(state),
        _ => append,
    }
}

impl<'a, A: aggregate::Aggregate, F> Handle<'a, A, F> {
    fn new(target: Box<dyn Target<A::Event> + 'a>, stream: stream::StreamRef, decide: F) -> Self {
        Self {
            target,
            stream,
            decide,
            loader: Loader {
                load: load::replayed::<A>,
                snapshot_after: no_snapshot::<A>,
            },
            commit_id: None,
            metadata: metadata::Metadata::default(),
            retry: RetryPolicy::default(),
        }
    }

    async fn run<R>(self) -> Result<Handled<A::Event>, HandleError<R>>
    where
        F: FnMut(&A) -> Result<Vec<A::Event>, R>,
    {
        let Self {
            mut target,
            stream,
            mut decide,
            loader,
            commit_id,
            metadata,
            retry,
        } = self;
        let store = target.store().clone();
        let mut attempts = NonZeroU32::MIN;

        loop {
            load::register::<A::Event>(&store, target.lease())
                .await
                .map_err(HandleError::Load)?;
            let (on, failed) = target.reading();
            let loaded = (loader.load)(&store, on, stream.id).await;
            if !loaded
                .as_ref()
                .is_err_and(load::LoadError::aborts_transaction)
            {
                failed.restore();
            }
            let loaded = loaded.map_err(HandleError::Load)?;
            // Commit ids increase within a stream: an id at or below the stream's last one was appended by an
            // earlier run, or never will be.
            if let Some(commit_id) = commit_id
                && loaded.commit_id().is_some_and(|last| last >= commit_id)
            {
                return stored(&mut *target, &store, stream.id, commit_id).await;
            }

            let events = decide(loaded.state()).map_err(HandleError::Rejected)?;
            if events.is_empty() {
                return Ok(Handled::Unchanged {
                    version: loaded.version(),
                });
            }

            let expected = loaded.expected();
            let mut state = loaded.into_state();
            for event in &events {
                aggregate::Aggregate::apply(&mut state, event);
            }
            let mut append = target
                .append_events(stream.clone(), expected, &events)
                .metadata(metadata.clone());
            if let Some(commit_id) = commit_id {
                append = append.commit_id(commit_id);
            }

            match (loader.snapshot_after)(append, &state).await {
                // Another run with the same commit id appended first; its events may differ from these.
                Ok(result) if result.outcome == append::Outcome::Deduplicated => {
                    return stored(&mut *target, &store, result.stream_id, result.commit_id).await;
                }
                Ok(result) => return Ok(Handled::Committed { result, events }),
                Err(source @ append::AppendError::Conflict { .. }) => {
                    match attempts.checked_add(1) {
                        Some(next) if next <= retry.max_attempts => attempts = next,
                        _ => {
                            return Err(HandleError::Conflict {
                                stream_id: stream.id,
                                attempts,
                                source,
                            });
                        }
                    }
                }
                Err(error) => return Err(HandleError::Append(error)),
            }
        }
    }
}

/// The stream's commit `commit_id`, with its events, read where the command reads.
async fn stored<E: event::Event, R>(
    target: &mut dyn Target<E>,
    store: &store::Store,
    stream_id: stream::StreamId,
    commit_id: commit::CommitId,
) -> Result<Handled<E>, HandleError<R>> {
    // Before the read marks the unit of work failed: a category reload runs on the pool, outside the
    // transaction.
    let category = store
        .category(E::CATEGORY)
        .await
        .map_err(|error| HandleError::Append(error.into()))?;
    let (on, failed) = target.reading();

    let handled = read_stored(store, on, &category, stream_id, commit_id).await;
    if !handled.as_ref().is_err_and(HandleError::aborts_transaction) {
        failed.restore();
    }

    handled
}

/// The stream's commit `commit_id`, with its events, as [`append::Outcome::Deduplicated`]. Fails with
/// [`append::AppendError::CommitIdOutOfOrder`] when the stream holds no such commit.
async fn read_stored<E: event::Event, R>(
    store: &store::Store,
    mut on: read::On<'_>,
    category: &catalog::Category,
    stream_id: stream::StreamId,
    commit_id: commit::CommitId,
) -> Result<Handled<E>, HandleError<R>> {
    let row = store
        .inner
        .sql
        .append
        .stored_commit
        .bind(statement::stored_commit::Params {
            stream_id: stream_id.as_uuid(),
            category_id: category.id.get(),
            commit_id: commit_id.as_uuid(),
        })
        .fetch_optional(&mut *on.acquire(store).await.map_err(database)?)
        .await
        .map_err(database)?;
    let Some(row) = row else {
        return Err(HandleError::Append(
            append::AppendError::CommitIdOutOfOrder {
                stream_id,
                commit_id,
            },
        ));
    };

    let corrupt = |reason| {
        HandleError::Load(load::LoadError::Read(read::ReadError::Corrupt {
            stream_id,
            reason,
        }))
    };
    let event_count =
        usize::try_from(row.event_count).map_err(|_| corrupt("negative event_count"))?;
    let first = row.last_version - i64::from(row.event_count) + 1;
    let (Some(first), Some(last)) = (
        append::to_version(first),
        append::to_version(row.last_version),
    ) else {
        return Err(corrupt("a commit's versions are not positive"));
    };
    let events = read::events::<E>(store.clone(), on, stream_id, first, event::OnUnknown::Fail)
        .take(event_count)
        .map_ok(|event| event.event)
        .try_collect::<Vec<_>>()
        .await
        .map_err(|error| HandleError::Load(error.into()))?;

    Ok(Handled::Committed {
        result: append::AppendResult {
            stream_id,
            commit_id,
            versions: first..=last,
            outcome: append::Outcome::Deduplicated,
        },
        events,
    })
}

impl<R> HandleError<R> {
    /// Whether the error may have left the surrounding transaction aborted.
    fn aborts_transaction(&self) -> bool {
        match self {
            Self::Load(error) => error.aborts_transaction(),
            Self::Append(append::AppendError::Database(_)) => true,
            _ => false,
        }
    }
}

fn database<R>(error: sqlx::Error) -> HandleError<R> {
    HandleError::Append(crate::error::DbError::from(error).into())
}

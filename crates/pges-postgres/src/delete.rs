//! Deleting a stream and its events, for personal data that cannot be crypto-shredded.

use std::{any::TypeId, marker::PhantomData};

use sqlx::{Connection, PgConnection};

use pges_core::{category, event, frame, metadata, stream, version};

use crate::{
    ambient, append, append::prepare::EventBatch as _, catalog, error, error::DbResult as _,
    sql::statement, store, unit_of_work,
};

impl store::Store {
    /// Deletes a stream of `E`'s category, if its version is still `expected`: a [`version::Version`], or
    /// [`DeleteExpected::Any`].
    ///
    /// In one READ COMMITTED transaction it appends a `$stream-deleted` system event to the stream, marks the
    /// stream deleted, and deletes the stream's other commits, its snapshot and its string key. Subscribers
    /// see the system event as `SystemEvent::StreamDeleted` once it is sequenced, so projections can purge
    /// what they hold for the stream; the deleted commits are never delivered. Afterwards appends fail with
    /// [`append::AppendError::StreamDeleted`], and reads and loads with
    /// [`crate::read::ReadError::StreamDeleted`]. The stream's id stays taken.
    ///
    /// Prefer crypto-shredding for personal data: deleting a key also covers replicas and backups, which this
    /// does not. Returns the `$stream-deleted` commit. Its metadata is the [`ambient::scope`]'s, with the
    /// current span's trace under the `otel` feature.
    ///
    /// Fails with [`DeleteStreamError::NotFound`] for a stream that does not exist and
    /// [`DeleteStreamError::Conflict`] when its version is not `expected`.
    /// Archived streams cannot be deleted ([`DeleteStreamError::StreamArchived`]). A lost connection is not
    /// retried: the error is a [`DeleteStreamError::Database`] whose
    /// [`is_retryable`](error::DbError::is_retryable) is true, and the stream is either deleted or not.
    pub async fn delete_stream<E: event::Event>(
        &self,
        stream_id: stream::StreamId,
        expected: impl Into<DeleteExpected>,
    ) -> Result<append::AppendResult, DeleteStreamError> {
        let expected = expected.into();
        let mut prepared =
            prepare::<E>(self, append::PoolLease::Unknown, stream_id, expected).await?;

        let mut conn = self.inner.pool.acquire().await.db()?;
        delete_in_own_transaction(self, &mut conn, stream_id, expected, &mut prepared).await
    }
}

/// Deletes a stream on a unit of work's connection: in its transaction, or in one of its own on a
/// connection outside a transaction. The unit of work counts as failed until the deletion ends without
/// aborting the transaction, as for an append.
pub(crate) async fn delete_in_unit_of_work<E: event::Event>(
    store: &store::Store,
    conn: &mut PgConnection,
    state: &mut unit_of_work::State,
    lease: append::PoolLease,
    stream_id: stream::StreamId,
    expected: DeleteExpected,
) -> Result<append::AppendResult, DeleteStreamError> {
    if *state == unit_of_work::State::Ended {
        return Err(DeleteStreamError::TransactionEnded);
    }
    let mut prepared = prepare::<E>(store, lease, stream_id, expected).await?;

    // A deletion dropped while a statement runs leaves that statement's error, if it raises one, unread on
    // the connection, and one dropped between statements leaves the stream partly deleted.
    let state = unit_of_work::FailedUntilRestored::mark(Some(state));
    let result = if conn.is_in_transaction() {
        match read_committed(store, conn).await {
            Ok(()) => delete_in(store, conn, stream_id, expected, &mut prepared).await,
            Err(error) => Err(error),
        }
    } else {
        delete_in_own_transaction(store, conn, stream_id, expected, &mut prepared).await
    };
    if !result
        .as_ref()
        .is_err_and(DeleteStreamError::aborts_transaction)
    {
        state.restore();
    }

    result
}

/// Registers the `$stream-deleted` type in `E`'s category, as a deletion would.
pub(crate) async fn register_tombstone<E: event::Event>(
    store: &store::Store,
) -> Result<(), store::RegisterError> {
    let tombstone = Tombstone::<E>(PhantomData);
    store
        .ensure_registered(tombstone.type_key(), E::CATEGORY, tombstone.types())
        .await?;

    Ok(())
}

/// The version [`store::Store::delete_stream`] expects the stream at. A stream that does not exist cannot be
/// deleted, so unlike [`version::ExpectedVersion`] there is no `NoStream`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DeleteExpected {
    /// Whatever its version.
    Any,
    /// Exactly this version.
    Exact(version::Version),
}

impl DeleteExpected {
    fn to_expected_version(self) -> version::ExpectedVersion {
        match self {
            Self::Any => version::ExpectedVersion::Any,
            Self::Exact(version) => version::ExpectedVersion::Exact(version),
        }
    }
}

impl From<version::Version> for DeleteExpected {
    fn from(version: version::Version) -> Self {
        Self::Exact(version)
    }
}

/// A stream could not be deleted. Nothing was changed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DeleteStreamError {
    /// The stream does not exist.
    #[error("stream {0} does not exist")]
    NotFound(stream::StreamId),
    /// The stream's version is not the expected one.
    #[error("stream {stream_id} is at version {actual:?}, not {expected:?}")]
    Conflict {
        /// The stream.
        stream_id: stream::StreamId,
        /// What the caller expected.
        expected: DeleteExpected,
        /// The stream's version.
        actual: Option<version::Version>,
    },
    /// The stream belongs to another category than the events'.
    #[error("stream {stream_id} belongs to category {stream_category}, not {event_category}")]
    CategoryMismatch {
        /// The stream.
        stream_id: stream::StreamId,
        /// The stream's category.
        stream_category: category::CategoryName,
        /// The events' category.
        event_category: category::CategoryName,
    },
    /// The stream was already deleted.
    #[error("stream {0} was already deleted")]
    StreamDeleted(stream::StreamId),
    /// The stream is archived.
    #[error("stream {0} is archived")]
    StreamArchived(stream::StreamId),
    /// The events' category is not registered in the store.
    #[error("category {0} is not registered in the store")]
    UnknownCategory(category::CategoryName),
    /// A unit of work's transaction ended before the deletion: a savepoint begin on its connection failed or
    /// was dropped (see [`unit_of_work::UnitOfWork`]).
    #[error("the unit of work's transaction has ended")]
    TransactionEnded,
    /// The unit of work's transaction is not at READ COMMITTED. At REPEATABLE READ or SERIALIZABLE the
    /// deletion could miss a snapshot saved while it waited for the stream, so it refuses. Nothing was
    /// written.
    #[error("delete_stream in a unit of work needs a READ COMMITTED transaction")]
    IsolationLevel,
    /// The `$stream-deleted` commit could not be written for another reason, such as a commit id outside
    /// the clock skew tolerance.
    #[error("the $stream-deleted commit could not be written")]
    Write(#[source] append::AppendError),
    /// A database error.
    #[error(transparent)]
    Database(#[from] error::DbError),
}

impl DeleteStreamError {
    fn from_append(error: append::AppendError, expected: DeleteExpected) -> Self {
        match error {
            append::AppendError::Conflict {
                stream_id, actual, ..
            } => Self::Conflict {
                stream_id,
                expected,
                actual,
            },
            append::AppendError::CategoryMismatch {
                stream_id,
                stream_category,
                event_category,
            } => Self::CategoryMismatch {
                stream_id,
                stream_category,
                event_category,
            },
            append::AppendError::StreamDeleted(stream_id) => Self::StreamDeleted(stream_id),
            append::AppendError::StreamArchived(stream_id) => Self::StreamArchived(stream_id),
            append::AppendError::UnknownCategory(name) => Self::UnknownCategory(name),
            append::AppendError::Database(error) => Self::Database(error),
            append::AppendError::TransactionEnded => Self::TransactionEnded,
            other => Self::Write(other),
        }
    }

    /// Whether the error left the surrounding transaction aborted or the stream partly deleted.
    fn aborts_transaction(&self) -> bool {
        match self {
            Self::Database(_) => true,
            Self::Write(error) => error.aborts_transaction(),
            _ => false,
        }
    }
}

/// `transaction_isolation` at READ COMMITTED.
const READ_COMMITTED: &str = "read committed";

/// The `$stream-deleted` event's data.
const TOMBSTONE_DATA: &[u8] = b"{}";

/// The one event a deletion appends, in `E`'s category. Its type key differs per category, so the catalog
/// registers the type name in each.
struct Tombstone<E>(PhantomData<fn() -> E>);

impl<E: event::Event> append::prepare::EventBatch for Tombstone<E> {
    fn type_key(&self) -> TypeId {
        TypeId::of::<Tombstone<E>>()
    }

    fn category(&self) -> category::CategoryName {
        E::CATEGORY
    }

    fn types(&self) -> &'static [&'static str] {
        &[event::STREAM_DELETED]
    }

    fn len(&self) -> usize {
        1
    }

    fn encode(
        &self,
        types: &catalog::TypeTable,
        metadata: &metadata::Metadata,
        format: frame::Format,
    ) -> Result<Vec<u8>, append::AppendError> {
        let Some(type_id) = types.id(event::STREAM_DELETED) else {
            return Err(append::AppendError::UnknownCategory(E::CATEGORY));
        };

        frame::encode(
            format,
            metadata,
            &[frame::FrameEvent::new(
                type_id,
                event::SchemaVersion::FIRST,
                TOMBSTONE_DATA,
            )],
        )
        .map_err(|source| {
            append::AppendError::Encode(event::CodecError::Encode {
                type_name: event::STREAM_DELETED,
                source: source.into(),
            })
        })
    }
}

/// Resolves the ambient metadata and prepares the `$stream-deleted` commit, registering its type if needed.
async fn prepare<E: event::Event>(
    store: &store::Store,
    lease: append::PoolLease,
    stream_id: stream::StreamId,
    expected: DeleteExpected,
) -> Result<append::prepare::Prepared, DeleteStreamError> {
    let metadata = ambient::resolve(metadata::Metadata::default());

    append::prepare::prepare(
        store,
        lease,
        &Tombstone::<E>(PhantomData),
        stream_id.into(),
        expected.to_expected_version(),
        &metadata,
        None,
    )
    .await
    .map_err(|error| DeleteStreamError::from_append(error, expected))
}

/// Fails with [`DeleteStreamError::IsolationLevel`] unless the transaction on `conn` is at READ COMMITTED
/// (`delete/begin.sql` says why).
async fn read_committed(
    store: &store::Store,
    conn: &mut PgConnection,
) -> Result<(), DeleteStreamError> {
    let isolation = store
        .inner
        .sql
        .delete
        .isolation
        .bind(statement::transaction_isolation::Params {})
        .fetch_one(&mut *conn)
        .await
        .db()?
        .isolation;
    if isolation != READ_COMMITTED {
        return Err(DeleteStreamError::IsolationLevel);
    }

    Ok(())
}

/// Deletes in a transaction of its own on `conn`, which is outside a transaction.
async fn delete_in_own_transaction(
    store: &store::Store,
    conn: &mut PgConnection,
    stream_id: stream::StreamId,
    expected: DeleteExpected,
    prepared: &mut append::prepare::Prepared,
) -> Result<append::AppendResult, DeleteStreamError> {
    let mut tx = conn.begin_with(statement::BEGIN_DELETE.sql()).await.db()?;
    let result = delete_in(store, &mut tx, stream_id, expected, prepared).await;

    match result {
        Ok(result) => {
            tx.commit().await.db()?;
            Ok(result)
        }
        Err(error) => {
            let _rolled_back = tx.rollback().await;
            Err(error)
        }
    }
}

/// Locks the stream, appends the tombstone, marks the stream deleted and deletes its data.
async fn delete_in(
    store: &store::Store,
    conn: &mut PgConnection,
    stream_id: stream::StreamId,
    expected: DeleteExpected,
    prepared: &mut append::prepare::Prepared,
) -> Result<append::AppendResult, DeleteStreamError> {
    // Locked first, so an `Any` expectation cannot create the stream.
    let locked = store
        .inner
        .sql
        .append
        .lock_stream
        .bind(statement::lock_stream::Params {
            stream_id: stream_id.as_uuid(),
        })
        .fetch_optional(&mut *conn)
        .await
        .db()?;
    if locked.is_none() {
        return Err(DeleteStreamError::NotFound(stream_id));
    }

    let result = append::single::append_in_transaction(store, conn, prepared, None)
        .await
        .map_err(|error| {
            append::classify::no_partition(error, store, std::slice::from_ref(prepared))
        })
        .map_err(|error| DeleteStreamError::from_append(error, expected))?;
    let first_commit_id = store
        .inner
        .sql
        .delete
        .mark_deleted
        .bind(statement::mark_deleted::Params {
            stream_id: stream_id.as_uuid(),
        })
        .fetch_one(&mut *conn)
        .await
        .db()?
        .first_commit_id;
    store
        .inner
        .sql
        .delete
        .commits
        .bind(statement::delete_commits::Params {
            stream_id: stream_id.as_uuid(),
            category_id: prepared.category_id().get(),
            first_commit_id,
            deleted_commit_id: result.commit_id.as_uuid(),
        })
        .execute(&mut *conn)
        .await
        .db()?;
    store
        .inner
        .sql
        .delete
        .snapshot
        .bind(statement::delete_snapshot::Params {
            stream_id: stream_id.as_uuid(),
        })
        .execute(&mut *conn)
        .await
        .db()?;

    Ok(result)
}

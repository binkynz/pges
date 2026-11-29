//! Loading aggregates, with or without snapshots.

use std::{
    any::TypeId, cmp::Ordering, collections::VecDeque, num::NonZeroU16, ops::RangeInclusive,
};

use futures_util::future::BoxFuture;
use uuid::Uuid;

use pges_core::{aggregate, category, commit, event, stream, version};

use crate::{append, catalog, error, error::DbResult as _, read, sql::statement, store};

impl store::Store {
    /// Rebuilds an aggregate by replaying its stream from the start, up to its version when the load began.
    ///
    /// A stream that does not exist loads as `A::default()` with no version. An event this code does not
    /// know fails the load: the state would otherwise be wrong.
    pub async fn load<A: aggregate::Aggregate>(
        &self,
        stream_id: stream::StreamId,
    ) -> Result<Loaded<A>, LoadError> {
        load_replayed(self, read::On::Pool, stream_id).await
    }

    /// Loads an aggregate from its snapshot, then replays the events after it.
    ///
    /// A snapshot of a lower [`aggregate::Snapshotted::SNAPSHOT_VERSION`] goes through
    /// [`aggregate::Snapshotted::upcast_snapshot`]. One it does not upcast, or of a higher state version, is
    /// ignored and the aggregate is rebuilt from the start. With [`aggregate::SnapshotPolicy::EveryN`], a load
    /// that replayed at least `n` events, or started from an upcast snapshot, saves a new snapshot.
    ///
    /// A stream that retention truncated loads from its snapshot, also one saved while the load runs. When
    /// retention truncates the stream above where the replay started, during the load, the load starts again
    /// from the snapshot that truncation relied on. When its snapshot is of another state version and not
    /// upcast, it fails with [`LoadError::SnapshotStateVersion`]. It fails with
    /// [`read::ReadError::Truncated`] when the stored snapshot is behind the floor, or when the stream was
    /// truncated during each of several attempts in a row. A stream deleted during the load fails with
    /// [`read::ReadError::StreamDeleted`].
    pub async fn load_snapshotted<A: aggregate::Snapshotted>(
        &self,
        stream_id: stream::StreamId,
    ) -> Result<Loaded<A>, LoadError> {
        load_snapshotted(self, read::On::Pool, stream_id).await
    }

    /// Saves a snapshot of a loaded aggregate, unless the stored one is as new. Does nothing for a stream
    /// that does not exist or was deleted, also when it was deleted after the load.
    ///
    /// A stored snapshot of a lower [`aggregate::Snapshotted::SNAPSHOT_VERSION`] is replaced when this one is
    /// at its version or newer; one of a higher state version is never replaced, so code that still has an
    /// older state shape cannot overwrite a newer one. The stored version never goes down.
    ///
    /// A [`Loaded`] cannot be changed after the load, so the snapshot always matches the version and commit
    /// it is stored under.
    pub async fn save_snapshot<A: aggregate::Snapshotted>(
        &self,
        loaded: &Loaded<A>,
    ) -> Result<(), SnapshotError> {
        let (Some(version), Some(commit_id)) = (loaded.version, loaded.commit_id) else {
            return Ok(());
        };

        let state =
            serde_json::to_vec(&loaded.state).map_err(|e| SnapshotError::Encode(e.into()))?;
        let category = self
            .category(<A::Event as event::Event>::CATEGORY)
            .await
            .map_err(|error| match error {
                store::RegisterError::UnknownCategory(name) => SnapshotError::UnknownCategory(name),
                store::RegisterError::Database(error) => SnapshotError::Database(error),
            })?;

        // Locks the stream's row, so a deletion since the load stores nothing (snapshot/live_stream.sql).
        // Unprepared: a prepared statement per partition of streams would crowd the statement cache.
        self.inner
            .sql
            .snapshot
            .save(loaded.stream_id.as_uuid())
            .bind(statement::snapshot_upsert::Params {
                version: append::to_i64(version),
                stream_id: loaded.stream_id.as_uuid(),
                commit_id: commit_id.as_uuid(),
                category_id: category.id.get(),
                state_version: i32::from(A::SNAPSHOT_VERSION.get()),
                format: SNAPSHOT_FORMAT_JSON,
                state: &state,
                min_distance: 1,
            })
            .unprepared()
            .execute(&self.inner.pool)
            .await
            .map_err(|e| SnapshotError::Database(e.into()))?;

        Ok(())
    }
}

/// An aggregate rebuilt from its stream.
///
/// Read-only: the state is always the one at [`Loaded::version`]. Decide on [`Loaded::state`], or take it
/// with [`Loaded::into_state`].
#[derive(Debug, Clone)]
pub struct Loaded<A> {
    state: A,
    version: Option<version::Version>,
    stream_id: stream::StreamId,
    commit_id: Option<commit::CommitId>,
    replayed: u64,
}

impl<A> Loaded<A> {
    /// The state after the last event.
    pub fn state(&self) -> &A {
        &self.state
    }

    /// The state after the last event, consuming the load.
    pub fn into_state(self) -> A {
        self.state
    }

    /// The version of the last event applied; `None` when the stream does not exist.
    pub fn version(&self) -> Option<version::Version> {
        self.version
    }

    /// What to expect when appending the result of a decision on this state: `NoStream` for a stream that
    /// does not exist, otherwise `Exact(version)`.
    pub fn expected(&self) -> version::ExpectedVersion {
        match self.version {
            Some(version) => version::ExpectedVersion::Exact(version),
            None => version::ExpectedVersion::NoStream,
        }
    }

    /// The stream the aggregate was loaded from.
    pub fn stream_id(&self) -> stream::StreamId {
        self.stream_id
    }

    /// The commit holding [`Loaded::version`].
    pub fn commit_id(&self) -> Option<commit::CommitId> {
        self.commit_id
    }

    fn new(stream_id: stream::StreamId) -> Self
    where
        A: Default,
    {
        Self {
            state: A::default(),
            version: None,
            stream_id,
            commit_id: None,
            replayed: 0,
        }
    }
}

/// An aggregate could not be loaded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LoadError {
    /// The stream's events could not be read.
    #[error(transparent)]
    Read(#[from] read::ReadError),
    /// A snapshot of the current state version, or one being upcast, could not be decoded.
    #[error("could not decode the snapshot of stream {stream_id}")]
    SnapshotDecode {
        /// The stream.
        stream_id: stream::StreamId,
        /// The decoder's error.
        source: event::BoxError,
    },
    /// The snapshot the policy asked for could not be saved.
    #[error(transparent)]
    SnapshotSave(SnapshotError),
    /// The load inside a [`UnitOfWork`](crate::unit_of_work::UnitOfWork) needed to register its event
    /// types, which takes a second connection from the store's pool, but the pool has a single connection
    /// and the unit of work holds it. Call [`store::Store::register`] for the type before beginning, or use a
    /// larger pool.
    #[error(
        "registering the event types of category {0} needs a second pooled connection, and the pool has one"
    )]
    NoSpareConnection(category::CategoryName),
    /// Retention truncated the stream, so it loads only from its snapshot, and the snapshot is of another
    /// state version: a higher one, or a lower one that [`aggregate::Snapshotted::upcast_snapshot`] did not
    /// upcast.
    #[error(
        "stream {stream_id} was truncated and its snapshot has state version {stored}, not {current}"
    )]
    SnapshotStateVersion {
        /// The stream.
        stream_id: stream::StreamId,
        /// The stored snapshot's state version.
        stored: NonZeroU16,
        /// [`aggregate::Snapshotted::SNAPSHOT_VERSION`] of the aggregate loaded.
        current: NonZeroU16,
    },
}

impl LoadError {
    /// Whether the error may have left the surrounding transaction aborted.
    pub(crate) fn aborts_transaction(&self) -> bool {
        matches!(
            self,
            Self::Read(read::ReadError::Database(_))
                | Self::SnapshotSave(SnapshotError::Database(_))
        )
    }
}

/// A database error reading the stream is a [`LoadError::Read`].
impl From<error::DbError> for LoadError {
    fn from(error: error::DbError) -> Self {
        Self::Read(error.into())
    }
}

/// A snapshot could not be saved.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotError {
    /// The state could not be encoded.
    #[error("could not encode the snapshot")]
    Encode(#[source] event::BoxError),
    /// The aggregate's category is not registered in the store.
    #[error("category {0} is not registered in the store")]
    UnknownCategory(category::CategoryName),
    /// A database error.
    #[error(transparent)]
    Database(error::DbError),
}

/// `snapshots.format` for state encoded as JSON.
pub(crate) const SNAPSHOT_FORMAT_JSON: i16 = 1;

/// A load's future. Boxed, so that both kinds of load are one [`LoadFn`].
pub(crate) type Loading<'s, A> = BoxFuture<'s, Result<Loaded<A>, LoadError>>;

/// A kind of load: [`replayed`] or [`snapshotted`].
pub(crate) type LoadFn<A> =
    for<'s> fn(&'s store::Store, read::On<'s>, stream::StreamId) -> Loading<'s, A>;

/// Registers `E` for a load. Inside a unit of work it runs before the load marks the unit of work failed:
/// registration runs on another pooled connection, so its errors leave the transaction as it was. Fails with
/// [`LoadError::NoSpareConnection`] when that connection cannot be had (see
/// [`append::PoolLease::lacks_spare_connection`]).
pub(crate) async fn register<E: event::Event>(
    store: &store::Store,
    lease: append::PoolLease,
) -> Result<(), LoadError> {
    let key = TypeId::of::<E>();
    if lease.lacks_spare_connection(store, key, E::CATEGORY, E::TYPES) {
        return Err(LoadError::NoSpareConnection(E::CATEGORY));
    }

    store
        .ensure_registered(key, E::CATEGORY, E::TYPES)
        .await
        .map_err(|error| LoadError::Read(error.into()))?;

    Ok(())
}

/// [`store::Store::load`], reading on `on`.
pub(crate) fn replayed<'s, A: aggregate::Aggregate>(
    store: &'s store::Store,
    on: read::On<'s>,
    stream_id: stream::StreamId,
) -> Loading<'s, A> {
    Box::pin(load_replayed(store, on, stream_id))
}

/// [`store::Store::load_snapshotted`], reading on `on`. On a connection, it saves no snapshot.
pub(crate) fn snapshotted<'s, A: aggregate::Snapshotted>(
    store: &'s store::Store,
    on: read::On<'s>,
    stream_id: stream::StreamId,
) -> Loading<'s, A> {
    Box::pin(load_snapshotted(store, on, stream_id))
}

async fn load_replayed<A: aggregate::Aggregate>(
    store: &store::Store,
    mut on: read::On<'_>,
    stream_id: stream::StreamId,
) -> Result<Loaded<A>, LoadError> {
    let Some((category, head)) = read::open_stream::<A::Event>(store, &mut on, stream_id).await?
    else {
        return Ok(Loaded::new(stream_id));
    };
    if head.floor_version > 0 {
        return Err(read::truncated(stream_id, head.floor_version).into());
    }

    let start = Replay {
        state: A::default(),
        origin: Origin::FirstVersion,
        from: version::Version::FIRST,
        commits: head.commits(),
        last_version: head.version,
        version: None,
        commit_id: None,
    };

    Ok(replay(store, &mut on, category, stream_id, start).await?)
}

async fn load_snapshotted<A: aggregate::Snapshotted>(
    store: &store::Store,
    mut on: read::On<'_>,
    stream_id: stream::StreamId,
) -> Result<Loaded<A>, LoadError> {
    let mut retries = 0;
    let (loaded, origin) = loop {
        let Some((category, start)) = start::<A>(store, &mut on, stream_id, &mut retries).await?
        else {
            return Ok(Loaded::new(stream_id));
        };
        let origin = start.origin;
        match replay(store, &mut on, category, stream_id, start).await {
            // The start was at or above the floor, so retention raised the floor above it and dropped the
            // versions after the start during the replay. It raises a floor only under a snapshot at or
            // above it, and a stored snapshot's version never goes down: the next start finds that
            // snapshot, or one newer.
            Err(read::ReadError::Truncated { .. }) if retries < RETRIES => retries += 1,
            result => break (result?, origin),
        }
    };

    // A load on a connection, inside a unit of work, saves no snapshot: the save would hold the stream's row
    // lock (snapshot/live_stream.sql) and the snapshot's row until the transaction ends, and a failed save
    // would abort the transaction. The append's snapshot_after writes it in the transaction instead.
    if let read::On::Pool = on
        && let aggregate::SnapshotPolicy::EveryN(n) = A::policy()
        && (loaded.replayed >= u64::from(n.get()) || origin == Origin::UpcastSnapshot)
    {
        store
            .save_snapshot(&loaded)
            .await
            .map_err(LoadError::SnapshotSave)?;
    }

    Ok(loaded)
}

struct Replay<A> {
    state: A,
    origin: Origin,
    from: version::Version,
    commits: RangeInclusive<Uuid>,
    /// The stream's version at the head read, the version of `commits.end()`.
    last_version: i64,
    version: Option<version::Version>,
    commit_id: Option<commit::CommitId>,
}

/// Where a replay starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    FirstVersion,
    Snapshot,
    /// A snapshot of a lower state version, through `Snapshotted::upcast_snapshot`.
    UpcastSnapshot,
}

/// How often `load_snapshotted` starts again: reads the head again for a snapshot saved after its head read,
/// or the head and the snapshot again after retention truncated the stream above where its replay started.
/// Each retry needs another snapshot saved, or another truncation of the stream, during the attempt before.
const RETRIES: u32 = 8;

/// The stream's snapshot as a load at `head` finds it.
enum StoredSnapshot<A> {
    /// The load starts from it.
    Usable(Replay<A>),
    /// Above the head's version: saved after the head was read.
    AheadOfHead,
    /// None, or one of another format or category, or behind the stream's retention floor.
    Unusable,
    /// Of another state version, and not upcast.
    OtherStateVersion(NonZeroU16),
}

/// Reads the stream's head and its snapshot, and where the replay starts: from the snapshot when it is usable,
/// otherwise from the stream's first version. `None` if the stream does not exist. Fails as truncated when the
/// stream is truncated and its snapshot is not usable.
async fn start<A: aggregate::Snapshotted>(
    store: &store::Store,
    on: &mut read::On<'_>,
    stream_id: stream::StreamId,
    retries: &mut u32,
) -> Result<Option<(catalog::Category, Replay<A>)>, LoadError> {
    loop {
        let Some((category, head)) = read::open_stream::<A::Event>(store, on, stream_id).await?
        else {
            return Ok(None);
        };

        match read_snapshot::<A>(store, on, stream_id, &category, &head).await? {
            StoredSnapshot::Usable(start) => return Ok(Some((category, start))),
            // Saved after the head was read. Its version is committed, so the head read again is at or above
            // it. Ignoring it would replay from the start, which retention may have truncated because this
            // snapshot covers it.
            StoredSnapshot::AheadOfHead if *retries < RETRIES => *retries += 1,
            StoredSnapshot::OtherStateVersion(stored) if head.floor_version > 0 => {
                return match read::open_stream::<A::Event>(store, on, stream_id).await? {
                    Some(_) => Err(LoadError::SnapshotStateVersion {
                        stream_id,
                        stored,
                        current: A::SNAPSHOT_VERSION,
                    }),
                    None => Ok(None),
                };
            }
            // delete_stream deletes the snapshot in the transaction that marks the stream deleted: a deletion
            // committed after the head read leaves none. The head read again fails with StreamDeleted then.
            StoredSnapshot::AheadOfHead | StoredSnapshot::Unusable if head.floor_version > 0 => {
                return match read::open_stream::<A::Event>(store, on, stream_id).await? {
                    Some((_, head)) => Err(read::truncated(stream_id, head.floor_version).into()),
                    None => Ok(None),
                };
            }
            StoredSnapshot::AheadOfHead
            | StoredSnapshot::Unusable
            | StoredSnapshot::OtherStateVersion(_) => {
                let start = Replay {
                    state: A::default(),
                    origin: Origin::FirstVersion,
                    from: version::Version::FIRST,
                    commits: head.commits(),
                    last_version: head.version,
                    version: None,
                    commit_id: None,
                };
                return Ok(Some((category, start)));
            }
        }
    }
}

/// The stream's snapshot, usable when it has the same state version and format, or a lower state version
/// the aggregate upcasts, and lies between the stream's retention floor and the head's version.
async fn read_snapshot<A: aggregate::Snapshotted>(
    store: &store::Store,
    on: &mut read::On<'_>,
    stream_id: stream::StreamId,
    category: &catalog::Category,
    head: &read::Head,
) -> Result<StoredSnapshot<A>, LoadError> {
    let fetched = store
        .inner
        .sql
        .snapshot
        .read
        .bind(statement::snapshot_read::Params {
            stream_id: stream_id.as_uuid(),
        })
        .fetch_optional_row(&mut *on.acquire(store).await.db()?)
        .await
        .db()?;
    let Some(fetched) = fetched else {
        return Ok(StoredSnapshot::Unusable);
    };
    let row = fetched.row().db()?;

    let category_id = category::CategoryId::new(row.category_id);
    let state_version = u16::try_from(row.state_version)
        .ok()
        .and_then(NonZeroU16::new);
    let same_shape = row.format == SNAPSHOT_FORMAT_JSON && category_id == category.id;
    let (Some(state_version), true) = (state_version, same_shape) else {
        return Ok(StoredSnapshot::Unusable);
    };
    let origin = match state_version.cmp(&A::SNAPSHOT_VERSION) {
        Ordering::Equal => Origin::Snapshot,
        Ordering::Less => Origin::UpcastSnapshot,
        Ordering::Greater => return Ok(StoredSnapshot::OtherStateVersion(state_version)),
    };
    if row.version > head.version {
        return Ok(StoredSnapshot::AheadOfHead);
    }
    let (Some(snapshot_version), Some(commit_id), true) = (
        append::to_version(row.version),
        commit::CommitId::from_uuid(row.commit_id),
        row.version >= head.floor_version,
    ) else {
        return Ok(StoredSnapshot::Unusable);
    };

    let decode = |e: serde_json::Error| LoadError::SnapshotDecode {
        stream_id,
        source: e.into(),
    };
    let state: A = match origin {
        Origin::UpcastSnapshot => {
            let mut deserializer = serde_json::Deserializer::from_slice(row.state);
            let upcast = A::upcast_snapshot(state_version, &mut deserializer).map_err(decode)?;
            let Some(state) = upcast else {
                return Ok(StoredSnapshot::OtherStateVersion(state_version));
            };
            deserializer.end().map_err(decode)?;
            state
        }
        _ => serde_json::from_slice(row.state).map_err(decode)?,
    };
    let Some(from) = snapshot_version.checked_add(1) else {
        return Ok(StoredSnapshot::Unusable);
    };

    Ok(StoredSnapshot::Usable(Replay {
        state,
        origin,
        from,
        commits: commit_id.as_uuid()..=head.last_commit_id,
        last_version: head.version,
        version: Some(snapshot_version),
        commit_id: Some(commit_id),
    }))
}

async fn replay<A: aggregate::Aggregate>(
    store: &store::Store,
    on: &mut read::On<'_>,
    category: catalog::Category,
    stream_id: stream::StreamId,
    start: Replay<A>,
) -> Result<Loaded<A>, read::ReadError> {
    let Replay {
        mut state,
        origin: _,
        from,
        commits,
        last_version,
        mut version,
        mut commit_id,
    } = start;
    let mut pager = read::Pager::<A::Event>::new(
        store.clone(),
        category,
        stream_id,
        read::Span {
            from,
            commits,
            last_version,
        },
        event::OnUnknown::Fail,
    );
    let mut buffer = VecDeque::new();
    let mut replayed = 0;

    while !pager.is_finished() {
        pager.next_page(on, &mut buffer).await?;
        for event in buffer.drain(..) {
            aggregate::Aggregate::apply(&mut state, &event.event);
            version = Some(event.version);
            commit_id = Some(event.commit_id);
            replayed += 1;
        }
    }

    Ok(Loaded {
        state,
        version,
        stream_id,
        commit_id,
        replayed,
    })
}

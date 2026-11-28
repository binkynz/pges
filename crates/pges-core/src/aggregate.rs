//! Aggregates: state folded from a stream's events.

use std::num::{NonZeroU16, NonZeroU32};

use serde::{Deserializer, Serialize, de::DeserializeOwned};

use crate::event;

/// State rebuilt by applying a stream's events in version order, starting from `Default`.
///
/// Command handling stays in the application: load the aggregate, decide, then append with the version it
/// was loaded at.
pub trait Aggregate: Default + Send + Sync + 'static {
    /// The events this aggregate is built from.
    type Event: event::Event;

    /// Applies one event. Must not fail: an event that was appended has happened.
    fn apply(&mut self, event: &Self::Event);
}

/// An aggregate whose state can be stored as a snapshot, so loading replays only the events after it.
pub trait Snapshotted: Aggregate + Serialize + DeserializeOwned {
    /// Raise when the snapshot shape changes. A stored snapshot of a lower version goes through
    /// [`Snapshotted::upcast_snapshot`]; one it does not upcast, or of a higher version, is ignored and the
    /// state is rebuilt by replay. A stored snapshot is replaced only by one of the same or a higher version,
    /// so after going back to code with a lower version its snapshots are not saved until that code raises
    /// it again.
    ///
    /// Replay needs the stream's first events. A stream that retention truncated has only its snapshot, so
    /// its load fails while that snapshot is of another version. Before raising the version of an aggregate
    /// whose category uses snapshot-and-truncate retention, upcast every lower version, or let retention
    /// count only snapshots of the new version and save one for every truncated stream.
    const SNAPSHOT_VERSION: NonZeroU16;

    /// Builds the state from a stored snapshot of a lower `state_version` than
    /// [`Snapshotted::SNAPSHOT_VERSION`]. Deserialize the old shape from `state` and convert it. `Ok(None)`,
    /// the default, ignores the snapshot.
    fn upcast_snapshot<'de, D>(
        state_version: NonZeroU16,
        state: D,
    ) -> Result<Option<Self>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let _ = (state_version, state);
        Ok(None)
    }

    /// When the store writes snapshots.
    fn policy() -> SnapshotPolicy {
        SnapshotPolicy::Manual
    }
}

/// When the store writes snapshots of an aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SnapshotPolicy {
    /// Only when the application asks.
    Manual,
    /// After loading, when at least this many events were replayed since the last snapshot.
    EveryN(NonZeroU32),
}

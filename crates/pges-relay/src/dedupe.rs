//! Dropping the repeats an at-least-once relay can deliver.

use std::collections::HashMap;

use pges_core::{stream, version};

/// Remembers the last applied version of each stream, and which streams were deleted, so a consumer applies
/// each event once and nothing of a stream after its deletion.
///
/// A relay delivers at least once: after a restart or a lost lease it republishes a run of messages. Within
/// a stream the versions only go up, so a message whose version is not above the last applied one is a
/// repeat. Call [`should_apply`](Self::should_apply) before handling an event and
/// [`applied`](Self::applied) once the handling is durable.
///
/// A deletion ([`Body::Deleted`](crate::consume::Body::Deleted)) is terminal for its stream. A stream id is
/// never reused. Still, an event the consumer has not seen can arrive after the deletion. It comes from a
/// fenced relay instance finishing its batch, or from a Kafka request the broker appended late. Its version
/// is above the last applied one, so the version alone would apply it and bring the deleted stream back. Call
/// [`deleted`](Self::deleted) once the deletion is handled; [`should_apply`](Self::should_apply) is `false`
/// for every version of the stream from then on.
///
/// The state lives in memory and holds one entry per stream seen; a deletion replaces the stream's entry
/// with its mark. A consumer that must dedupe across restarts keeps the last applied version with its own
/// state, in the same transaction, and does not need this type. Such a consumer keeps a deleted mark for a
/// deleted stream, rather than deleting the stream's row.
#[derive(Debug, Default, Clone)]
pub struct Dedupe {
    streams: HashMap<stream::StreamId, Mark>,
}

impl Dedupe {
    /// An empty set: every message is new.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `version` of `stream_id` is new: the stream was not deleted, and `version` is above the last
    /// version applied for it.
    pub fn should_apply(&self, stream_id: &stream::StreamId, version: version::Version) -> bool {
        match self.streams.get(stream_id) {
            None => true,
            Some(Mark::Applied(last)) => version > *last,
            Some(Mark::Deleted) => false,
        }
    }

    /// Records that `version` of `stream_id` was applied. A version at or below the recorded one, or any
    /// version of a deleted stream, changes nothing.
    pub fn applied(&mut self, stream_id: stream::StreamId, version: version::Version) {
        let mark = self
            .streams
            .entry(stream_id)
            .or_insert(Mark::Applied(version));
        if let Mark::Applied(last) = mark {
            *last = (*last).max(version);
        }
    }

    /// Records that `stream_id` was deleted. From then on [`should_apply`](Self::should_apply) is `false`
    /// for each of its versions.
    pub fn deleted(&mut self, stream_id: stream::StreamId) {
        self.streams.insert(stream_id, Mark::Deleted);
    }

    /// Whether [`deleted`](Self::deleted) was called for `stream_id`, so a repeated deletion can be skipped.
    pub fn is_deleted(&self, stream_id: &stream::StreamId) -> bool {
        matches!(self.streams.get(stream_id), Some(Mark::Deleted))
    }
}

/// What a [`Dedupe`] knows of one stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// The highest version applied.
    Applied(version::Version),
    /// The stream was deleted; nothing more of it is applied.
    Deleted,
}

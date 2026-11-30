//! Dropping the repeats an at-least-once relay can deliver.

use std::collections::HashMap;

use pges_core::{stream, version};

use crate::consume;

/// Remembers the last applied version of each stream, and which streams were deleted, so a consumer applies
/// each event once and nothing of a stream after its deletion.
///
/// A relay delivers at least once: after a restart or a lost lease it republishes a run of messages. Within
/// a stream the versions only go up, so a message whose version is not above the last applied one is a
/// repeat. Ask [`check`](Self::check) before handling a message and call [`record`](Self::record) once the
/// handling is durable:
///
/// ```
/// use pges_relay::{consume, dedupe};
///
/// fn receive<T>(dedupe: &mut dedupe::Dedupe, envelope: consume::Envelope<T>) {
///     match dedupe.check(&envelope) {
///         dedupe::Verdict::Apply => {
///             // Apply the event or the deletion, then:
///             dedupe.record(&envelope);
///         }
///         // A repeat, or an event of a stream already deleted.
///         _ => {}
///     }
/// }
/// ```
///
/// A deletion ([`Body::Deleted`](consume::Body::Deleted)) is terminal for its stream. A stream id is never
/// reused. Still, an event the consumer has not seen can arrive after the deletion. It comes from a fenced
/// relay instance finishing its batch, or from a Kafka request the broker appended late. Its version is above
/// the last applied one, so the version alone would apply it and bring the deleted stream back. Once a
/// deletion is recorded, `check` answers [`Verdict::AfterDeletion`] for every event of the stream.
///
/// Versions are per stream, not per destination: one `Dedupe` serves one destination's messages (one
/// topic, one subject). The state lives in memory and holds one entry per stream seen; a deletion replaces
/// the stream's entry with its mark. A consumer that must dedupe across restarts keeps the last applied
/// version with its own state, in the same transaction, through the low-level
/// [`should_apply`](Self::should_apply), [`applied`](Self::applied), [`deleted`](Self::deleted) and
/// [`is_deleted`](Self::is_deleted), or its own table. Such a consumer keeps a deleted mark for a deleted
/// stream, rather than deleting the stream's row.
#[derive(Debug, Default, Clone)]
pub struct Dedupe {
    streams: HashMap<stream::StreamId, Mark>,
}

/// What [`Dedupe::check`] says to do with a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Verdict {
    /// New: apply it, then [`record`](Dedupe::record) it.
    Apply,
    /// A version at or below the last applied one, or a deletion already recorded: skip it.
    Repeat,
    /// An event of a stream whose deletion was recorded: skip it, the stream is gone.
    AfterDeletion,
}

impl Dedupe {
    /// An empty set: every message is new.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `envelope` is new, a repeat, or an event after its stream's deletion. An
    /// [`Unknown`](consume::Body::Unknown) event is judged by its version like any other.
    pub fn check<T>(&self, envelope: &consume::Envelope<T>) -> Verdict {
        let mark = self.streams.get(&envelope.stream_id);

        match (envelope.version(), mark) {
            (_, None) => Verdict::Apply,
            (None, Some(Mark::Deleted)) => Verdict::Repeat,
            (None, Some(Mark::Applied(_))) => Verdict::Apply,
            (Some(_), Some(Mark::Deleted)) => Verdict::AfterDeletion,
            (Some(version), Some(Mark::Applied(last))) if version > *last => Verdict::Apply,
            (Some(_), Some(Mark::Applied(_))) => Verdict::Repeat,
        }
    }

    /// Records that `envelope` was handled: its version as applied, or, for a deletion, the stream as
    /// deleted. An [`Unknown`](consume::Body::Unknown) event a consumer skipped is recorded too, so the
    /// stream's versions stay without a gap. Recording a repeat changes nothing, and nothing undoes a
    /// deletion.
    pub fn record<T>(&mut self, envelope: &consume::Envelope<T>) {
        match envelope.version() {
            Some(version) => self.applied(envelope.stream_id, version),
            None => self.deleted(envelope.stream_id),
        }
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

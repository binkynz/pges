//! Dropping the repeats an at-least-once relay can deliver.

use std::collections::HashMap;

use pges_core::{stream, version};

/// Remembers the last applied version of each stream, so a consumer applies each event once.
///
/// A relay delivers at least once: after a restart or a lost lease it republishes a run of messages. Within
/// a stream the versions only go up, so a message whose version is not above the last applied one is a
/// repeat. Call [`should_apply`](Self::should_apply) before handling a message and
/// [`applied`](Self::applied) once the handling is durable.
///
/// The state lives in memory and grows by one entry per stream seen. A consumer that must dedupe across
/// restarts keeps the last applied version with its own state, in the same transaction, and does not need
/// this type.
#[derive(Debug, Default, Clone)]
pub struct Dedupe {
    last: HashMap<stream::StreamId, version::Version>,
}

impl Dedupe {
    /// An empty set: every message is new.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `version` is above the last version applied for `stream_id`, so the message is not a repeat.
    pub fn should_apply(&self, stream_id: &stream::StreamId, version: version::Version) -> bool {
        self.last.get(stream_id).is_none_or(|&last| version > last)
    }

    /// Records that `version` of `stream_id` was applied. A version at or below the recorded one changes
    /// nothing.
    pub fn applied(&mut self, stream_id: stream::StreamId, version: version::Version) {
        let last = self.last.entry(stream_id).or_insert(version);
        *last = (*last).max(version);
    }
}

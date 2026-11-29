//! Turning an append's events into a commit ready to send: checks, registration, encoding, the commit id.

use std::{any::TypeId, sync::Arc};

use serde::Serialize;

use pges_core::{aggregate, category, commit, event, frame, metadata, stream, version};

use crate::{append, append::retry, catalog, store};

/// The most events one commit holds, as [`append::AppendError::TooManyEvents`] reports it.
const MAX_EVENTS: u16 = frame::MAX_EVENTS as u16;

/// `$3` of the append statements for [`version::ExpectedVersion::NoStream`] (`append/head.sql`).
const EXPECTED_NO_STREAM: i64 = -1;

/// `$3` of the append statements for [`version::ExpectedVersion::Any`] (`append/head.sql`).
const EXPECTED_ANY: i64 = -2;

/// How far ahead of the stored snapshot a [`aggregate::SnapshotPolicy::Manual`] snapshot must be: any newer
/// version replaces it.
const MANUAL_SNAPSHOT_MIN_DISTANCE: i64 = 1;

/// The events of one append, with their type erased so one batch can mix event types.
pub(crate) trait EventBatch: Send + Sync {
    fn type_key(&self) -> TypeId;
    fn category(&self) -> category::CategoryName;
    fn types(&self) -> &'static [&'static str];
    fn len(&self) -> usize;
    fn encode(
        &self,
        types: &catalog::TypeTable,
        metadata: &metadata::Metadata,
        format: frame::Format,
    ) -> Result<Vec<u8>, append::AppendError>;
}

pub(super) struct Events<'a, E>(pub(super) &'a [E]);

impl<E: event::Event> EventBatch for Events<'_, E> {
    fn type_key(&self) -> TypeId {
        TypeId::of::<E>()
    }

    fn category(&self) -> category::CategoryName {
        E::CATEGORY
    }

    fn types(&self) -> &'static [&'static str] {
        let () = E::__CHECK;

        E::TYPES
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn encode(
        &self,
        types: &catalog::TypeTable,
        metadata: &metadata::Metadata,
        format: frame::Format,
    ) -> Result<Vec<u8>, append::AppendError> {
        let mut data = Vec::with_capacity(self.0.len());
        for event in self.0 {
            let mut out = Vec::new();
            event
                .encode(&mut out)
                .map_err(append::AppendError::Encode)?;
            data.push(out);
        }

        let mut frame_events = Vec::with_capacity(self.0.len());
        for (event, data) in self.0.iter().zip(&data) {
            let type_name = event.type_name();
            let Some(type_id) = types.id(type_name) else {
                return Err(append::AppendError::Encode(event::CodecError::Encode {
                    type_name,
                    source: "the type name is not listed in Event::TYPES".into(),
                }));
            };
            frame_events.push(frame::FrameEvent::new(
                type_id,
                event.schema_version(),
                data,
            ));
        }

        frame::encode(format, metadata, &frame_events).map_err(frame_error)
    }
}

/// A snapshot to write with an append, encoded when the append was built.
pub(crate) struct SnapshotWrite {
    pub(super) state_version: i32,
    /// How many versions the new snapshot must be ahead of the stored one.
    pub(super) min_distance: i64,
    pub(super) state: Result<Vec<u8>, serde_json::Error>,
}

impl SnapshotWrite {
    pub(super) fn new<A: aggregate::Snapshotted + Serialize>(state: &A) -> Self {
        Self {
            state_version: i32::from(A::SNAPSHOT_VERSION.get()),
            min_distance: min_distance(A::policy()),
            state: serde_json::to_vec(state),
        }
    }
}

/// A commit ready to send.
pub(crate) struct Prepared {
    pub(super) stream_id: stream::StreamId,
    pub(super) key: Option<Arc<str>>,
    pub(super) category: catalog::Category,
    pub(super) expected: version::ExpectedVersion,
    pub(super) events: Encoded,
    pub(super) commit_id: commit::CommitId,
    pub(super) origin: CommitIdOrigin,
    pub(super) retries: retry::Retries,
}

/// A commit's events, encoded as one frame.
pub(super) struct Encoded {
    pub(super) event_count: i16,
    pub(super) payload: Vec<u8>,
    pub(super) format: frame::Format,
}

impl Prepared {
    pub(crate) fn category_id(&self) -> category::CategoryId {
        self.category.id
    }

    /// The commit id is at or below the stream's last one.
    pub(super) fn out_of_order(&self) -> append::AppendError {
        append::AppendError::CommitIdOutOfOrder {
            stream_id: self.stream_id,
            commit_id: self.commit_id,
        }
    }

    /// The stream is not at the expected version; `actual` is `None` for a stream that does not exist.
    pub(super) fn conflict(&self, actual: Option<i64>) -> append::AppendError {
        append::AppendError::Conflict {
            stream_id: self.stream_id,
            expected: self.expected,
            actual: actual.and_then(append::to_version),
        }
    }

    /// The result of the commit, which left the stream at `last_version`.
    pub(super) fn result(
        &self,
        last_version: i64,
        outcome: append::Outcome,
    ) -> append::AppendResult {
        append::AppendResult {
            stream_id: self.stream_id,
            commit_id: self.commit_id,
            versions: versions(last_version, self.events.event_count),
            outcome,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitIdOrigin {
    Caller,
    Generated,
}

pub(crate) async fn prepare(
    store: &store::Store,
    lease: append::PoolLease,
    events: &dyn EventBatch,
    stream: stream::StreamRef,
    expected: version::ExpectedVersion,
    metadata: &metadata::Metadata,
    commit_id: Option<commit::CommitId>,
) -> Result<Prepared, append::AppendError> {
    let event_count = event_count(events.len())?;

    // With a pool of one connection held by the unit of work, registering would wait for the pool's
    // acquire timeout and then fail; fail now instead.
    if lease == append::PoolLease::Held
        && store.pool().options().get_max_connections() <= 1
        && !store.is_registered_locally(events.type_key(), events.category(), events.types())
    {
        return Err(append::AppendError::NoSpareConnection(events.category()));
    }
    let category = store
        .ensure_registered(events.type_key(), events.category(), events.types())
        .await?;
    let format = store.inner.write_format;
    let payload = events.encode(&category.types, metadata, format)?;
    let (commit_id, origin) = match commit_id {
        Some(id) => (id, CommitIdOrigin::Caller),
        None => (commit::CommitId::generate(), CommitIdOrigin::Generated),
    };

    Ok(Prepared {
        stream_id: stream.id,
        key: stream.key,
        category,
        expected,
        events: Encoded {
            event_count,
            payload,
            format,
        },
        commit_id,
        origin,
        retries: retry::Retries::NONE,
    })
}

/// `$3` of the append statements.
pub(super) fn expected_code(expected: version::ExpectedVersion) -> i64 {
    match expected {
        version::ExpectedVersion::NoStream => EXPECTED_NO_STREAM,
        version::ExpectedVersion::Exact(version) => append::to_i64(version),
        _ => EXPECTED_ANY,
    }
}

/// The event count of a commit of `count` events, or why one commit cannot hold them.
fn event_count(count: usize) -> Result<i16, append::AppendError> {
    if count == 0 {
        return Err(append::AppendError::NoEvents);
    }

    i16::try_from(count).map_err(|_| too_many_events())
}

fn too_many_events() -> append::AppendError {
    append::AppendError::TooManyEvents { max: MAX_EVENTS }
}

fn frame_error(error: frame::FrameError) -> append::AppendError {
    match error {
        frame::FrameError::NoEvents => append::AppendError::NoEvents,
        frame::FrameError::TooManyEvents(_) => too_many_events(),
        other => append::AppendError::Encode(event::CodecError::Encode {
            type_name: "frame",
            source: other.into(),
        }),
    }
}

/// The versions `event_count` events took when the stream ended at `last_version`. A value out of range,
/// which the statements never return, is clamped to the first version.
fn versions(last_version: i64, event_count: i16) -> std::ops::RangeInclusive<version::Version> {
    let last = append::to_version(last_version).unwrap_or(version::Version::FIRST);
    let first_number = last.get().saturating_sub(event_count as u64 - 1);
    let first = version::Version::new(first_number).unwrap_or(version::Version::FIRST);

    first..=last
}

fn min_distance(policy: aggregate::SnapshotPolicy) -> i64 {
    match policy {
        aggregate::SnapshotPolicy::EveryN(n) => i64::from(n.get()),
        _ => MANUAL_SNAPSHOT_MIN_DISTANCE,
    }
}

#[cfg(test)]
pub(super) const JOBS_ID: category::CategoryId = category::CategoryId::new(3);

#[cfg(test)]
pub(super) fn prepared(expected: version::ExpectedVersion, origin: CommitIdOrigin) -> Prepared {
    let name = pges_core::category!("jobs");

    Prepared {
        stream_id: stream::StreamId::new_v7(),
        key: None,
        category: catalog::Category {
            id: JOBS_ID,
            name,
            read_stream: Arc::new(crate::sql::read_stream(
                &pges_core::store_name!("ops_es"),
                name,
            )),
            types: Arc::default(),
        },
        expected,
        events: Encoded {
            event_count: 1,
            payload: Vec::new(),
            format: frame::Format::LATEST,
        },
        commit_id: commit::CommitId::generate(),
        origin,
        retries: retry::Retries::NONE,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn expected_versions_have_documented_codes() {
        assert_eq!(expected_code(version::ExpectedVersion::NoStream), -1);
        assert_eq!(expected_code(version::ExpectedVersion::Any), -2);
        assert_eq!(
            expected_code(version::ExpectedVersion::Exact(
                version::Version::new(7).unwrap()
            )),
            7
        );
    }

    #[test]
    fn the_event_limit_is_the_frame_limit() {
        assert_eq!(usize::from(MAX_EVENTS), frame::MAX_EVENTS);
    }

    #[test]
    fn event_counts_are_checked() {
        assert!(matches!(event_count(0), Err(append::AppendError::NoEvents)));
        assert_eq!(event_count(1).unwrap(), 1);
        assert_eq!(event_count(frame::MAX_EVENTS).unwrap(), i16::MAX);
        assert!(matches!(
            event_count(frame::MAX_EVENTS + 1),
            Err(append::AppendError::TooManyEvents { max: 32767 })
        ));
    }

    #[test]
    fn a_manual_snapshot_replaces_any_older_one() {
        assert_eq!(min_distance(aggregate::SnapshotPolicy::Manual), 1);
        assert_eq!(
            min_distance(aggregate::SnapshotPolicy::EveryN(
                std::num::NonZeroU32::new(50).unwrap()
            )),
            50
        );
    }

    proptest! {
        /// The versions end at the stream's version and hold one version per event.
        #[test]
        fn versions_span_the_events(last in 1_i64..=i64::MAX, count in 1_i16..=i16::MAX) {
            let range = versions(last, count);

            prop_assert_eq!(append::to_i64(*range.end()), last);
            if last >= i64::from(count) {
                prop_assert_eq!(
                    range.end().get() - range.start().get() + 1,
                    count as u64
                );
            } else {
                prop_assert_eq!(*range.start(), version::Version::FIRST);
            }
        }
    }
}

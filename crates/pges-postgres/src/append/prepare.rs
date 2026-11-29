use std::{any::TypeId, sync::Arc};

use serde::Serialize;

use pges_core::{aggregate, category, commit, event, frame, metadata, stream, version};

use crate::catalog;
use crate::store;

use super::{AppendError, AppendResult, Outcome, PoolLease, retry::Retries, to_i64, to_version};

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
    ) -> Result<Vec<u8>, AppendError>;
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
    ) -> Result<Vec<u8>, AppendError> {
        let mut data = Vec::with_capacity(self.0.len());
        for event in self.0 {
            let mut out = Vec::new();
            event.encode(&mut out).map_err(AppendError::Encode)?;
            data.push(out);
        }

        let mut frame_events = Vec::with_capacity(self.0.len());
        for (event, data) in self.0.iter().zip(&data) {
            let type_name = event.type_name();
            let Some(type_id) = types.id(type_name) else {
                return Err(AppendError::Encode(event::CodecError::Encode {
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

        frame::encode(format, metadata, &frame_events).map_err(|error| match error {
            frame::FrameError::NoEvents => AppendError::NoEvents,
            frame::FrameError::TooManyEvents(_) => AppendError::TooManyEvents {
                max: frame::MAX_EVENTS as u16,
            },
            other => AppendError::Encode(event::CodecError::Encode {
                type_name: "frame",
                source: other.into(),
            }),
        })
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
        let min_distance = match A::policy() {
            aggregate::SnapshotPolicy::EveryN(n) => i64::from(n.get()),
            _ => 1,
        };

        Self {
            state_version: i32::from(A::SNAPSHOT_VERSION.get()),
            min_distance,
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
    pub(super) event_count: i16,
    pub(super) payload: Vec<u8>,
    pub(super) format: frame::Format,
    pub(super) commit_id: commit::CommitId,
    pub(super) origin: CommitIdOrigin,
    pub(super) retries: Retries,
}

impl Prepared {
    pub(crate) fn category_id(&self) -> category::CategoryId {
        self.category.id
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitIdOrigin {
    Caller,
    Generated,
}

pub(crate) async fn prepare(
    store: &store::Store,
    lease: PoolLease,
    events: &dyn EventBatch,
    stream: stream::StreamRef,
    expected: version::ExpectedVersion,
    metadata: &metadata::Metadata,
    commit_id: Option<commit::CommitId>,
) -> Result<Prepared, AppendError> {
    let count = events.len();
    if count == 0 {
        return Err(AppendError::NoEvents);
    }
    let Ok(event_count) = i16::try_from(count) else {
        return Err(AppendError::TooManyEvents {
            max: frame::MAX_EVENTS as u16,
        });
    };

    // With a pool of one connection held by the unit of work, registering would wait for the pool's
    // acquire timeout and then fail; fail now instead.
    if lease == PoolLease::Held
        && store.pool().options().get_max_connections() <= 1
        && !store.is_registered_locally(events.type_key(), events.category(), events.types())
    {
        return Err(AppendError::NoSpareConnection(events.category()));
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
        event_count,
        payload,
        format,
        commit_id,
        origin,
        retries: Retries::NONE,
    })
}

pub(super) fn out_of_order(prepared: &Prepared) -> AppendError {
    AppendError::CommitIdOutOfOrder {
        stream_id: prepared.stream_id,
        commit_id: prepared.commit_id,
    }
}

pub(super) fn conflict(prepared: &Prepared, actual: Option<i64>) -> AppendError {
    AppendError::Conflict {
        stream_id: prepared.stream_id,
        expected: prepared.expected,
        actual: actual.and_then(to_version),
    }
}

pub(super) fn result_of(prepared: &Prepared, last_version: i64, outcome: Outcome) -> AppendResult {
    let last = to_version(last_version).unwrap_or(version::Version::FIRST);
    let first_number = last.get().saturating_sub(prepared.event_count as u64 - 1);
    let first = version::Version::new(first_number).unwrap_or(version::Version::FIRST);

    AppendResult {
        stream_id: prepared.stream_id,
        commit_id: prepared.commit_id,
        versions: first..=last,
        outcome,
    }
}

/// `$3` of the append statement: -1 NoStream, -2 Any, n >= 1 Exact(n).
pub(super) fn expected_code(expected: version::ExpectedVersion) -> i64 {
    match expected {
        version::ExpectedVersion::NoStream => -1,
        version::ExpectedVersion::Exact(version) => to_i64(version),
        _ => -2,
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
        event_count: 1,
        payload: Vec::new(),
        format: frame::Format::LATEST,
        commit_id: commit::CommitId::generate(),
        origin,
        retries: Retries::NONE,
    }
}

#[cfg(test)]
mod tests {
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
}

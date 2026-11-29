//! Turning a fetched commit into the batch's records.

use std::sync::Arc;

use bytes::Bytes;
use uuid::Uuid;

use pges_core::{category, commit, event, frame, position, stream, version};

use crate::{batch, read, subscription};

impl read::Reader {
    pub(super) async fn decode(
        &mut self,
        index: usize,
        row: CommitRow,
        cursor: position::Position,
        out: &mut Vec<batch::RawRecorded>,
    ) -> Result<(), subscription::SubscribeError> {
        let at = row.last_position;
        let corrupt = move |reason| subscription::SubscribeError::Corrupt {
            position: at,
            reason,
        };
        let commit_id = commit::CommitId::from_uuid(row.commit_id)
            .ok_or(corrupt("commit id is not a UUIDv7"))?;
        let event_count =
            u16::try_from(row.event_count).map_err(|_| corrupt("negative event_count"))?;
        let format = frame::Format::from_code(row.format).map_err(|source| {
            subscription::SubscribeError::Frame {
                position: at,
                source,
            }
        })?;
        let payload = Bytes::from(row.payload);
        let frame = frame::decode(format, &payload, event_count).map_err(|source| {
            subscription::SubscribeError::Frame {
                position: at,
                source,
            }
        })?;
        let metadata = Arc::new(frame.metadata);
        let stream_id = stream::StreamId::from_uuid(row.stream_id);
        let recorded_at = commit_id.recorded_at();
        let (first_position, first_version) =
            first_event(row.last_position, row.last_version, event_count).map_err(corrupt)?;

        for (offset, stored) in (0_u64..).zip(&frame.events) {
            let position = position::Position::new(first_position + offset)
                .ok_or(corrupt("position above the maximum"))?;
            if position <= cursor {
                continue;
            }
            let version =
                version::Version::new(first_version + offset).ok_or(corrupt("version below 1"))?;

            let category = &self.categories[index];
            if !category.types.contains_key(&stored.type_id.get()) {
                self.load_types().await?;
            }
            let category = &self.categories[index];
            let Some(type_name) = category.types.get(&stored.type_id.get()) else {
                return Err(subscription::SubscribeError::UnknownEventType {
                    position,
                    category: category.id,
                    type_id: stored.type_id,
                });
            };

            if event::is_system_type(type_name) {
                out.push(batch::RawRecorded::System(system_event(
                    type_name,
                    position,
                    stream_id,
                    category.name,
                )));
                continue;
            }

            out.push(batch::RawRecorded::Event(batch::RawEvent {
                position,
                stream_id,
                category: category.name,
                category_id: category.id,
                version,
                commit_id,
                recorded_at,
                metadata: metadata.clone(),
                type_name: type_name.clone(),
                schema_version: stored.schema_version,
                data: payload.slice_ref(stored.data),
            }));
        }

        Ok(())
    }
}

pub(super) fn system_event(
    type_name: &str,
    position: position::Position,
    stream_id: stream::StreamId,
    category: category::CategoryName,
) -> batch::SystemEvent {
    if type_name == event::STREAM_DELETED {
        return batch::SystemEvent::StreamDeleted {
            position,
            stream_id,
            category,
        };
    }

    batch::SystemEvent::Unrecognised {
        position,
        type_name: type_name.to_owned(),
        stream_id,
    }
}

/// One row of a category read.
#[derive(Debug)]
pub(super) struct CommitRow {
    pub(super) last_position: position::Position,
    pub(super) event_count: i16,
    pub(super) stream_id: Uuid,
    pub(super) last_version: i64,
    pub(super) commit_id: Uuid,
    pub(super) format: i16,
    pub(super) payload: Vec<u8>,
}

/// The position and version of a commit's first event, from its last event's and its `event_count`. The
/// error is why the row is corrupt: a count of 0, which the `commits` CHECK rules out, is one.
fn first_event(
    last_position: position::Position,
    last_version: i64,
    event_count: u16,
) -> Result<(u64, u64), &'static str> {
    let span = event_count.checked_sub(1).ok_or("event_count 0")?;
    let first_position = last_position
        .get()
        .checked_sub(u64::from(span))
        .filter(|first| *first >= 1)
        .ok_or("event_count larger than last_position")?;
    let first_version = last_version
        .checked_sub(i64::from(span))
        .and_then(|first| u64::try_from(first).ok())
        .ok_or("event_count larger than last_version")?;

    Ok((first_position, first_version))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn at(n: u64) -> position::Position {
        position::Position::new(n).unwrap()
    }

    #[test]
    fn a_commit_starts_event_count_less_one_before_its_last_event() {
        assert_eq!(first_event(at(5), 5, 1), Ok((5, 5)));
        assert_eq!(first_event(at(10), 4, 3), Ok((8, 2)));
    }

    #[test]
    fn a_count_beyond_the_last_position_or_version_is_corrupt() {
        assert_eq!(
            first_event(at(2), 9, 3),
            Err("event_count larger than last_position")
        );
        assert_eq!(
            first_event(at(9), -1, 1),
            Err("event_count larger than last_version")
        );
    }

    #[test]
    fn a_commit_of_no_events_is_corrupt() {
        assert_eq!(first_event(at(5), 5, 0), Err("event_count 0"));
    }

    #[test]
    fn a_stored_system_event_is_named() {
        let stream_id = stream::StreamId::from_uuid(Uuid::nil());
        let category = pges_core::category!("jobs");

        assert!(matches!(
            system_event(event::STREAM_DELETED, at(3), stream_id, category),
            batch::SystemEvent::StreamDeleted { position, .. } if position == at(3)
        ));
        assert!(matches!(
            system_event("$unknown", at(3), stream_id, category),
            batch::SystemEvent::Unrecognised { type_name, .. } if type_name == "$unknown"
        ));
    }

    proptest! {
        /// The first event's position and version are the last ones less `event_count - 1`, whenever both
        /// stay at or above 1 and 0.
        #[test]
        fn first_and_last_event_span_the_count(last in 1..1_000_u64, version in 0..1_000_i64, count in 1..100_u16) {
            let first = first_event(at(last), version, count);
            let span = u64::from(count) - 1;

            match first {
                Ok((position, first_version)) => {
                    prop_assert_eq!(position + span, last);
                    prop_assert_eq!(first_version + span, u64::try_from(version).unwrap());
                    prop_assert!(position >= 1);
                }
                Err(_) => prop_assert!(last <= span || version < i64::try_from(span).unwrap()),
            }
        }
    }
}

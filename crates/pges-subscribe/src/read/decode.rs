//! Turning a fetched commit into the batch's records.

use std::sync::Arc;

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
        let frame = frame::decode(format, &row.payload, event_count).map_err(|source| {
            subscription::SubscribeError::Frame {
                position: at,
                source,
            }
        })?;
        let metadata = Arc::new(frame.metadata);
        let stream_id = stream::StreamId::from_uuid(row.stream_id);
        let recorded_at = commit_id.recorded_at();
        let count = u64::from(event_count);
        let first_position = row
            .last_position
            .get()
            .checked_sub(count - 1)
            .filter(|first| *first >= 1)
            .ok_or(corrupt("event_count larger than last_position"))?;
        let first_version = row
            .last_version
            .checked_sub(i64::from(event_count) - 1)
            .and_then(|first| u64::try_from(first).ok())
            .ok_or(corrupt("event_count larger than last_version"))?;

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
                data: stored.data.to_vec(),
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

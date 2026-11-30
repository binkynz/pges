//! The message contract every sink follows: header names, message ids and value formats.
//!
//! Headers are strings. An event message carries [`STREAM`], [`CATEGORY`], [`VERSION`], [`POSITION`],
//! [`COMMIT`], [`RECORDED_AT`], [`TYPE`], [`SCHEMA_VERSION`] and [`CONTENT_TYPE`], plus [`CORRELATION`],
//! [`CAUSATION`] and [`TRACEPARENT`] when the commit's metadata has them. A deletion carries [`STREAM`],
//! [`CATEGORY`], [`POSITION`] and [`TYPE`] (set to [`STREAM_DELETED_TYPE`]), and an empty payload.

use std::time::SystemTime;

use time::format_description::well_known::Rfc3339;

use pges_core::{event, position, stream, version};

/// The stream id, the message key: a stream's messages share it, so a broker keeps them in order.
pub const STREAM: &str = "pges-stream";
/// The category of the stream in the store (the source category, also in typed mode).
pub const CATEGORY: &str = "pges-category";
/// The event's version within its stream. Consumers dedupe on it.
pub const VERSION: &str = "pges-version";
/// The event's position in the store's log.
pub const POSITION: &str = "pges-position";
/// The id of the commit that wrote the event.
pub const COMMIT: &str = "pges-commit";
/// When the commit was recorded, RFC 3339 in UTC to the millisecond.
pub const RECORDED_AT: &str = "pges-recorded-at";
/// The type name: as stored in raw mode, the mapped type's in typed mode, [`STREAM_DELETED_TYPE`] for a
/// deletion.
pub const TYPE: &str = "pges-type";
/// The schema version of the payload: as stored in raw mode, the mapped type's in typed mode.
pub const SCHEMA_VERSION: &str = "pges-schema-version";
/// The payload's media type.
pub const CONTENT_TYPE: &str = "content-type";
/// The commit's correlation id, when it has one.
pub const CORRELATION: &str = "pges-correlation";
/// The commit's causation id, when it has one.
pub const CAUSATION: &str = "pges-causation";
/// The W3C trace context the commit was appended in, when it carried one.
pub const TRACEPARENT: &str = "traceparent";

/// The [`TYPE`] of a deletion message: the store's own stream-deleted system event type.
pub const STREAM_DELETED_TYPE: &str = event::STREAM_DELETED;

/// The id of an event message, `{stream_id}:{version}`: the same event always has the same id, so a broker
/// that dedupes on ids drops a republished copy.
pub fn event_id(stream_id: &stream::StreamId, version: version::Version) -> String {
    format!("{stream_id}:{version}")
}

/// The id of a deletion message, `{stream_id}:deleted:{position}`.
pub fn deletion_id(stream_id: &stream::StreamId, position: position::Position) -> String {
    format!("{stream_id}:deleted:{position}")
}

/// [`RECORDED_AT`]'s value. A time the RFC 3339 format cannot hold (before year 0 or after 9999) falls back
/// to the Unix epoch; commit ids cannot carry one.
pub(crate) fn format_recorded_at(recorded_at: SystemTime) -> String {
    time::OffsetDateTime::from(recorded_at)
        .format(&Rfc3339)
        .or_else(|_| time::OffsetDateTime::UNIX_EPOCH.format(&Rfc3339))
        .unwrap_or_default()
}

//! The message contract every sink follows: header names, message ids and value formats.
//!
//! Headers are strings. An event message carries [`ID`], [`STREAM`], [`CATEGORY`], [`VERSION`],
//! [`POSITION`], [`COMMIT`], [`RECORDED_AT`], [`TYPE`], [`SCHEMA_VERSION`] and [`CONTENT_TYPE`], plus
//! [`CORRELATION`], [`CAUSATION`] and [`TRACEPARENT`] when the commit's metadata has them. A deletion
//! carries [`ID`], [`STREAM`], [`CATEGORY`], [`POSITION`] and [`TYPE`] (set to [`STREAM_DELETED_TYPE`]), and
//! an empty payload.
//!
//! A custom mapper may add headers of its own. Their names follow [`is_valid_header_name`].
//!
//! [`CATEGORY`] is always the source category, the stream's category in the store, also when a typed mapper
//! publishes the event as another type: the destination category only chooses the topic or subject.
//!
//! [`RECORDED_AT`] is fixed-width UTC with exactly three fraction digits, `YYYY-MM-DDTHH:MM:SS.mmmZ`
//! (`2026-11-30T19:02:39.500Z`), so consumers in any language can parse or compare it as a string.

use std::time::SystemTime;

use pges_core::{event, position, stream, version};

/// The message id: [`event_id`] or [`deletion_id`]. The same event always has the same id.
pub const ID: &str = "pges-id";
/// The stream id, the message key: a stream's messages share it, so a broker keeps them in order.
pub const STREAM: &str = "pges-stream";
/// The stream's category in the store: the source category, also in typed mode.
pub const CATEGORY: &str = "pges-category";
/// The event's version within its stream. Consumers dedupe on it.
pub const VERSION: &str = "pges-version";
/// The event's position in the store's log.
pub const POSITION: &str = "pges-position";
/// The id of the commit that wrote the event.
pub const COMMIT: &str = "pges-commit";
/// When the commit was recorded: RFC 3339 UTC, fixed width, `YYYY-MM-DDTHH:MM:SS.mmmZ`.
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

/// Whether `name` can be a header name on every sink: one or more visible ASCII characters, none of them a
/// `:`. NATS accepts no other names, so a sink refuses a batch with any other name as fatal.
pub fn is_valid_header_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c.is_ascii_graphic() && c != ':')
}

/// The id of an event message, `{stream_id}:{version}`: the same event always has the same id, so a broker
/// that dedupes on ids drops a republished copy.
pub fn event_id(stream_id: &stream::StreamId, version: version::Version) -> String {
    format!("{stream_id}:{version}")
}

/// The id of a deletion message, `{stream_id}:deleted:{position}`.
pub fn deletion_id(stream_id: &stream::StreamId, position: position::Position) -> String {
    format!("{stream_id}:deleted:{position}")
}

/// The last millisecond [`RECORDED_AT`]'s four-digit year can hold, 9999-12-31T23:59:59.999Z. A commit id's
/// 48-bit timestamp reaches past it (year 10889), so later times are clamped to keep the width fixed.
const MAX_RECORDED_AT_MILLIS: u64 = 253_402_300_799_999;

/// Milliseconds in a UTC day: [`RECORDED_AT`] ignores leap seconds, as Unix time does.
const MILLIS_PER_DAY: u64 = 86_400_000;

/// [`RECORDED_AT`]'s value, `YYYY-MM-DDTHH:MM:SS.mmmZ`. A time before the Unix epoch, which a commit id
/// cannot carry, is the epoch.
pub(crate) fn format_recorded_at(recorded_at: SystemTime) -> String {
    let millis = recorded_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
        .min(MAX_RECORDED_AT_MILLIS);
    let (year, month, day) = civil_from_days(millis / MILLIS_PER_DAY);
    let of_day = millis % MILLIS_PER_DAY;
    let (hour, minute, second, milli) = (
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1_000 % 60,
        of_day % 1_000,
    );

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milli:03}Z")
}

/// The proleptic Gregorian date of a day count since 1970-01-01 (Howard Hinnant's `civil_from_days`, for
/// non-negative days).
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);

    (year, month, day)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn at(millis: u64) -> String {
        format_recorded_at(SystemTime::UNIX_EPOCH + Duration::from_millis(millis))
    }

    #[test]
    fn header_names() {
        for valid in [ID, CONTENT_TYPE, TRACEPARENT, "x-tenant", "A_b.c~1"] {
            assert!(is_valid_header_name(valid), "{valid}");
        }
        for invalid in ["", "x:y", "x y", "x\ny", "caf\u{e9}", "\u{7f}"] {
            assert!(!is_valid_header_name(invalid), "{invalid:?}");
        }
    }

    #[test]
    fn recorded_at_edges() {
        assert_eq!(at(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(at(951_782_400_000), "2000-02-29T00:00:00.000Z");
        assert_eq!(at(4_107_542_399_999), "2100-02-28T23:59:59.999Z");
        assert_eq!(at(4_107_542_400_000), "2100-03-01T00:00:00.000Z");
        assert_eq!(at(MAX_RECORDED_AT_MILLIS), "9999-12-31T23:59:59.999Z");
        assert_eq!(at((1 << 48) - 1), "9999-12-31T23:59:59.999Z");
        assert_eq!(
            format_recorded_at(SystemTime::UNIX_EPOCH - Duration::from_secs(1)),
            "1970-01-01T00:00:00.000Z"
        );
    }
}

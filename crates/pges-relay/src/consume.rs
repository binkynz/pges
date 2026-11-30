//! The consumer side: reading a relayed message back into a typed [`Envelope`].
//!
//! [`decode`] takes a message's headers, through [`Headers`], and its payload, and returns the event as the
//! consumer's own event type. It reads the headers [`wire`] defines and decodes the payload with
//! [`Event::decode`](event::Event::decode), so a payload written under an older schema version is upcast like
//! a stored one.

use std::{collections::HashMap, str::FromStr, time::SystemTime};

use pges_core::{category, commit, event, metadata, position, stream, version};

use crate::wire;

/// Read access to a message's headers by name, implemented for the header types a consumer receives.
///
/// A header whose value is not UTF-8 reads as absent.
pub trait Headers {
    /// The value of the header `name`, if the message has it.
    fn get(&self, name: &str) -> Option<&str>;
}

impl Headers for [(&str, &str)] {
    fn get(&self, name: &str) -> Option<&str> {
        self.iter().find(|(key, _)| *key == name).map(|(_, v)| *v)
    }
}

impl Headers for HashMap<String, String> {
    fn get(&self, name: &str) -> Option<&str> {
        HashMap::get(self, name).map(String::as_str)
    }
}

#[cfg(feature = "nats")]
impl Headers for async_nats::HeaderMap {
    fn get(&self, name: &str) -> Option<&str> {
        async_nats::HeaderMap::get(self, name).map(AsRef::as_ref)
    }
}

#[cfg(feature = "kafka")]
impl Headers for rdkafka::message::BorrowedHeaders {
    fn get(&self, name: &str) -> Option<&str> {
        use rdkafka::message::Headers as _;

        self.iter()
            .find(|header| header.key == name)
            .and_then(|header| header.value)
            .and_then(|value| std::str::from_utf8(value).ok())
    }
}

/// A relayed message, decoded.
///
/// A deletion message carries no version and no commit, so for it `version`, `commit_id` and `recorded_at`
/// are `None` rather than invented values; for an event they are always `Some`.
///
/// `recorded_at` is the commit id's timestamp, to the millisecond; the `pges-recorded-at` header is not
/// parsed. `category` is the source category, the stream's category in the store, which is not the topic
/// or subject category when a typed mapper publishes under another one.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Envelope<T> {
    /// The stream the event belongs to.
    pub stream_id: stream::StreamId,
    /// The stream's category in the store (the source category).
    pub category: category::CategoryName,
    /// The event's version in its stream; `None` for a deletion. Dedupe on it with
    /// [`Dedupe`](crate::dedupe::Dedupe).
    pub version: Option<version::Version>,
    /// The event's position in the store's log.
    pub position: position::Position,
    /// The commit that wrote the event; `None` for a deletion.
    pub commit_id: Option<commit::CommitId>,
    /// When the commit was recorded; `None` for a deletion.
    pub recorded_at: Option<SystemTime>,
    /// The commit's correlation id, if it had one.
    pub correlation_id: Option<metadata::CorrelationId>,
    /// The commit's causation id, if it had one.
    pub causation_id: Option<metadata::CausationId>,
    /// What the message carries.
    pub body: Body<T>,
}

/// What a relayed message carries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Body<T> {
    /// An event of the consumer's type.
    Event(T),
    /// The stream was deleted. A deletion is terminal for its stream id: ignore every later message of the
    /// stream, as [`Dedupe::deleted`](crate::dedupe::Dedupe::deleted) does. An event the consumer has not
    /// seen can still arrive after it, from a relay instance that lost its lease or a late Kafka append.
    Deleted,
    /// An event type or schema version the consumer's type does not know, from a newer publisher.
    Unknown {
        /// The message's type name.
        type_name: String,
        /// The message's schema version.
        schema_version: event::SchemaVersion,
    },
}

/// A message could not be decoded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConsumeError {
    /// A header the message needs is absent.
    #[error("missing header {0}")]
    MissingHeader(&'static str),
    /// A header's value is not in the format of [`wire`].
    #[error("malformed header {0}")]
    BadHeader(&'static str),
    /// The payload could not be decoded or upcast.
    #[error("could not decode the payload")]
    Codec(#[from] event::CodecError),
}

/// Decodes a relayed message into an [`Envelope`] of the consumer's event type `T`.
///
/// - A message with [`wire::STREAM_DELETED_TYPE`] as its type is [`Body::Deleted`]; the payload is ignored.
/// - Otherwise the payload is decoded with [`Event::decode`](event::Event::decode) from the message's type
///   name and schema version. A type or version `T` does not know is [`Body::Unknown`]; the caller decides
///   whether to skip it or stop.
/// - A missing header is [`ConsumeError::MissingHeader`] naming it; an unparsable one is
///   [`ConsumeError::BadHeader`].
pub fn decode<T: event::Event>(
    headers: &(impl Headers + ?Sized),
    payload: &[u8],
) -> Result<Envelope<T>, ConsumeError> {
    let stream_id = parse(headers, wire::STREAM)?;
    let category = parse(headers, wire::CATEGORY)?;
    let position = position::Position::new(parse(headers, wire::POSITION)?)
        .ok_or(ConsumeError::BadHeader(wire::POSITION))?;
    let type_name = required(headers, wire::TYPE)?;
    let correlation_id = optional(headers, wire::CORRELATION)?;
    let causation_id = optional(headers, wire::CAUSATION)?;

    if type_name == wire::STREAM_DELETED_TYPE {
        return Ok(Envelope {
            stream_id,
            category,
            version: None,
            position,
            commit_id: None,
            recorded_at: None,
            correlation_id,
            causation_id,
            body: Body::Deleted,
        });
    }

    let version = version::Version::new(parse(headers, wire::VERSION)?)
        .ok_or(ConsumeError::BadHeader(wire::VERSION))?;
    let commit_id: commit::CommitId = parse(headers, wire::COMMIT)?;
    let schema_version = schema_version(headers)?;

    let body = match T::decode(type_name, schema_version, payload)? {
        event::Decoded::Event(event) => Body::Event(event),
        // A `Decoded` variant added later is as unknown to this consumer as `Unknown` is.
        _ => Body::Unknown {
            type_name: type_name.to_owned(),
            schema_version,
        },
    };

    Ok(Envelope {
        stream_id,
        category,
        version: Some(version),
        position,
        commit_id: Some(commit_id),
        recorded_at: Some(commit_id.recorded_at()),
        correlation_id,
        causation_id,
        body,
    })
}

fn required<'a>(
    headers: &'a (impl Headers + ?Sized),
    name: &'static str,
) -> Result<&'a str, ConsumeError> {
    headers.get(name).ok_or(ConsumeError::MissingHeader(name))
}

fn parse<V: FromStr>(
    headers: &(impl Headers + ?Sized),
    name: &'static str,
) -> Result<V, ConsumeError> {
    required(headers, name)?
        .parse()
        .map_err(|_| ConsumeError::BadHeader(name))
}

fn optional<V: FromStr>(
    headers: &(impl Headers + ?Sized),
    name: &'static str,
) -> Result<Option<V>, ConsumeError> {
    headers
        .get(name)
        .map(|value| value.parse().map_err(|_| ConsumeError::BadHeader(name)))
        .transpose()
}

fn schema_version(headers: &(impl Headers + ?Sized)) -> Result<event::SchemaVersion, ConsumeError> {
    let raw: u16 = parse(headers, wire::SCHEMA_VERSION)?;
    event::SchemaVersion::new(raw).ok_or(ConsumeError::BadHeader(wire::SCHEMA_VERSION))
}

//! The consumer side: reading a relayed message back into a typed [`Envelope`].
//!
//! [`decode`] takes a message's headers, through [`Headers`], its payload, and the binding it came over, and
//! returns the event as the consumer's own event type. It reads the CloudEvents attributes [`wire`] defines
//! and decodes the payload with [`Event::decode`](event::Event::decode), so a payload written under an older
//! schema version is upcast like a stored one.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    hash::BuildHasher,
    str::FromStr,
};

use pges_core::{category, commit, event, metadata, position, stream, version};

use crate::wire;

/// Read access to a message's headers by name, implemented for the header types a consumer receives.
///
/// Names match ASCII case-insensitively, as header names do on NATS; the first header of a name counts. A
/// header whose value is not UTF-8 reads as absent.
pub trait Headers {
    /// The value of the header `name`, if the message has it.
    fn get(&self, name: &str) -> Option<&str>;
}

impl<K: AsRef<str>, V: AsRef<str>> Headers for [(K, V)] {
    fn get(&self, name: &str) -> Option<&str> {
        self.iter()
            .find(|(key, _)| key.as_ref().eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_ref())
    }
}

impl<K: AsRef<str>, V: AsRef<str>> Headers for Vec<(K, V)> {
    fn get(&self, name: &str) -> Option<&str> {
        Headers::get(self.as_slice(), name)
    }
}

impl<S: BuildHasher> Headers for HashMap<String, String, S> {
    fn get(&self, name: &str) -> Option<&str> {
        HashMap::get(self, name)
            .or_else(|| {
                self.iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(name))
                    .map(|(_, value)| value)
            })
            .map(String::as_str)
    }
}

impl Headers for BTreeMap<String, String> {
    fn get(&self, name: &str) -> Option<&str> {
        BTreeMap::get(self, name)
            .or_else(|| {
                self.iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(name))
                    .map(|(_, value)| value)
            })
            .map(String::as_str)
    }
}

#[cfg(feature = "nats")]
impl Headers for async_nats::HeaderMap {
    fn get(&self, name: &str) -> Option<&str> {
        let exact = async_nats::HeaderName::from_str(name)
            .ok()
            .and_then(|name| async_nats::HeaderMap::get(self, name));
        let value = exact.or_else(|| {
            self.iter()
                .find(|(key, _)| AsRef::<str>::as_ref(*key).eq_ignore_ascii_case(name))
                .and_then(|(_, values)| values.first())
        });

        value.map(async_nats::HeaderValue::as_str)
    }
}

#[cfg(feature = "kafka")]
impl Headers for rdkafka::message::BorrowedHeaders {
    fn get(&self, name: &str) -> Option<&str> {
        use rdkafka::message::Headers as _;

        kafka_header(self.iter(), name)
    }
}

#[cfg(feature = "kafka")]
impl Headers for rdkafka::message::OwnedHeaders {
    fn get(&self, name: &str) -> Option<&str> {
        use rdkafka::message::Headers as _;

        kafka_header(self.iter(), name)
    }
}

/// A relayed message, decoded.
///
/// `source` is the stream's category in the store, which is not the topic or subject's category when a
/// typed mapper publishes under another one. Build one in a test with [`Envelope::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Envelope<T> {
    /// The stream the message belongs to.
    pub stream_id: stream::StreamId,
    /// The stream's category in the store (the source category).
    pub source: category::CategoryName,
    /// The event's position in the store's log.
    pub position: position::Position,
    /// The commit's correlation id, if it had one.
    pub correlation_id: Option<metadata::CorrelationId>,
    /// The commit's causation id, if it had one.
    pub causation_id: Option<metadata::CausationId>,
    /// The W3C trace context the commit was appended in, if it carried one: continue the trace from it.
    pub trace: Option<metadata::TraceContext>,
    /// What the message carries.
    pub body: Body<T>,
}

impl<T> Envelope<T> {
    /// An envelope with no correlation, causation or trace; set those fields after. For tests of a
    /// consumer.
    pub fn new(
        stream_id: stream::StreamId,
        source: category::CategoryName,
        position: position::Position,
        body: Body<T>,
    ) -> Self {
        Self {
            stream_id,
            source,
            position,
            correlation_id: None,
            causation_id: None,
            trace: None,
            body,
        }
    }

    /// The event's version in its stream; `None` for a deletion.
    pub fn version(&self) -> Option<version::Version> {
        match &self.body {
            Body::Event { version, .. } | Body::Unknown { version, .. } => Some(*version),
            Body::Deleted => None,
        }
    }
}

/// What a relayed message carries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Body<T> {
    /// An event of the consumer's type.
    Event {
        /// The event's version in its stream. Dedupe on it with [`Dedupe`](crate::dedupe::Dedupe).
        version: version::Version,
        /// The commit that wrote the event; [`CommitId::recorded_at`](commit::CommitId::recorded_at) is when.
        commit_id: commit::CommitId,
        /// The event.
        event: T,
    },
    /// An event type or schema version the consumer's type does not know, from a newer publisher.
    Unknown {
        /// The event's version in its stream.
        version: version::Version,
        /// The commit that wrote the event.
        commit_id: commit::CommitId,
        /// The message's type name.
        type_name: String,
        /// The message's schema version.
        schema_version: event::SchemaVersion,
    },
    /// The stream was deleted. A deletion is terminal for its stream id: ignore every later message of the
    /// stream, as [`Dedupe`](crate::dedupe::Dedupe) does. An event the consumer has not seen can still
    /// arrive after it, from a relay instance that lost its lease or a late Kafka append.
    Deleted,
}

/// A message could not be decoded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    /// An attribute the message needs is absent.
    #[error("missing attribute {0}")]
    MissingHeader(wire::Attribute),
    /// An attribute's value is not in the format of [`wire`], or `specversion` is not
    /// [`SPEC_VERSION`](wire::SPEC_VERSION).
    #[error("malformed attribute {attribute}: {value:?}")]
    BadHeader {
        /// The attribute.
        attribute: wire::Attribute,
        /// Its value, percent-decoded on NATS when it could be.
        value: String,
    },
    /// The payload could not be decoded or upcast.
    #[error("could not decode the payload")]
    Codec(#[from] event::CodecError),
}

/// Decodes a message relayed over `binding` into an [`Envelope`] of the consumer's event type `T`.
///
/// - A message whose `type` is [`wire::STREAM_DELETED_TYPE`] is [`Body::Deleted`]; the payload is ignored.
/// - Otherwise the payload is decoded with [`Event::decode`](event::Event::decode) from the message's type
///   name and schema version. A type or version `T` does not know is [`Body::Unknown`]; the caller decides
///   whether to skip it or stop.
/// - A missing attribute is [`DecodeError::MissingHeader`]; an unparsable one, an empty `id`, or a
///   `specversion` other than [`wire::SPEC_VERSION`], is [`DecodeError::BadHeader`] with the value. The `id`
///   is required, as CloudEvents requires it, but not parsed: dedupe on the version.
pub fn decode<T: event::Event>(
    binding: wire::Binding,
    headers: &(impl Headers + ?Sized),
    payload: &[u8],
) -> Result<Envelope<T>, DecodeError> {
    let read = Reader { binding, headers };
    let spec_version = read.required(wire::Attribute::SpecVersion)?;
    if spec_version != wire::SPEC_VERSION {
        return Err(bad(wire::Attribute::SpecVersion, &spec_version));
    }
    let id = read.required(wire::Attribute::Id)?;
    if id.is_empty() {
        return Err(bad(wire::Attribute::Id, &id));
    }
    let source = read.required(wire::Attribute::Source)?;
    let source =
        wire::parse_source(&source).ok_or_else(|| bad(wire::Attribute::Source, &source))?;
    let stream_id = read.parse(wire::Attribute::Subject)?;
    let position = read.parse_with(wire::Attribute::Position, |value| {
        value.parse().ok().and_then(position::Position::new)
    })?;
    let type_name = read.required(wire::Attribute::Type)?;
    let correlation_id = read.optional(wire::Attribute::Correlation)?;
    let causation_id = read.optional(wire::Attribute::Causation)?;
    let trace = read.trace()?;

    let body = if type_name == wire::STREAM_DELETED_TYPE {
        Body::Deleted
    } else {
        let version = read.parse_with(wire::Attribute::Version, |value| {
            value.parse().ok().and_then(version::Version::new)
        })?;
        let commit_id = read.parse(wire::Attribute::Commit)?;
        let schema_version = read.parse_with(wire::Attribute::SchemaVersion, |value| {
            value.parse().ok().and_then(event::SchemaVersion::new)
        })?;

        match T::decode(&type_name, schema_version, payload)? {
            event::Decoded::Event(event) => Body::Event {
                version,
                commit_id,
                event,
            },
            // A `Decoded` variant added later is as unknown to this consumer as `Unknown` is.
            _ => Body::Unknown {
                version,
                commit_id,
                type_name: type_name.into_owned(),
                schema_version,
            },
        }
    };

    Ok(Envelope {
        stream_id,
        source,
        position,
        correlation_id,
        causation_id,
        trace,
        body,
    })
}

/// Reads attributes from headers of one binding.
struct Reader<'h, H: ?Sized> {
    binding: wire::Binding,
    headers: &'h H,
}

impl<'h, H: Headers + ?Sized> Reader<'h, H> {
    /// The attribute's value, decoded from its header; `None` when absent.
    fn value(&self, attribute: wire::Attribute) -> Result<Option<Cow<'h, str>>, DecodeError> {
        let Some(raw) = self.headers.get(attribute.header(self.binding)) else {
            return Ok(None);
        };

        match self.binding {
            wire::Binding::Nats => wire::percent_decode(raw)
                .map(Some)
                .ok_or_else(|| bad(attribute, raw)),
            _ => Ok(Some(Cow::Borrowed(raw))),
        }
    }

    fn required(&self, attribute: wire::Attribute) -> Result<Cow<'h, str>, DecodeError> {
        self.value(attribute)?
            .ok_or(DecodeError::MissingHeader(attribute))
    }

    fn parse<V: FromStr>(&self, attribute: wire::Attribute) -> Result<V, DecodeError> {
        self.parse_with(attribute, |value| value.parse().ok())
    }

    fn parse_with<V>(
        &self,
        attribute: wire::Attribute,
        parse: impl FnOnce(&str) -> Option<V>,
    ) -> Result<V, DecodeError> {
        let value = self.required(attribute)?;

        parse(&value).ok_or_else(|| bad(attribute, &value))
    }

    fn optional<V: FromStr>(&self, attribute: wire::Attribute) -> Result<Option<V>, DecodeError> {
        self.value(attribute)?
            .map(|value| value.parse().map_err(|_| bad(attribute, &value)))
            .transpose()
    }

    fn trace(&self) -> Result<Option<metadata::TraceContext>, DecodeError> {
        let Some(traceparent) = self.value(wire::Attribute::TraceParent)? else {
            return Ok(None);
        };
        if traceparent.is_empty() {
            return Err(bad(wire::Attribute::TraceParent, &traceparent));
        }

        let mut trace = metadata::TraceContext::new(traceparent.into_owned());
        trace.tracestate = self
            .value(wire::Attribute::TraceState)?
            .map(Cow::into_owned);
        Ok(Some(trace))
    }
}

fn bad(attribute: wire::Attribute, value: &str) -> DecodeError {
    DecodeError::BadHeader {
        attribute,
        value: value.to_owned(),
    }
}

#[cfg(feature = "kafka")]
fn kafka_header<'a>(
    mut headers: impl Iterator<Item = rdkafka::message::Header<'a, &'a [u8]>>,
    name: &str,
) -> Option<&'a str> {
    headers
        .find(|header| header.key.eq_ignore_ascii_case(name))
        .and_then(|header| header.value)
        .and_then(|value| std::str::from_utf8(value).ok())
}

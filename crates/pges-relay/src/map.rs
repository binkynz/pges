//! Turning a batch into messages: [`Raw`] forwards events as stored, [`Typed`] maps each category's events to
//! a public event type.

use std::{borrow::Cow, collections::BTreeMap, fmt};

use bytes::Bytes;

use pges_core::{category, event, position, stream};
use pges_subscribe::{batch, handler};

use crate::{message, wire};

/// The `content-type` both mappers send unless told otherwise.
pub const DEFAULT_CONTENT_TYPE: &str = "application/json";

/// Turns a batch into the messages to publish.
///
/// Mapping must be deterministic: the same event always gives the same message, so an instance that lost
/// its lease and its successor publish identical duplicates.
pub trait Mapper: Send {
    /// The batch's messages, in position order. An error stops the batch; nothing of it is published.
    fn messages(&mut self, batch: &batch::Batch)
    -> Result<Vec<message::OutboundMessage>, MapError>;
}

/// Forwards every event as stored: its type name, schema version and bytes. Stream deletions become
/// [`message::Kind::Deleted`] messages; other system events are skipped.
#[derive(Debug, Clone)]
pub struct Raw {
    content_type: String,
}

impl Raw {
    /// A mapper sending [`DEFAULT_CONTENT_TYPE`].
    pub fn new() -> Self {
        Self {
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        }
    }

    /// The `content-type` header of event messages.
    pub fn content_type(mut self, content_type: &str) -> Self {
        content_type.clone_into(&mut self.content_type);
        self
    }
}

impl Default for Raw {
    fn default() -> Self {
        Self::new()
    }
}

impl Mapper for Raw {
    fn messages(
        &mut self,
        batch: &batch::Batch,
    ) -> Result<Vec<message::OutboundMessage>, MapError> {
        let messages = batch
            .iter()
            .filter_map(|record| match record {
                batch::RawRecorded::Event(raw) => Some(stored_message(raw, &self.content_type)),
                batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
                    position,
                    stream_id,
                    category,
                }) => Some(deletion_message(
                    *position, *stream_id, *category, *category,
                )),
                _ => None,
            })
            .collect();

        Ok(messages)
    }
}

/// Maps each category's events to a public event type, registered per category with [`Typed::map`].
///
/// - An event of a category with no mapping fails the batch with [`MapError::Unmapped`], unless
///   [`Typed::raw_for_unmapped`] forwards such events as stored: nothing is dropped silently.
/// - An event type or schema version the mapping's input type does not know is skipped or fails the batch
///   with [`MapError::Decode`], following the subscription's
///   [`on_unknown`](pges_subscribe::subscription::Builder::on_unknown).
/// - Stream deletions become [`message::Kind::Deleted`] messages in the mapped category, unless
///   [`Typed::drop_deletions`] turns them off. Other system events are skipped.
pub struct Typed {
    mappings: BTreeMap<category::CategoryName, Mapping>,
    unmapped: Unmapped,
    deletions: Deletions,
    content_type: String,
}

impl Typed {
    /// A mapper with no mappings, failing on unmapped categories, forwarding deletions and sending
    /// [`DEFAULT_CONTENT_TYPE`].
    pub fn new() -> Self {
        Self {
            mappings: BTreeMap::new(),
            unmapped: Unmapped::Fail,
            deletions: Deletions::Forward,
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        }
    }

    /// Maps the events of `E`'s category with `f` to `Out`, published in `Out`'s category with `Out`'s type
    /// name, schema version and encoding. `f` returning `None` skips the event. A second mapping for the same
    /// category replaces the first.
    pub fn map<E: event::Event, Out: event::Event>(
        mut self,
        mut f: impl FnMut(&position::LogEvent<E>) -> Option<Out> + Send + 'static,
    ) -> Self {
        let () = E::__CHECK;
        let () = Out::__CHECK;

        let map: MapFn = Box::new(move |raw, on_unknown| {
            let Some(event) = decode::<E>(raw, on_unknown)? else {
                return Ok(None);
            };
            let Some(out) = f(&event) else {
                return Ok(None);
            };

            let mut data = Vec::new();
            out.encode(&mut data).map_err(|source| MapError::Encode {
                position: raw.position,
                source,
            })?;
            Ok(Some(Mapped {
                type_name: out.type_name(),
                schema_version: out.schema_version(),
                payload: Bytes::from(data),
            }))
        });
        self.mappings.insert(
            E::CATEGORY,
            Mapping {
                destination: Out::CATEGORY,
                map,
            },
        );
        self
    }

    /// Forwards events and deletions of categories with no mapping as stored, as [`Raw`] does, instead of
    /// failing the batch.
    pub fn raw_for_unmapped(mut self) -> Self {
        self.unmapped = Unmapped::Raw;
        self
    }

    /// Drops stream deletions instead of publishing them. By default they are published.
    ///
    /// A deletion is published for every deleted stream of a mapped category, also one whose events the
    /// mapping always skipped. Consumers then see the ids of streams that were never public. Drop deletions
    /// when stream ids must stay private.
    pub fn drop_deletions(mut self) -> Self {
        self.deletions = Deletions::Drop;
        self
    }

    /// The `content-type` header of event messages, mapped or forwarded as stored.
    ///
    /// It is one value for every mapping. When the mappings' output types use different codecs, some
    /// messages carry a wrong `content-type`; publish each codec's types through a relay of its own.
    pub fn content_type(mut self, content_type: &str) -> Self {
        content_type.clone_into(&mut self.content_type);
        self
    }

    fn destination(
        &self,
        category: category::CategoryName,
    ) -> Result<category::CategoryName, MapError> {
        match (self.mappings.get(&category), self.unmapped) {
            (Some(mapping), _) => Ok(mapping.destination),
            (None, Unmapped::Raw) => Ok(category),
            (None, Unmapped::Fail) => Err(MapError::Unmapped(category)),
        }
    }
}

impl Default for Typed {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Typed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mappings: BTreeMap<_, _> = self
            .mappings
            .iter()
            .map(|(source, mapping)| (source.as_str(), mapping.destination.as_str()))
            .collect();
        f.debug_struct("Typed")
            .field("mappings", &mappings)
            .field("unmapped", &self.unmapped)
            .field("deletions", &self.deletions)
            .field("content_type", &self.content_type)
            .finish()
    }
}

impl Mapper for Typed {
    fn messages(
        &mut self,
        batch: &batch::Batch,
    ) -> Result<Vec<message::OutboundMessage>, MapError> {
        let on_unknown = batch.on_unknown();
        let mut messages = Vec::with_capacity(batch.len());

        for record in batch.iter() {
            match record {
                batch::RawRecorded::Event(raw) => match self.mappings.get_mut(&raw.category) {
                    Some(mapping) => {
                        if let Some(mapped) = (mapping.map)(raw, on_unknown)? {
                            messages.push(event_message(
                                raw,
                                mapping.destination,
                                mapped.type_name,
                                mapped.schema_version,
                                mapped.payload,
                                &self.content_type,
                            ));
                        }
                    }
                    None if self.unmapped == Unmapped::Raw => {
                        messages.push(stored_message(raw, &self.content_type));
                    }
                    None => return Err(MapError::Unmapped(raw.category)),
                },
                batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
                    position,
                    stream_id,
                    category,
                }) if self.deletions == Deletions::Forward => {
                    let destination = self.destination(*category)?;
                    messages.push(deletion_message(
                        *position,
                        *stream_id,
                        *category,
                        destination,
                    ));
                }
                _ => {}
            }
        }

        Ok(messages)
    }
}

/// A batch could not be mapped. Every variant stops the subscription ([`handler::HandlerError::Fatal`]):
/// mapping the same events again gives the same result.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MapError {
    /// An event or deletion of a category the [`Typed`] mapper has no mapping for, without
    /// [`Typed::raw_for_unmapped`].
    #[error(
        "no mapping for category {0}; add one, or forward unmapped categories with raw_for_unmapped"
    )]
    Unmapped(category::CategoryName),
    /// An event could not be decoded as its mapping's input type: an unknown type or schema version under
    /// [`OnUnknown::Fail`](event::OnUnknown::Fail), or a codec or upcaster error.
    #[error("could not decode an event for its mapping")]
    Decode(#[source] batch::DecodeError),
    /// The value mapped from the event at `position` could not be encoded.
    #[error("could not encode the event mapped from position {position}")]
    Encode {
        /// The position of the event that was mapped.
        position: position::Position,
        /// The codec's error.
        #[source]
        source: event::CodecError,
    },
}

impl From<MapError> for handler::HandlerError {
    fn from(error: MapError) -> Self {
        Self::Fatal(Box::new(error))
    }
}

type MapFn =
    Box<dyn FnMut(&batch::RawEvent, event::OnUnknown) -> Result<Option<Mapped>, MapError> + Send>;

struct Mapping {
    destination: category::CategoryName,
    map: MapFn,
}

struct Mapped {
    type_name: &'static str,
    schema_version: event::SchemaVersion,
    payload: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unmapped {
    Fail,
    Raw,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Deletions {
    Forward,
    Drop,
}

/// `raw` decoded as `E`; `None` for an unknown type under [`event::OnUnknown::Skip`].
fn decode<E: event::Event>(
    raw: &batch::RawEvent,
    on_unknown: event::OnUnknown,
) -> Result<Option<position::LogEvent<E>>, MapError> {
    let decoded = E::decode(&raw.type_name, raw.schema_version, &raw.data).map_err(|source| {
        MapError::Decode(batch::DecodeError::Codec {
            position: raw.position,
            source,
        })
    })?;

    match decoded {
        event::Decoded::Event(event) => Ok(Some(position::LogEvent::new(
            raw.position,
            stream::StreamEvent::new(
                raw.stream_id,
                raw.category,
                raw.version,
                raw.commit_id,
                raw.recorded_at,
                raw.metadata.clone(),
                event,
            ),
        ))),
        // A `Decoded` variant added later is treated like `Unknown`: skipped or failed, following
        // `on_unknown`, never dropped silently.
        _ if on_unknown == event::OnUnknown::Skip => Ok(None),
        event::Decoded::Unknown {
            type_name,
            schema_version,
        } => Err(MapError::Decode(batch::DecodeError::UnknownEvent {
            position: raw.position,
            type_name,
            schema_version,
        })),
        _ => Err(MapError::Decode(batch::DecodeError::UnknownEvent {
            position: raw.position,
            type_name: raw.type_name.to_string(),
            schema_version: raw.schema_version,
        })),
    }
}

/// An event forwarded as stored, in its own category.
fn stored_message(raw: &batch::RawEvent, content_type: &str) -> message::OutboundMessage {
    event_message(
        raw,
        raw.category,
        &raw.type_name,
        raw.schema_version,
        raw.data.clone(),
        content_type,
    )
}

fn event_message(
    raw: &batch::RawEvent,
    destination: category::CategoryName,
    type_name: &str,
    schema_version: event::SchemaVersion,
    payload: Bytes,
    content_type: &str,
) -> message::OutboundMessage {
    let id = wire::event_id(&raw.stream_id, raw.version);
    let mut headers = vec![
        (Cow::Borrowed(wire::ID), id.clone()),
        (Cow::Borrowed(wire::STREAM), raw.stream_id.to_string()),
        (Cow::Borrowed(wire::CATEGORY), raw.category.to_string()),
        (Cow::Borrowed(wire::VERSION), raw.version.to_string()),
        (Cow::Borrowed(wire::POSITION), raw.position.to_string()),
        (Cow::Borrowed(wire::COMMIT), raw.commit_id.to_string()),
        (
            Cow::Borrowed(wire::RECORDED_AT),
            wire::format_recorded_at(raw.recorded_at),
        ),
        (Cow::Borrowed(wire::TYPE), type_name.to_owned()),
        (
            Cow::Borrowed(wire::SCHEMA_VERSION),
            schema_version.to_string(),
        ),
        (Cow::Borrowed(wire::CONTENT_TYPE), content_type.to_owned()),
    ];
    if let Some(correlation) = raw.metadata.correlation_id {
        headers.push((Cow::Borrowed(wire::CORRELATION), correlation.to_string()));
    }
    if let Some(causation) = raw.metadata.causation_id {
        headers.push((Cow::Borrowed(wire::CAUSATION), causation.to_string()));
    }
    if let Some(trace) = &raw.metadata.trace {
        headers.push((Cow::Borrowed(wire::TRACEPARENT), trace.traceparent.clone()));
    }

    message::OutboundMessage {
        kind: message::Kind::Event,
        key: raw.stream_id,
        id,
        category: destination,
        position: raw.position,
        headers,
        payload,
    }
}

fn deletion_message(
    position: position::Position,
    stream_id: stream::StreamId,
    source: category::CategoryName,
    destination: category::CategoryName,
) -> message::OutboundMessage {
    let id = wire::deletion_id(&stream_id, position);

    message::OutboundMessage {
        kind: message::Kind::Deleted,
        key: stream_id,
        id: id.clone(),
        category: destination,
        position,
        headers: vec![
            (Cow::Borrowed(wire::ID), id),
            (Cow::Borrowed(wire::STREAM), stream_id.to_string()),
            (Cow::Borrowed(wire::CATEGORY), source.to_string()),
            (Cow::Borrowed(wire::POSITION), position.to_string()),
            (
                Cow::Borrowed(wire::TYPE),
                wire::STREAM_DELETED_TYPE.to_owned(),
            ),
        ],
        payload: Bytes::new(),
    }
}

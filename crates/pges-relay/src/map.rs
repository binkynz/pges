//! Turning a batch into messages: [`Raw`] forwards events as stored, [`Typed`] maps each category's events to
//! a public event type.

use std::{collections::BTreeMap, fmt};

use pges_core::{category, event, position, stream};
use pges_subscribe::{batch, handler};

use crate::message;

/// Turns a batch into the messages to publish.
///
/// Mapping must be deterministic: the same event always gives the same message, so an instance that lost
/// its lease and its successor publish identical duplicates.
pub trait Mapper: Send {
    /// The batch's messages, in position order. An error stops the batch; nothing of it is published.
    fn messages(&mut self, batch: &batch::Batch)
    -> Result<Vec<message::OutboundMessage>, MapError>;
}

/// What a mapper does with stream deletions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Deletions {
    /// Publish each as a deletion message ([`message::Body::Deleted`]).
    Forward,
    /// Publish nothing for them.
    Drop,
}

/// Forwards every event as stored: its type name, schema version and bytes, in its own category. Stream
/// deletions become [`message::Body::Deleted`] messages unless [`Raw::deletions`] drops them; other system
/// events are skipped.
///
/// The store does not record which codec wrote an event, so the `datacontenttype` is configured:
/// [`event::ContentType::JSON`] unless [`Raw::content_type`] sets another, and per category with
/// [`Raw::category_content_type`].
#[derive(Debug, Clone)]
pub struct Raw {
    content_type: event::ContentType,
    by_category: BTreeMap<category::CategoryName, event::ContentType>,
    deletions: Deletions,
}

impl Raw {
    /// A mapper labelling every event [`event::ContentType::JSON`] and forwarding deletions.
    pub fn new() -> Self {
        Self {
            content_type: event::ContentType::JSON,
            by_category: BTreeMap::new(),
            deletions: Deletions::Forward,
        }
    }

    /// The media type of events of categories without one of their own.
    ///
    /// # Errors
    ///
    /// [`ConfigError::StructuredContentType`] for an `application/cloudevents` media type.
    pub fn content_type(mut self, content_type: event::ContentType) -> Result<Self, ConfigError> {
        self.content_type = binary(content_type)?;
        Ok(self)
    }

    /// The media type of `category`'s events.
    ///
    /// # Errors
    ///
    /// [`ConfigError::StructuredContentType`] for an `application/cloudevents` media type.
    pub fn category_content_type(
        mut self,
        category: category::CategoryName,
        content_type: event::ContentType,
    ) -> Result<Self, ConfigError> {
        self.by_category.insert(category, binary(content_type)?);
        Ok(self)
    }

    /// What to do with stream deletions; [`Deletions::Forward`] by default.
    pub fn deletions(mut self, deletions: Deletions) -> Self {
        self.deletions = deletions;
        self
    }

    fn stored(&self, raw: &batch::RawEvent) -> message::OutboundMessage {
        let content_type = self
            .by_category
            .get(&raw.category)
            .unwrap_or(&self.content_type);

        message::OutboundMessage::stored(raw, content_type.clone())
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
                batch::RawRecorded::Event(raw) => Some(self.stored(raw)),
                batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
                    position,
                    stream_id,
                    category,
                }) if self.deletions == Deletions::Forward => Some(
                    message::OutboundMessage::deletion(*position, *stream_id, *category),
                ),
                _ => None,
            })
            .collect();

        Ok(messages)
    }
}

/// What a [`Typed`] mapper does with an event of a category it has no mapping for.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Unmapped {
    /// Fail the batch with [`MapError::Unmapped`].
    Fail,
    /// Forward it as stored, as the given [`Raw`] mapper does, with its media types. Deletions follow
    /// [`Typed::deletions`], not the `Raw` mapper's own setting.
    Raw(Raw),
}

/// Maps each category's events to a public event type, registered per category with [`Typed::map`].
///
/// - An event of a category with no mapping fails the batch with [`MapError::Unmapped`], unless
///   [`Unmapped::Raw`] forwards such events as stored: nothing is dropped silently.
/// - An event type or schema version the mapping's input type does not know is skipped or fails the batch
///   with [`MapError::Decode`], following the subscription's
///   [`on_unknown`](pges_subscribe::subscription::Builder::on_unknown).
/// - Stream deletions are dropped unless [`Typed::deletions`] forwards them, as a
///   [`message::Body::Deleted`] message in the mapped category. Other system events are skipped.
///
/// Deletions are dropped by default because one is published for every deleted stream of a mapped category,
/// also for a stream whose events the mapping always skipped: consumers would see the ids of streams that
/// were never public.
pub struct Typed {
    mappings: BTreeMap<category::CategoryName, Mapping>,
    unmapped: Unmapped,
    deletions: Deletions,
}

impl Typed {
    /// A mapper with no mappings, failing on unmapped categories and dropping deletions.
    pub fn new() -> Self {
        Self {
            mappings: BTreeMap::new(),
            unmapped: Unmapped::Fail,
            deletions: Deletions::Drop,
        }
    }

    /// Maps the events of `E`'s category with `f` to `Out`, published in `Out`'s category with `Out`'s type
    /// name, schema version, codec and [`CONTENT_TYPE`](event::Event::CONTENT_TYPE). `f` returning `None`
    /// skips the event.
    ///
    /// # Errors
    ///
    /// - [`ConfigError::DuplicateMapping`] when `E`'s category already has a mapping: one category has one
    ///   mapping.
    /// - [`ConfigError::StructuredContentType`] when `Out`'s content type is an `application/cloudevents`
    ///   media type.
    pub fn map<E: event::Event, Out: event::Event>(
        mut self,
        mut f: impl FnMut(&position::LogEvent<E>) -> Option<Out> + Send + 'static,
    ) -> Result<Self, ConfigError> {
        let () = E::__CHECK;
        let () = Out::__CHECK;
        if self.mappings.contains_key(&E::CATEGORY) {
            return Err(ConfigError::DuplicateMapping(E::CATEGORY));
        }
        binary(Out::CONTENT_TYPE)?;

        let map: MapFn = Box::new(move |raw, on_unknown| {
            let Some(event) = decode::<E>(raw, on_unknown)? else {
                return Ok(None);
            };
            let Some(out) = f(&event) else {
                return Ok(None);
            };

            message::OutboundMessage::mapped(raw, &out)
                .map(Some)
                .map_err(|source| MapError::Encode {
                    position: raw.position,
                    source,
                })
        });
        self.mappings.insert(
            E::CATEGORY,
            Mapping {
                destination: Out::CATEGORY,
                map,
            },
        );

        Ok(self)
    }

    /// What to do with events of categories with no mapping; [`Unmapped::Fail`] by default.
    pub fn unmapped(mut self, unmapped: Unmapped) -> Self {
        self.unmapped = unmapped;
        self
    }

    /// What to do with stream deletions, of mapped and unmapped categories alike; [`Deletions::Drop`] by
    /// default.
    pub fn deletions(mut self, deletions: Deletions) -> Self {
        self.deletions = deletions;
        self
    }

    fn destination(
        &self,
        category: category::CategoryName,
    ) -> Result<category::CategoryName, MapError> {
        match (self.mappings.get(&category), &self.unmapped) {
            (Some(mapping), _) => Ok(mapping.destination),
            (None, Unmapped::Raw(_)) => Ok(category),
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
                batch::RawRecorded::Event(raw) => {
                    match (self.mappings.get_mut(&raw.category), &self.unmapped) {
                        (Some(mapping), _) => {
                            if let Some(message) = (mapping.map)(raw, on_unknown)? {
                                messages.push(message);
                            }
                        }
                        (None, Unmapped::Raw(stored)) => messages.push(stored.stored(raw)),
                        (None, Unmapped::Fail) => return Err(MapError::Unmapped(raw.category)),
                    }
                }
                batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
                    position,
                    stream_id,
                    category,
                }) if self.deletions == Deletions::Forward => {
                    let destination = self.destination(*category)?;
                    messages.push(
                        message::OutboundMessage::deletion(*position, *stream_id, *category)
                            .with_destination(destination),
                    );
                }
                _ => {}
            }
        }

        Ok(messages)
    }
}

/// A mapper's configuration was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// [`Typed::map`] was given a second mapping for a category.
    #[error("category {0} already has a mapping")]
    DuplicateMapping(category::CategoryName),
    /// The media type starts with `application/cloudevents`: receivers would read the binary-mode message
    /// as a structured CloudEvent, its payload as the event's JSON envelope.
    #[error("{0} is a CloudEvents structured-mode media type; the relay publishes in binary mode")]
    StructuredContentType(event::ContentType),
}

/// `content_type`, unless it starts with `application/cloudevents` in any case: both bindings read such a
/// `content-type` (with a `+format` suffix or not) as structured content mode, and a receiver matching on the
/// prefix alone would also take `application/cloudevents-batch` and the like for it.
fn binary(content_type: event::ContentType) -> Result<event::ContentType, ConfigError> {
    const STRUCTURED: &str = "application/cloudevents";

    let structured = content_type
        .as_str()
        .get(..STRUCTURED.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(STRUCTURED));
    if structured {
        return Err(ConfigError::StructuredContentType(content_type));
    }

    Ok(content_type)
}

/// A batch could not be mapped. Every variant stops the subscription ([`handler::HandlerError::Fatal`]):
/// mapping the same events again gives the same result.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MapError {
    /// An event or deletion of a category the [`Typed`] mapper has no mapping for, under
    /// [`Unmapped::Fail`].
    #[error(
        "no mapping for category {0}; add one, or forward unmapped categories with Unmapped::Raw"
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

type MapFn = Box<
    dyn FnMut(
            &batch::RawEvent,
            event::OnUnknown,
        ) -> Result<Option<message::OutboundMessage>, MapError>
        + Send,
>;

struct Mapping {
    destination: category::CategoryName,
    map: MapFn,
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

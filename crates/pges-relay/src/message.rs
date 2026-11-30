//! What a mapper produces and a sink publishes.

use std::borrow::Cow;

use bytes::Bytes;

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_subscribe::batch;

use crate::wire;

/// One message to publish: the facts of one event or one stream deletion, as typed fields.
///
/// The wire form is derived from them, never stored: [`OutboundMessage::id`] is the message id, and
/// [`OutboundMessage::headers`] renders the [`wire`] contract for a binding, so a sink and a custom mapper
/// cannot disagree on it. A custom mapper builds messages with [`OutboundMessage::mapped`],
/// [`OutboundMessage::stored`] or [`OutboundMessage::deletion`], and adds only [`extensions`](Self::extensions)
/// of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutboundMessage {
    /// The stream: the message key, and the `subject` attribute. A stream's messages share it, so a broker
    /// keeps them in order.
    pub stream_id: stream::StreamId,
    /// The stream's category in the store, the `source` attribute; also when a typed mapper publishes the
    /// event as another type.
    pub source: category::CategoryName,
    /// The category the message is published under: the mapped type's in typed mode, the stream's
    /// otherwise. Sinks derive the topic or subject from it, and it is part of the [`id`](Self::id).
    pub destination: category::CategoryName,
    /// The event's position in the store's log.
    pub position: position::Position,
    /// The commit's correlation id, if it had one.
    pub correlation_id: Option<metadata::CorrelationId>,
    /// The commit's causation id, if it had one.
    pub causation_id: Option<metadata::CausationId>,
    /// The W3C trace context the commit was appended in, if it carried one.
    pub trace: Option<metadata::TraceContext>,
    /// What the message carries.
    pub body: Body,
    /// Extension attributes a custom mapper adds. The relay's mappers add none.
    pub extensions: Vec<wire::Extension>,
}

/// What an [`OutboundMessage`] carries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Body {
    /// An event, with its encoded payload.
    Event {
        /// The event's version in its stream.
        version: version::Version,
        /// The commit that wrote the event.
        commit_id: commit::CommitId,
        /// The type name: as stored, or the mapped type's.
        type_name: Cow<'static, str>,
        /// The payload's schema version.
        schema_version: event::SchemaVersion,
        /// The payload's media type.
        content_type: event::ContentType,
        /// The encoded event.
        payload: Bytes,
    },
    /// The stream was deleted. The message has no data.
    Deleted,
}

impl OutboundMessage {
    /// `raw` forwarded as stored: its type name, schema version and bytes, in its own category, labelled with
    /// `content_type`.
    pub fn stored(raw: &batch::RawEvent, content_type: event::ContentType) -> Self {
        let body = Body::Event {
            version: raw.version,
            commit_id: raw.commit_id,
            type_name: Cow::Owned(raw.type_name.to_string()),
            schema_version: raw.schema_version,
            content_type,
            payload: raw.data.clone(),
        };

        Self::of(raw, raw.category, body)
    }

    /// `raw` published as `out`: in `Out`'s category, with `out`'s type name and schema version, encoded with
    /// `Out`'s codec and labelled with [`Out::CONTENT_TYPE`](event::Event::CONTENT_TYPE).
    ///
    /// # Errors
    ///
    /// The codec's error when `out` cannot be encoded.
    pub fn mapped<Out: event::Event>(
        raw: &batch::RawEvent,
        out: &Out,
    ) -> Result<Self, event::CodecError> {
        let mut payload = Vec::new();
        out.encode(&mut payload)?;
        let body = Body::Event {
            version: raw.version,
            commit_id: raw.commit_id,
            type_name: Cow::Borrowed(out.type_name()),
            schema_version: out.schema_version(),
            content_type: Out::CONTENT_TYPE,
            payload: Bytes::from(payload),
        };

        Ok(Self::of(raw, Out::CATEGORY, body))
    }

    /// The deletion of `stream_id`, a stream of `source`, at `position`, published under `source`. Change the
    /// destination with [`with_destination`](Self::with_destination).
    pub fn deletion(
        position: position::Position,
        stream_id: stream::StreamId,
        source: category::CategoryName,
    ) -> Self {
        Self {
            stream_id,
            source,
            destination: source,
            position,
            correlation_id: None,
            causation_id: None,
            trace: None,
            body: Body::Deleted,
            extensions: Vec::new(),
        }
    }

    /// The message published under `destination`.
    #[must_use]
    pub fn with_destination(mut self, destination: category::CategoryName) -> Self {
        self.destination = destination;
        self
    }

    /// The message id, the `id` attribute: [`wire::MessageId::event`] or [`wire::MessageId::deletion`].
    pub fn id(&self) -> wire::MessageId {
        match &self.body {
            Body::Event { version, .. } => {
                wire::MessageId::event(self.destination, self.stream_id, *version)
            }
            Body::Deleted => {
                wire::MessageId::deletion(self.destination, self.stream_id, self.position)
            }
        }
    }

    /// The payload: the encoded event, empty for a deletion.
    pub fn payload(&self) -> &[u8] {
        match &self.body {
            Body::Event { payload, .. } => payload,
            Body::Deleted => &[],
        }
    }

    /// The message's CloudEvents attributes, by name, with their values in canonical string form, in the
    /// order of [`wire::Attribute::ALL`] and then the extensions. A sink for a protocol other than Kafka and
    /// NATS maps them to its own binding.
    pub fn attributes(&self) -> Vec<(&str, Cow<'_, str>)> {
        self.fields()
            .into_iter()
            .map(|(name, value)| (name.attribute_name(), value))
            .collect()
    }

    /// The message's headers on `binding`: each attribute's header name and its encoded value, in the
    /// order of [`attributes`](Self::attributes). The data is the [`payload`](Self::payload).
    pub fn headers(&self, binding: wire::Binding) -> Vec<(Cow<'_, str>, Cow<'_, str>)> {
        self.fields()
            .into_iter()
            .map(|(name, value)| {
                let header = name.header(binding);
                let value = match binding {
                    wire::Binding::Nats => match value {
                        Cow::Borrowed(value) => wire::percent_encode(value),
                        Cow::Owned(value) => Cow::Owned(wire::percent_encode(&value).into_owned()),
                    },
                    _ => value,
                };
                (header, value)
            })
            .collect()
    }

    fn of(raw: &batch::RawEvent, destination: category::CategoryName, body: Body) -> Self {
        Self {
            stream_id: raw.stream_id,
            source: raw.category,
            destination,
            position: raw.position,
            correlation_id: raw.metadata.correlation_id,
            causation_id: raw.metadata.causation_id,
            trace: raw.metadata.trace.clone(),
            body,
            extensions: Vec::new(),
        }
    }

    /// Every attribute the message has, with its canonical value.
    fn fields(&self) -> Vec<(Name<'_>, Cow<'_, str>)> {
        use wire::Attribute as A;

        let mut fields = Vec::with_capacity(15 + self.extensions.len());
        fields.push((
            Name::Attribute(A::SpecVersion),
            Cow::Borrowed(wire::SPEC_VERSION),
        ));
        fields.push((Name::Attribute(A::Id), Cow::Owned(self.id().to_string())));
        fields.push((
            Name::Attribute(A::Source),
            Cow::Owned(wire::source(self.source)),
        ));
        match &self.body {
            Body::Event {
                type_name,
                content_type,
                commit_id,
                ..
            } => {
                fields.push((Name::Attribute(A::Type), Cow::Borrowed(type_name.as_ref())));
                fields.push((
                    Name::Attribute(A::Subject),
                    Cow::Owned(self.stream_id.to_string()),
                ));
                fields.push((
                    Name::Attribute(A::Time),
                    Cow::Owned(wire::format_time(commit_id.recorded_at())),
                ));
                fields.push((
                    Name::Attribute(A::DataContentType),
                    Cow::Borrowed(content_type.as_str()),
                ));
            }
            Body::Deleted => {
                fields.push((
                    Name::Attribute(A::Type),
                    Cow::Borrowed(wire::STREAM_DELETED_TYPE),
                ));
                fields.push((
                    Name::Attribute(A::Subject),
                    Cow::Owned(self.stream_id.to_string()),
                ));
            }
        }
        fields.push((
            Name::Attribute(A::Position),
            Cow::Owned(self.position.to_string()),
        ));
        if let Body::Event {
            version,
            commit_id,
            schema_version,
            ..
        } = &self.body
        {
            fields.push((Name::Attribute(A::Version), Cow::Owned(version.to_string())));
            fields.push((
                Name::Attribute(A::Commit),
                Cow::Owned(commit_id.to_string()),
            ));
            fields.push((
                Name::Attribute(A::SchemaVersion),
                Cow::Owned(schema_version.to_string()),
            ));
        }
        if let Some(correlation) = self.correlation_id {
            fields.push((
                Name::Attribute(A::Correlation),
                Cow::Owned(correlation.to_string()),
            ));
        }
        if let Some(causation) = self.causation_id {
            fields.push((
                Name::Attribute(A::Causation),
                Cow::Owned(causation.to_string()),
            ));
        }
        if let Some(trace) = &self.trace {
            fields.push((
                Name::Attribute(A::TraceParent),
                Cow::Borrowed(trace.traceparent.as_str()),
            ));
            if let Some(state) = &trace.tracestate {
                fields.push((
                    Name::Attribute(A::TraceState),
                    Cow::Borrowed(state.as_str()),
                ));
            }
        }
        for extension in &self.extensions {
            fields.push((
                Name::Extension(extension.name()),
                Cow::Borrowed(extension.value()),
            ));
        }

        fields
    }
}

/// An attribute's name: one of the relay's, or a mapper's extension.
enum Name<'a> {
    Attribute(wire::Attribute),
    Extension(&'a wire::ExtensionName),
}

impl<'a> Name<'a> {
    fn attribute_name(&self) -> &'a str {
        match self {
            Self::Attribute(attribute) => attribute.name(),
            Self::Extension(name) => name.as_str(),
        }
    }

    fn header(&self, binding: wire::Binding) -> Cow<'a, str> {
        match self {
            Self::Attribute(attribute) => Cow::Borrowed(attribute.header(binding)),
            Self::Extension(name) => Cow::Owned(format!("{}{name}", binding.prefix())),
        }
    }
}

//! What a mapper produces and a sink publishes.

use std::borrow::Cow;

use bytes::Bytes;

use pges_core::{category, position, stream};

/// What an [`OutboundMessage`] carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Kind {
    /// An event, with its encoded payload.
    Event,
    /// The stream was deleted; the payload is empty.
    Deleted,
}

/// One message to publish, following the [`wire`](crate::wire) contract.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutboundMessage {
    /// What the message carries.
    pub kind: Kind,
    /// The message key: the stream id, so a stream's messages stay in order on the broker.
    pub key: stream::StreamId,
    /// The message id: [`wire::event_id`](crate::wire::event_id) or
    /// [`wire::deletion_id`](crate::wire::deletion_id).
    pub id: String,
    /// The destination category: the mapped type's category in typed mode, the stream's category otherwise.
    /// Sinks derive the topic or subject from it.
    pub category: category::CategoryName,
    /// The event's position in the store's log.
    pub position: position::Position,
    /// Header names and values, in a fixed order. The [`wire`](crate::wire) names are borrowed; a custom
    /// mapper may add names chosen at run time.
    pub headers: Vec<(Cow<'static, str>, String)>,
    /// The encoded event; empty for [`Kind::Deleted`].
    pub payload: Bytes,
}

impl OutboundMessage {
    /// A message with the given fields, for a custom [`Mapper`](crate::map::Mapper) or a sink's tests. The
    /// caller follows the [`wire`](crate::wire) contract for `id` and `headers`.
    pub fn new(
        kind: Kind,
        key: stream::StreamId,
        id: String,
        category: category::CategoryName,
        position: position::Position,
        headers: Vec<(Cow<'static, str>, String)>,
        payload: Bytes,
    ) -> Self {
        Self {
            kind,
            key,
            id,
            category,
            position,
            headers,
            payload,
        }
    }
}

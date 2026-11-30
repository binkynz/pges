//! Where messages go: the [`Sink`] trait a broker implements.

use std::future::Future;

use pges_subscribe::handler;

use crate::{message, wire};

/// Publishes messages to a destination and returns once every one is acknowledged.
///
/// A sink must keep each stream's messages gapless: after a failure, no later message of a stream is
/// acknowledged before an earlier one that failed. The relay retries the whole batch.
///
/// A sink refuses a batch with a header name [`wire::is_valid_header_name`] rejects, as
/// [`SinkError::Fatal`], before it publishes any of it.
pub trait Sink: Send {
    /// Publishes `messages` in order and waits for every acknowledgement. An error means the batch is
    /// not known to be published; the relay fails it and it is retried from the checkpoint.
    fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> impl Future<Output = Result<(), SinkError>> + Send;
}

/// Why a sink could not publish.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SinkError {
    /// Worth retrying: a timeout, an unavailable broker.
    #[error("transient sink error")]
    Transient(#[source] handler::BoxError),
    /// Retrying cannot help.
    #[error("fatal sink error")]
    Fatal(#[source] handler::BoxError),
}

impl From<SinkError> for handler::HandlerError {
    fn from(error: SinkError) -> Self {
        match error {
            SinkError::Transient(source) => Self::Transient(source),
            SinkError::Fatal(source) => Self::Fatal(source),
        }
    }
}

/// [`SinkError::Fatal`] when a message of the batch has a header name no sink can send.
pub(crate) fn check_header_names(messages: &[message::OutboundMessage]) -> Result<(), SinkError> {
    let invalid = messages
        .iter()
        .flat_map(|message| &message.headers)
        .find(|(name, _)| !wire::is_valid_header_name(name));

    match invalid {
        Some((name, _)) => Err(SinkError::Fatal(Box::new(InvalidHeaderName(
            name.to_string(),
        )))),
        None => Ok(()),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid header name {0:?}: visible ASCII without ':' only")]
pub(crate) struct InvalidHeaderName(pub(crate) String);

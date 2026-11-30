//! Where messages go: the [`Sink`] trait a broker implements.

use std::future::Future;

use pges_subscribe::handler;

use crate::message;

/// A boxed error from a sink.
pub type BoxError = handler::BoxError;

/// Publishes messages to a destination and returns once every one is acknowledged.
///
/// A sink must keep each stream's messages gapless: after a failure, no later message of a stream is
/// acknowledged before an earlier one that failed. The relay retries the whole batch.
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
    Transient(#[source] BoxError),
    /// Retrying cannot help.
    #[error("fatal sink error")]
    Fatal(#[source] BoxError),
}

impl From<SinkError> for handler::HandlerError {
    fn from(error: SinkError) -> Self {
        match error {
            SinkError::Transient(source) => Self::Transient(source),
            SinkError::Fatal(source) => Self::Fatal(source),
        }
    }
}

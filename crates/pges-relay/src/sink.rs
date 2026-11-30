//! Where messages go: the [`Sink`] trait a broker implements.

use std::future::Future;
#[cfg(feature = "testing")]
use std::sync::{Arc, Mutex, MutexGuard};

use pges_subscribe::handler;

use crate::message;

/// Publishes messages to a destination and returns once every one is acknowledged.
///
/// A sink must keep each stream's messages gapless: after a failure, no later message of a stream is
/// acknowledged before an earlier one that failed. The relay retries the whole batch.
///
/// A sink writes each message in the [`wire`](crate::wire) contract: for a Kafka- or NATS-like protocol
/// [`OutboundMessage::headers`](message::OutboundMessage::headers) and
/// [`payload`](message::OutboundMessage::payload) render it; for another protocol
/// [`attributes`](message::OutboundMessage::attributes) gives the CloudEvents attributes to map.
pub trait Sink: Send {
    /// Publishes `messages` in order and waits for every acknowledgement. An error means the batch is
    /// not known to be published; the relay fails it and it is retried from the checkpoint.
    fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> impl Future<Output = Result<(), PublishError>> + Send;
}

/// Why a sink could not publish a batch.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PublishError {
    /// Worth retrying: a timeout, an unavailable broker.
    #[error("transient publish error")]
    Transient(#[source] handler::BoxError),
    /// Retrying cannot help.
    #[error("fatal publish error")]
    Fatal(#[source] handler::BoxError),
}

impl From<PublishError> for handler::HandlerError {
    fn from(error: PublishError) -> Self {
        match error {
            PublishError::Transient(source) => Self::Transient(source),
            PublishError::Fatal(source) => Self::Fatal(source),
        }
    }
}

/// A sink that keeps what it is given in memory, to test a mapper or a [`Relay`](crate::Relay) without a
/// broker (feature `testing`).
///
/// Clones share one record, so a test keeps a clone while the relay owns the other. Like any sink it is
/// gapless: [`fail_after`](Self::fail_after) records a prefix of the next batch, never a message after a
/// skipped one.
#[cfg(feature = "testing")]
#[derive(Debug, Clone, Default)]
pub struct Memory {
    state: Arc<Mutex<MemoryState>>,
}

#[cfg(feature = "testing")]
impl Memory {
    /// An empty sink that accepts everything.
    pub fn new() -> Self {
        Self::default()
    }

    /// Every message accepted so far, in order.
    pub fn published(&self) -> Vec<message::OutboundMessage> {
        self.lock().published.clone()
    }

    /// Makes the next publish accept its first `n` messages and then fail with `error`. Later publishes
    /// succeed.
    pub fn fail_after(&self, n: usize, error: PublishError) {
        self.lock().failure = Some((n, error));
    }

    fn lock(&self) -> MutexGuard<'_, MemoryState> {
        // A poisoned lock only means another test thread panicked; the record is still usable.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(feature = "testing")]
impl Sink for Memory {
    async fn publish(&mut self, messages: &[message::OutboundMessage]) -> Result<(), PublishError> {
        let mut state = self.lock();
        match state.failure.take() {
            Some((n, error)) => {
                state.published.extend(messages.iter().take(n).cloned());
                Err(error)
            }
            None => {
                state.published.extend_from_slice(messages);
                Ok(())
            }
        }
    }
}

#[cfg(feature = "testing")]
#[derive(Debug, Default)]
struct MemoryState {
    published: Vec<message::OutboundMessage>,
    failure: Option<(usize, PublishError)>,
}

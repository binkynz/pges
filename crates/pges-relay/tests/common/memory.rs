//! A sink that keeps its messages in memory, so a handler and a mapper are tested without a broker.

use std::sync::{Arc, Mutex, MutexGuard};

use pges_relay::{message, sink};

#[derive(Debug, Default)]
struct State {
    published: Vec<message::OutboundMessage>,
    failure: Option<(usize, sink::SinkError)>,
}

/// Records what it is given. Clones share one record, so a test keeps a clone while the relay owns the
/// other.
#[derive(Debug, Clone, Default)]
pub struct MemorySink {
    state: Arc<Mutex<State>>,
}

impl MemorySink {
    /// An empty sink that accepts everything.
    pub fn new() -> Self {
        Self::default()
    }

    /// Every message accepted so far, in order.
    pub fn published(&self) -> Vec<message::OutboundMessage> {
        self.lock().published.clone()
    }

    /// Makes the next publish accept its first `n` messages and then fail with `error`, like a gapless
    /// sink: the messages after the failure are not recorded. Later publishes succeed.
    pub fn fail_after(&self, n: usize, error: sink::SinkError) {
        self.lock().failure = Some((n, error));
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A poisoned lock only means another test thread panicked; the record is still usable.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl sink::Sink for MemorySink {
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::SinkError> {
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

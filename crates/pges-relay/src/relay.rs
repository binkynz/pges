//! The relay: a subscription handler that maps each batch and publishes it to a sink.

use pges_subscribe::{batch, handler};

use crate::{map, sink};

/// A [`Handler`](handler::Handler) that maps a batch with `M`, publishes the messages to `S` and returns
/// `Ok` once every one is acknowledged, so the subscription checkpoints only after the broker has the
/// batch. A crash before the checkpoint republishes it: delivery is at least once.
#[derive(Debug)]
pub struct Relay<S, M> {
    sink: S,
    mapper: M,
}

impl<S, M> Relay<S, M> {
    /// A relay publishing what `mapper` makes of each batch to `sink`.
    pub fn new(sink: S, mapper: M) -> Self {
        Self { sink, mapper }
    }
}

impl<S: sink::Sink, M: map::Mapper> handler::Handler for Relay<S, M> {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let messages = self.mapper.messages(batch)?;
        if messages.is_empty() {
            return Ok(());
        }
        self.sink.publish(&messages).await?;

        Ok(())
    }
}

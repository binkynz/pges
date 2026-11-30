#![doc = include_str!("../README.md")]
//!
//! ## Contents
//!
//! - [`Relay`] is the subscription handler tying a mapper to a sink.
//! - [`map`] turns a batch into messages: [`map::Raw`] forwards events as stored, [`map::Typed`] maps each
//!   category's events to a public event type.
//! - [`message::OutboundMessage`] is one message to publish, as typed fields; [`wire`] renders it.
//! - [`sink::Sink`] publishes messages.
//! - `kafka::KafkaSink` publishes to Kafka (feature `kafka`).
//! - `nats::NatsSink` publishes to NATS JetStream (feature `nats`).
//! - [`consume::decode`] reads a relayed message into a typed [`consume::Envelope`]; [`dedupe::Dedupe`] drops
//!   repeated deliveries.
//! - [`wire`] is the message contract: CloudEvents 1.0 in binary content mode, on the Kafka and NATS
//!   bindings.
//! - Feature `testing`: `sink::Memory`, a sink that records what it is given, for tests of a mapper or a
//!   handler without a broker.

pub mod consume;
pub mod dedupe;
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod map;
pub mod message;
#[cfg(feature = "nats")]
pub mod nats;
pub mod sink;
pub mod wire;

#[doc(hidden)]
#[path = "private.rs"]
pub mod __private;

use pges_subscribe::{batch, handler};

/// A [`Handler`](handler::Handler) that maps each batch with `M`, publishes the messages to `S` and returns
/// `Ok` once every one is acknowledged, so the subscription checkpoints only after the broker has the
/// batch. A crash before the checkpoint republishes it: delivery is at least once.
#[derive(Debug)]
pub struct Relay<M, S> {
    mapper: M,
    sink: S,
}

impl<M, S> Relay<M, S> {
    /// A relay publishing what `mapper` makes of each batch to `sink`.
    pub fn new(mapper: M, sink: S) -> Self {
        Self { mapper, sink }
    }

    /// The mapper.
    pub fn mapper(&self) -> &M {
        &self.mapper
    }

    /// The sink.
    pub fn sink(&self) -> &S {
        &self.sink
    }

    /// The mapper and the sink.
    pub fn into_parts(self) -> (M, S) {
        (self.mapper, self.sink)
    }
}

impl<M: map::Mapper, S: sink::Sink> handler::Handler for Relay<M, S> {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let messages = self.mapper.messages(batch)?;
        if messages.is_empty() {
            return Ok(());
        }
        self.sink.publish(&messages).await?;

        Ok(())
    }
}

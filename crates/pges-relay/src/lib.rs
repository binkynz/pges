#![doc = include_str!("../README.md")]
//!
//! ## Contents
//!
//! - [`map`] turns a batch into messages: [`map::Raw`] forwards events as stored, [`map::Typed`] maps each
//!   category's events to a public event type.
//! - [`message::OutboundMessage`] is one message to publish: key, id, destination category, headers and
//!   payload.
//! - [`sink::Sink`] publishes messages; [`memory::MemorySink`] keeps them in memory for tests.
//! - [`relay::Relay`] is the subscription handler tying a mapper to a sink.
//! - [`wire`] is the message contract: header names, message ids and value formats.

pub mod map;
pub mod memory;
pub mod message;
pub mod relay;
pub mod sink;
pub mod wire;

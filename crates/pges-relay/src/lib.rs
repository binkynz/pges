#![doc = include_str!("../README.md")]
//!
//! ## Contents
//!
//! - [`map`] turns a batch into messages: [`map::Raw`] forwards events as stored, [`map::Typed`] maps each
//!   category's events to a public event type.
//! - [`message::OutboundMessage`] is one message to publish: key, id, destination category, headers and
//!   payload.
//! - [`wire`] is the message contract: header names, message ids and value formats.

pub mod map;
pub mod message;
pub mod wire;

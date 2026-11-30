//! Fixtures shared by the integration tests.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod memory;
#[cfg(feature = "nats")]
pub mod nats;
pub mod recovery;

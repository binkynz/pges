//! Support for the runnable examples in `examples/examples/`: the shop they all model ([`shop`]), a ready
//! store with the sequencer running ([`harness`]), a scratch database for each run ([`database`]), a
//! NATS server for the relay example ([`nats`]), and waiting with a time limit ([`wait`]).
//!
//! Run an example with `cargo run -p pges-examples --example <name>`. `cargo test -p pges-examples` runs
//! them all.

pub mod database;
pub mod harness;
pub mod nats;
pub mod shop;
pub mod wait;

// The workspace README is outside every published crate's package, so it is tested here, in a crate that is
// never published.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct WorkspaceReadmeDoctests;

/// Sends `tracing` output to stderr, filtered by `RUST_LOG` (default `warn`). Does nothing if a subscriber is
/// already installed.
pub fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    let _ =
        tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).try_init();
}

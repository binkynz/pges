#![doc = include_str!("../README.md")]
//!
//! ## Contents
//!
//! - [`store::Store`] opens a store, appends, reads streams and loads aggregates. Commit ids are generated
//!   on the client, so a retry of an append that already committed returns its original result.
//! - [`store::Store::handle`] handles a command ([`command`]): it loads an aggregate, decides on its state
//!   and appends the result, and loads and decides again after a version conflict.
//! - [`unit_of_work::UnitOfWork`] puts appends to several streams, deletions and the caller's own writes in
//!   one transaction.
//! - [`migrate`] holds the embedded, checksummed migrations and the runner that applies them and creates
//!   stores.
//! - [`admin::Admin`] registers categories, keeps their partitions ahead of time, applies each category's
//!   [`retention::Retention`] and records the store's writer limits ([`limit`]). It also freezes closed
//!   partitions and reports how far each is from transaction id wraparound ([`freeze`]).
//! - [`store::Store::delete_stream`] deletes a stream and its events, for the exceptions where personal data
//!   cannot be crypto-shredded.
//! - [`ambient::scope`] sets request metadata (correlation, actor, trace) once, for every append inside it.
//!
//! Every statement uses qualified names built once per store, so the connection's `search_path` does not
//! matter. Errors are one enum per operation; database errors are wrapped in [`error::DbError`].
#![cfg_attr(docsrs, feature(doc_cfg))]

/// A named point where a test can make this process fail, through the `fail` crate (feature `failpoints`):
/// `fail::cfg("<name>", "panic")` crashes the task that reaches it. Without the feature it expands to nothing.
/// docs/testing.md (Faults) lists the points.
#[cfg(feature = "failpoints")]
macro_rules! fail_point {
    ($name:literal) => {
        ::fail::fail_point!($name)
    };
}

#[cfg(not(feature = "failpoints"))]
macro_rules! fail_point {
    ($name:literal) => {};
}

pub mod admin;
pub mod ambient;
pub mod append;
pub mod command;
pub mod delete;
pub mod error;
pub mod freeze;
pub mod limit;
pub mod load;
pub mod lock;
pub mod migrate;
pub mod read;
pub mod retention;
#[doc(hidden)]
pub mod sql;
pub mod store;
pub mod unit_of_work;

mod catalog;
mod ident;
mod route;

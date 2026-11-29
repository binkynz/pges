//! A subscription's configuration, as the engine reads it, and its handler.

use std::{sync::Arc, time::Duration};

use pges_core::{category, event};
use pges_postgres::store;

use crate::{handler, read, replica, subscription};

/// A subscription's options, grouped by the part of the engine that reads them.
pub(super) struct Setup {
    pub(super) target: Target,
    pub(super) starting: Starting,
    pub(super) paging: Paging,
    pub(super) leasing: Leasing,
    pub(super) pacing: Pacing,
    pub(super) connections: Connections,
}

/// What a subscription reads, and the rows it keeps its state in.
pub(super) struct Target {
    pub(super) store: store::Store,
    pub(super) name: subscription::SubscriptionName,
    pub(super) categories: Vec<category::CategoryName>,
    pub(super) scope: read::Scope,
    pub(super) shards: subscription::Shards,
}

/// Where a new subscription starts, and where a changed definition restarts it.
pub(super) struct Starting {
    pub(super) start: subscription::Start,
    pub(super) redefine: Option<subscription::Start>,
}

/// How each page is read, and how long it waits for a commit that is sequenced but not yet visible.
pub(super) struct Paging {
    pub(super) batch_size: u32,
    pub(super) on_unknown: event::OnUnknown,
    pub(super) missing_commit_timeout: Duration,
}

/// How long a lease lasts, and how often a standby tries to take one.
pub(super) struct Leasing {
    pub(super) lease: Duration,
    pub(super) acquire_interval: Duration,
}

/// How a term loop waits: before retrying a handler, after a retried error, and for its waker.
#[derive(Clone, Copy)]
pub(super) struct Pacing {
    pub(super) retry: subscription::RetryPolicy,
    pub(super) retry_interval: Duration,
    pub(super) max_idle: Duration,
}

/// The connections a subscription needs and may read from.
pub(super) struct Connections {
    /// The fewest connections the store's pool must allow.
    pub(super) pool_needs: u32,
    pub(super) replica: Option<replica::Replica>,
}

impl Connections {
    /// A new replica reader for one term loop: an unsharded subscription, or one shard of a sharded one.
    /// Each starts without a target, so its first read waits for the primary's insert position.
    pub(super) fn replica(&self) -> Option<replica::Reader> {
        self.replica.clone().map(replica::Reader::new)
    }
}

pub(super) enum Delivery {
    Pg(Box<dyn handler::DynPgHandler>),
    External(Box<dyn handler::DynHandler>),
    /// One handler for the shards an instance holds, called by one shard at a time.
    Shared(Shared),
}

#[derive(Clone)]
pub(super) enum Shared {
    Pg(Arc<tokio::sync::Mutex<Box<dyn handler::DynPgHandler>>>),
    External(Arc<tokio::sync::Mutex<Box<dyn handler::DynHandler>>>),
}

impl Delivery {
    /// The handler, to share between the shards of an instance.
    pub(super) fn into_shared(self) -> Shared {
        match self {
            Self::Pg(handler) => Shared::Pg(Arc::new(tokio::sync::Mutex::new(handler))),
            Self::External(handler) => Shared::External(Arc::new(tokio::sync::Mutex::new(handler))),
            Self::Shared(shared) => shared,
        }
    }
}

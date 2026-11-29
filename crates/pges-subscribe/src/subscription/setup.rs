//! A subscription's configuration, as the engine reads it, and its handler.

use std::{sync::Arc, time::Duration};

use pges_core::{category, event};
use pges_postgres::store;

use crate::{handler, read, replica, subscription};

pub(super) struct Setup {
    pub(super) store: store::Store,
    pub(super) name: subscription::SubscriptionName,
    pub(super) categories: Vec<category::CategoryName>,
    pub(super) scope: read::Scope,
    pub(super) shards: subscription::Shards,
    pub(super) start: subscription::Start,
    pub(super) redefine: Option<subscription::Start>,
    pub(super) lease: Duration,
    pub(super) batch_size: u32,
    pub(super) on_unknown: event::OnUnknown,
    pub(super) retry: subscription::RetryPolicy,
    pub(super) acquire_interval: Duration,
    pub(super) retry_interval: Duration,
    pub(super) max_idle: Duration,
    pub(super) missing_commit_timeout: Duration,
    /// The fewest connections the store's pool must allow.
    pub(super) pool_needs: u32,
    pub(super) replica: Option<replica::Replica>,
}

impl Setup {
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

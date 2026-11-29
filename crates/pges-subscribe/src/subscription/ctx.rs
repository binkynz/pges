//! The context every part of the engine shares: the pool, and the statements of one subscription's rows.

use std::{sync::Arc, time::Duration};

use sqlx::{PgPool, postgres::types::PgInterval};
use uuid::Uuid;

use crate::sql;

use super::{lease, setup};

/// The subscription rows' statements, bound to one name and lease owner.
#[derive(Clone)]
pub(super) struct Ctx {
    pub(super) pool: PgPool,
    pub(super) sql: Arc<sql::Statements>,
    pub(super) store: pges_core::store::StoreName,
    pub(super) name: String,
    pub(super) owner: Uuid,
    /// The requested number of shards.
    pub(super) shards: i16,
    pub(super) lease: Duration,
    pub(super) interval: PgInterval,
    /// The TCP settings of a `run_pg` batch's session, from the lease ([`lease::Keepalive::for_lease`]).
    pub(super) keepalive: lease::Keepalive,
}

impl Ctx {
    pub(super) fn new(setup: &setup::Setup) -> Self {
        Self {
            pool: setup.store.pool().clone(),
            sql: Arc::new(sql::Statements::new(pges_postgres::sql::store_name(
                &setup.store,
            ))),
            store: setup.store.name().clone(),
            name: setup.name.as_str().to_owned(),
            owner: Uuid::now_v7(),
            shards: setup.shards.to_i16(),
            lease: setup.lease,
            interval: interval(setup.lease),
            keepalive: lease::Keepalive::for_lease(setup.lease),
        }
    }
}

pub(super) fn interval(duration: Duration) -> PgInterval {
    PgInterval {
        months: 0,
        days: 0,
        microseconds: i64::try_from(duration.as_micros()).unwrap_or(i64::MAX),
    }
}

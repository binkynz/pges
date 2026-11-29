//! The context every part of the engine shares: the pool, and the statements of one subscription's rows.

use std::sync::Arc;

use sqlx::PgPool;
use uuid::Uuid;

use crate::sql;

use super::{lease, setup};

/// The subscription rows' statements, bound to one name and lease owner.
#[derive(Clone)]
pub(super) struct Ctx {
    pub(super) pool: PgPool,
    pub(super) sql: Arc<sql::Statements>,
    pub(super) id: Identity,
    pub(super) lease: lease::Timing,
}

/// Which subscription's rows a context works on, and the instance that takes their leases.
#[derive(Clone)]
pub(super) struct Identity {
    pub(super) store: pges_core::store::StoreName,
    pub(super) name: String,
    pub(super) owner: Uuid,
    /// The requested number of shards.
    pub(super) shards: i16,
}

impl Ctx {
    pub(super) fn new(target: &setup::Target, lease: std::time::Duration) -> Self {
        Self {
            pool: target.store.pool().clone(),
            sql: Arc::new(sql::Statements::new(pges_postgres::sql::store_name(
                &target.store,
            ))),
            id: Identity {
                store: target.store.name().clone(),
                name: target.name.as_str().to_owned(),
                owner: Uuid::now_v7(),
                shards: target.shards.to_i16(),
            },
            lease: lease::Timing::new(lease),
        }
    }
}

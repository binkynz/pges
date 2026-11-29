//! `pges-sequencer bootstrap`.

use pges_sequencer::logical;

use crate::{
    cli::Database,
    replication::{Logical, LogicalPlan},
};

#[cfg(feature = "source-logical")]
#[derive(Debug, clap::Args)]
pub(crate) struct Bootstrap {
    #[command(flatten)]
    pub(crate) database: Database,

    #[command(flatten)]
    pub(crate) logical: Logical,
}

#[cfg(feature = "source-logical")]
pub(crate) async fn run_bootstrap(
    database: &Database,
    logical: LogicalPlan,
) -> Result<(), Box<dyn std::error::Error>> {
    let pool = database.pool(2)?;
    let mut source = logical.source(database, pool.clone())?;

    let outcome = source.bootstrap().await;
    pool.close().await;
    let slot = source.slot().map(ToString::to_string).unwrap_or_default();
    match outcome? {
        logical::Bootstrap::Created => tracing::info!(%slot, "created the replication slot"),
        logical::Bootstrap::Exists => tracing::info!(%slot, "the replication slot exists"),
        logical::Bootstrap::FailoverChanged => {
            tracing::info!(%slot, "changed the replication slot's failover setting")
        }
        other => tracing::info!(%slot, outcome = ?other, "bootstrapped"),
    }

    Ok(())
}

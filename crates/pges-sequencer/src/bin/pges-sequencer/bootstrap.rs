//! `pges-sequencer bootstrap`.

use std::process::ExitCode;

use pges_sequencer::logical;

use crate::{cli, replication};

/// Connections in `bootstrap`'s pool: it runs one query at a time, and the replication connection is not
/// one of them.
const POOL_SIZE: u32 = 2;

#[derive(Debug, clap::Args)]
pub(crate) struct Bootstrap {
    #[command(flatten)]
    pub(crate) database: cli::Database,

    #[command(flatten)]
    pub(crate) logical: replication::Logical,
}

/// Creates the publication and the slot if they are missing. Exits 0, or 1 on an error; invalid options
/// exit 2 before anything connects.
pub(crate) async fn run(bootstrap: Bootstrap, failover_env: Option<&str>) -> ExitCode {
    let logical = replication::LogicalPlan::new(&bootstrap.logical, failover_env)
        .unwrap_or_else(|error| error.exit());

    match create(&bootstrap.database, logical).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(
                target: crate::LOG_TARGET,
                error = &*error as &dyn std::error::Error,
                "bootstrap failed");
            ExitCode::FAILURE
        }
    }
}

async fn create(
    database: &cli::Database,
    logical: replication::LogicalPlan,
) -> Result<(), Box<dyn std::error::Error>> {
    let pool = database.pool(POOL_SIZE)?;
    let mut source = logical.source(database, pool.clone())?;

    let outcome = source.bootstrap().await;
    pool.close().await;
    let slot = source.slot().map(ToString::to_string).unwrap_or_default();
    match outcome? {
        logical::Bootstrap::Created => {
            tracing::info!(target: crate::LOG_TARGET, %slot, "created the replication slot")
        }
        logical::Bootstrap::Exists => {
            tracing::info!(target: crate::LOG_TARGET, %slot, "the replication slot exists")
        }
        logical::Bootstrap::FailoverChanged => {
            tracing::info!(
                target: crate::LOG_TARGET,
                %slot,
                "changed the replication slot's failover setting",
            )
        }
        other => tracing::info!(target: crate::LOG_TARGET, %slot, outcome = ?other, "bootstrapped"),
    }

    Ok(())
}

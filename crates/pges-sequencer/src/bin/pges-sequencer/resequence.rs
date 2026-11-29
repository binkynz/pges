//! `pges-sequencer resequence`.

use std::process::ExitCode;

use clap::error::ErrorKind;

use pges_core::interval;
use pges_sequencer::{logical, sequencer};

use crate::{arg, cli, replication};

/// Connections in `resequence`'s pool: it holds the lease on one while it searches the stores on another,
/// and the third serves the queries around them. The replication connection is not one of them.
const POOL_SIZE: u32 = 3;

#[derive(Debug, clap::Args)]
pub(crate) struct Resequence {
    #[command(flatten)]
    pub(crate) database: cli::Database,

    #[command(flatten)]
    pub(crate) logical: replication::Logical,

    /// A role that appends; repeat it, or separate roles with commas. Each must cap its transactions
    /// (transaction_timeout) at the stores' max_txn_age, which bounds the search together with their
    /// max_clock_skew (both recorded in pges.stores).
    #[arg(
        long = "writer-role",
        env = "PGES_WRITER_ROLES",
        value_delimiter = ',',
        required = true
    )]
    pub(crate) writer_roles: Vec<String>,

    /// How long the lease taken while resequencing lasts without renewal; it is renewed every half of it.
    #[arg(long, env = "PGES_LEASE_TTL", default_value = "10s", value_parser = arg::interval_arg)]
    pub(crate) lease_ttl: interval::Interval,
}

/// Recovers a halted database. Exits 0, or 1 if it refused or failed; invalid options exit 2 before
/// anything connects.
pub(crate) async fn run(resequence: Resequence, failover_env: Option<&str>) -> ExitCode {
    let logical = replication::LogicalPlan::new(&resequence.logical, failover_env)
        .unwrap_or_else(|error| error.exit());
    let config = resequence_config(&resequence).unwrap_or_else(|error| error.exit());

    match recover(&resequence.database, logical, &config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(
                target: crate::LOG_TARGET,
                error = &*error as &dyn std::error::Error,
                "resequence failed");
            ExitCode::FAILURE
        }
    }
}

/// The library's configuration for the options; an error exits with status 2.
pub(crate) fn resequence_config(
    resequence: &Resequence,
) -> Result<logical::ResequenceConfig, clap::Error> {
    let writer_roles = pges_postgres::limit::WriterRoles::try_from(resequence.writer_roles.clone())
        .map_err(|_| {
            cli::usage_error(
                ErrorKind::MissingRequiredArgument,
                "--writer-role is required",
            )
        })?;
    let mut config = logical::ResequenceConfig::new(writer_roles);
    config.lease = sequencer::Lease::new(resequence.lease_ttl);

    Ok(config)
}

async fn recover(
    database: &cli::Database,
    logical: replication::LogicalPlan,
    config: &logical::ResequenceConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let pool = database.pool(POOL_SIZE)?;
    let mut source = logical.source(database, pool.clone())?;

    let outcome = source.resequence(config).await;
    pool.close().await;
    let resequenced = outcome?;
    for store in &resequenced.stores {
        tracing::info!(
            target: crate::LOG_TARGET,
            store = %store.store,
            commits = store.commits,
            last_position = %store.last_position,
            "sequenced the commits the lost slot never delivered"
        );
    }
    tracing::info!(
        target: crate::LOG_TARGET,
        slot = %resequenced.slot,
        consistent_point = %resequenced.consistent_point,
        "resequenced; start the sequencers"
    );

    Ok(())
}

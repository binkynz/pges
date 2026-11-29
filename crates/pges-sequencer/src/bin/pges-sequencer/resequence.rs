//! `pges-sequencer resequence`.

use clap::error::ErrorKind;

use pges_core::interval;
use pges_sequencer::{logical, sequencer};

use crate::{
    arg::interval_arg,
    cli::{Database, usage_error},
    replication::{Logical, LogicalPlan},
};

#[cfg(feature = "source-logical")]
#[derive(Debug, clap::Args)]
pub(crate) struct Resequence {
    #[command(flatten)]
    pub(crate) database: Database,

    #[command(flatten)]
    pub(crate) logical: Logical,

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
    #[arg(long, env = "PGES_LEASE_TTL", default_value = "10s", value_parser = interval_arg)]
    pub(crate) lease_ttl: interval::Interval,
}

#[cfg(feature = "source-logical")]
pub(crate) fn resequence_config(
    resequence: &Resequence,
) -> Result<logical::ResequenceConfig, clap::Error> {
    let writer_roles = pges_postgres::limit::WriterRoles::try_from(resequence.writer_roles.clone())
        .map_err(|_| {
            usage_error(
                ErrorKind::MissingRequiredArgument,
                "--writer-role is required",
            )
        })?;
    let mut config = logical::ResequenceConfig::new(writer_roles);
    config.lease = sequencer::Lease::new(resequence.lease_ttl);

    Ok(config)
}

#[cfg(feature = "source-logical")]
pub(crate) async fn run_resequence(
    database: &Database,
    logical: LogicalPlan,
    config: &logical::ResequenceConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let pool = database.pool(3)?;
    let mut source = logical.source(database, pool.clone())?;

    let outcome = source.resequence(config).await;
    pool.close().await;
    let resequenced = outcome?;
    for store in &resequenced.stores {
        tracing::info!(
            store = %store.store,
            commits = store.commits,
            last_position = %store.last_position,
            "sequenced the commits the lost slot never delivered"
        );
    }
    tracing::info!(
        slot = %resequenced.slot,
        consistent_point = %resequenced.consistent_point,
        "resequenced; start the sequencers"
    );

    Ok(())
}

//! The run: the sequencer, until a signal.

use std::{num::NonZeroUsize, process::ExitCode};

use clap::{ValueEnum, error::ErrorKind};

use pges_core::interval;
use pges_sequencer::{outbox, sequencer, source, watch};

#[cfg(feature = "source-logical")]
use crate::replication;
#[cfg(feature = "watch-grpc")]
use crate::serve;
use crate::{arg, cli, signal};

/// Runs the sequencer.
#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    #[command(flatten)]
    pub(crate) database: cli::Database,

    #[cfg(feature = "source-logical")]
    #[command(flatten)]
    pub(crate) logical: replication::Logical,

    /// Where commits come from: `logical` (a replication slot; needs wal_level=logical and a REPLICATION
    /// role) or `outbox` (the pending queues of outbox stores).
    #[arg(long, env = "PGES_SOURCE", value_enum, default_value_t = SourceKind::default())]
    pub(crate) source: SourceKind,

    #[command(flatten)]
    pub(crate) sequencing: Sequencing,

    /// Outbox source only: how long it waits without a notification before it checks the queues itself, a
    /// fallback for lost notifications. Default: 1s.
    #[arg(long, env = "PGES_RECHECK_INTERVAL", value_parser = arg::interval_arg)]
    pub(crate) recheck_interval: Option<interval::Interval>,

    /// Send NOTIFY pges_<store> after each batch.
    #[cfg(feature = "watch-notify")]
    #[arg(long, env = "PGES_NOTIFY", value_enum, default_value_t = cli::Switch::On)]
    pub(crate) notify: cli::Switch,

    #[cfg(feature = "watch-grpc")]
    #[command(flatten)]
    pub(crate) grpc: serve::Grpc,

    /// Connections in the sequencer's pool; at least 2.
    #[arg(
        long,
        env = "PGES_MAX_CONNECTIONS",
        default_value = "4",
        value_parser = clap::value_parser!(u32).range(2..)
    )]
    pub(crate) max_connections: u32,
}

/// The sequencer's own options: what it announces, how it batches, its lease, and how it paces itself.
#[derive(Debug, clap::Args)]
pub(crate) struct Sequencing {
    /// The address announced in pges.sequencer.leader while leading.
    #[arg(long, env = "PGES_LEADER")]
    leader: Option<String>,

    /// Most commits per batch transaction.
    #[arg(long, env = "PGES_BATCH_SIZE", default_value = "1000")]
    batch_size: NonZeroUsize,

    #[command(flatten)]
    leasing: Leasing,

    /// How often the resume token and the coarse high-water marks are stored; 0s stores them with every
    /// batch.
    #[arg(long, env = "PGES_TOKEN_INTERVAL", default_value = "1s", value_parser = arg::token_interval)]
    token_interval: sequencer::TokenInterval,

    /// Pause before retrying after an error.
    #[arg(long, env = "PGES_RETRY_INTERVAL", default_value = "1s", value_parser = arg::interval_arg)]
    retry_interval: interval::Interval,
}

impl Sequencing {
    /// The sequencer's configuration, with `lease` from [`Leasing::lease`].
    fn config(self, lease: sequencer::Lease) -> sequencer::SequencerConfig {
        let mut sequencer = sequencer::SequencerConfig::default();
        sequencer.batch_size = self.batch_size;
        sequencer.lease = lease;
        sequencer.acquire_interval = self.leasing.acquire_interval;
        sequencer.token_interval = self.token_interval;
        sequencer.retry_interval = self.retry_interval;
        sequencer.leader = self.leader;

        sequencer
    }
}

/// How long the lease lasts, how often the leader renews it, and how often a standby tries to take it.
#[derive(Debug, clap::Args)]
pub(crate) struct Leasing {
    /// How long a lease lasts without renewal.
    #[arg(long, env = "PGES_LEASE_TTL", default_value = "10s", value_parser = arg::interval_arg)]
    lease_ttl: interval::Interval,

    /// How often the leader renews its lease; shorter than the lease. Default: half the lease.
    #[arg(long, env = "PGES_RENEW_INTERVAL", value_parser = arg::interval_arg)]
    renew_interval: Option<interval::Interval>,

    /// How often a standby tries to take the lease.
    #[arg(long, env = "PGES_ACQUIRE_INTERVAL", default_value = "1s", value_parser = arg::interval_arg)]
    acquire_interval: interval::Interval,
}

impl Leasing {
    /// The lease, or a usage error when the renewal is not shorter than the lease.
    fn lease(&self) -> Result<sequencer::Lease, clap::Error> {
        match self.renew_interval {
            None => Ok(sequencer::Lease::new(self.lease_ttl)),
            Some(renew) => sequencer::Lease::with_renew(self.lease_ttl, renew).ok_or_else(|| {
                cli::usage_error(
                    ErrorKind::ArgumentConflict,
                    format!(
                        "--renew-interval {:?} must be shorter than --lease-ttl {:?}",
                        renew.get(),
                        self.lease_ttl.get()
                    ),
                )
            }),
        }
    }
}

/// A run as the options describe it, checked before anything connects.
#[derive(Debug)]
pub(crate) struct Plan {
    pub(crate) database: cli::Database,
    pub(crate) source: SourcePlan,
    pub(crate) sequencer: sequencer::SequencerConfig,
    pub(crate) max_connections: u32,
    #[cfg(feature = "watch-grpc")]
    pub(crate) grpc: Option<serve::GrpcPlan>,
}

/// The source a run reads commits from, as the options describe it.
#[derive(Debug)]
pub(crate) enum SourcePlan {
    #[cfg(feature = "source-logical")]
    Logical(replication::LogicalPlan),
    Outbox(outbox::OutboxConfig),
}

impl Plan {
    /// Checks the options together; `failover_env` is PGES_FAILOVER. The error exits with status 2.
    pub(crate) fn new(args: Args, failover_env: Option<&str>) -> Result<Self, clap::Error> {
        #[cfg(not(feature = "source-logical"))]
        let _ = failover_env;

        let lease = args.sequencing.leasing.lease()?;

        let source = match args.source {
            #[cfg(feature = "source-logical")]
            SourceKind::Logical => {
                if args.recheck_interval.is_some() {
                    return Err(cli::usage_error(
                        ErrorKind::ArgumentConflict,
                        "--recheck-interval (PGES_RECHECK_INTERVAL) applies to --source outbox only",
                    ));
                }
                SourcePlan::Logical(replication::LogicalPlan::new(&args.logical, failover_env)?)
            }
            SourceKind::Outbox => {
                #[cfg(feature = "source-logical")]
                if args.logical.is_set(failover_env) {
                    return Err(cli::usage_error(
                        ErrorKind::ArgumentConflict,
                        "--replication-url, --slot, --failover, --no-failover and their environment \
                         variables (PGES_REPLICATION_URL, PGES_SLOT, PGES_FAILOVER) apply to --source \
                         logical only",
                    ));
                }
                let mut config = outbox::OutboxConfig::default();
                if let Some(recheck) = args.recheck_interval {
                    config.recheck_interval = recheck;
                }
                SourcePlan::Outbox(config)
            }
        };

        #[cfg(feature = "watch-grpc")]
        let grpc = serve::GrpcPlan::new(&args.grpc)?;

        #[cfg_attr(not(feature = "watch-notify"), allow(unused_mut))]
        let mut sequencer = args.sequencing.config(lease);
        #[cfg(feature = "watch-notify")]
        {
            sequencer.notify = match args.notify {
                cli::Switch::On => sequencer::Notify::Enabled,
                cli::Switch::Off => sequencer::Notify::Disabled,
            };
        }

        Ok(Self {
            database: args.database,
            source,
            sequencer,
            max_connections: args.max_connections,
            #[cfg(feature = "watch-grpc")]
            grpc,
        })
    }
}

/// `--source`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum SourceKind {
    /// A logical replication slot.
    #[cfg(feature = "source-logical")]
    Logical,
    /// The pending queues of outbox stores.
    Outbox,
}

impl Default for SourceKind {
    fn default() -> Self {
        #[cfg(feature = "source-logical")]
        return Self::Logical;
        #[cfg(not(feature = "source-logical"))]
        return Self::Outbox;
    }
}

/// Runs the sequencer until a signal. Exits 0 once it stopped, or 1 when it stopped on an error or the gRPC
/// watch server failed; invalid options exit 2 before anything connects.
pub(crate) async fn run(args: Args, failover_env: Option<&str>) -> ExitCode {
    let plan = Plan::new(args, failover_env).unwrap_or_else(|error| error.exit());

    match sequence(plan).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(
                target: crate::LOG_TARGET,
                error = &*error as &dyn std::error::Error,
                "the sequencer stopped"
            );
            ExitCode::FAILURE
        }
    }
}

async fn sequence(plan: Plan) -> Result<(), Box<dyn std::error::Error>> {
    let pool = plan.database.pool(plan.max_connections)?;
    let kind = match &plan.source {
        #[cfg(feature = "source-logical")]
        SourcePlan::Logical(_) => SourceKind::Logical,
        SourcePlan::Outbox(_) => SourceKind::Outbox,
    };
    let source = source(plan.source, &plan.database, pool.clone())?;
    let sequencer = sequencer::Sequencer::new(pool, source, plan.sequencer);
    log_status(sequencer.watch());

    #[cfg(feature = "watch-grpc")]
    let (server, server_failed) = match plan.grpc {
        Some(grpc) => {
            let (server, failed) = serve::start(sequencer.watch(), grpc).await?;
            (Some(server), Some(failed))
        }
        None => (None, None),
    };
    let mut signals = signal::Signals::listen();
    #[cfg(feature = "watch-grpc")]
    let stopping = async move {
        let failed = async {
            match server_failed {
                Some(failed) => {
                    let _ = failed.await;
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            received = signals.recv() => signal::log_shutdown(received),
            () = failed => tracing::error!(
                target: crate::LOG_TARGET,
                "the gRPC watch server stopped; shutting down",
            ),
        }
        signal::exit_on_next_signal(signals);
    };
    #[cfg(not(feature = "watch-grpc"))]
    let stopping = async move {
        signal::log_shutdown(signals.recv().await);
        signal::exit_on_next_signal(signals);
    };

    tracing::info!(target: crate::LOG_TARGET, source = ?kind, "starting");
    let result = sequencer.run(stopping).await;

    #[cfg(feature = "watch-grpc")]
    let served = match server {
        Some(server) => server.stop().await,
        None => Ok(()),
    };
    result?;
    #[cfg(feature = "watch-grpc")]
    served?;
    tracing::info!(target: crate::LOG_TARGET, "stopped");
    Ok(())
}

fn source(
    plan: SourcePlan,
    database: &cli::Database,
    pool: sqlx::PgPool,
) -> Result<Box<dyn source::DynSource>, Box<dyn std::error::Error>> {
    #[cfg(not(feature = "source-logical"))]
    let _ = database;

    Ok(match plan {
        #[cfg(feature = "source-logical")]
        SourcePlan::Logical(logical) => Box::new(logical.source(database, pool)?),
        SourcePlan::Outbox(config) => Box::new(outbox::OutboxSource::new(pool, config)),
    })
}

/// Logs every status change.
fn log_status(watch: watch::Watch) {
    let mut status = watch.status();
    tokio::spawn(async move {
        while status.changed().await.is_ok() {
            match &*status.borrow_and_update() {
                sequencer::Status::Standby => {
                    tracing::info!(target: crate::LOG_TARGET, "standing by")
                }
                sequencer::Status::Leading(fence) => {
                    tracing::info!(target: crate::LOG_TARGET, %fence, "leading")
                }
                sequencer::Status::Recovering(error) => {
                    tracing::warn!(
                        target: crate::LOG_TARGET,
                        error = &**error as &dyn std::error::Error,
                        "recovering"
                    );
                }
                // `run` logs the error `sequence` returned.
                sequencer::Status::Halted(_) => {}
                sequencer::Status::Stopped => {
                    tracing::info!(target: crate::LOG_TARGET, "run ended")
                }
                sequencer::Status::Abandoned => {
                    tracing::error!(
                        target: crate::LOG_TARGET,
                        "run abandoned; the lease stays until it expires",
                    );
                }
                other => tracing::info!(target: crate::LOG_TARGET, status = ?other, "status"),
            }
        }
    });
}

//! The logical source's options, shared by the run, `bootstrap` and `resequence`.

use clap::{ValueEnum, error::ErrorKind};

use pges_sequencer::logical;

use crate::cli::{Database, Switch, usage_error};

/// The logical source's replication connection and slot.
#[cfg(feature = "source-logical")]
#[derive(Debug, clap::Args)]
pub(crate) struct Logical {
    /// Logical source only: the replication connection. Default: the database URL.
    #[arg(long, env = "PGES_REPLICATION_URL", hide_env_values = true)]
    pub(crate) replication_url: Option<String>,

    /// Logical source only: the replication slot. Default: pges_<oid of the database>.
    #[arg(long, env = "PGES_SLOT", value_parser = slot_name)]
    pub(crate) slot: Option<pges_replication::name::SlotName>,

    /// Logical source only: turn FAILOVER on for the slot, so it is synchronised to physical standbys with
    /// sync_replication_slots on and survives their promotion (PostgreSQL 17+). Running the sequencer
    /// applies it only to a slot it creates; `bootstrap` also changes an existing slot. Without
    /// `--failover` or `--no-failover`, an existing slot keeps its setting and a new one is created
    /// without FAILOVER. Environment: PGES_FAILOVER=on (or off for `--no-failover`); either flag
    /// overrides it.
    #[arg(
        long,
        value_enum,
        num_args = 0,
        default_missing_value = "on",
        conflicts_with = "no_failover"
    )]
    pub(crate) failover: Option<Switch>,

    /// Logical source only: turn FAILOVER off for the slot: a slot this command creates gets none, and
    /// `bootstrap` also turns it off on an existing slot. Environment: PGES_FAILOVER=off.
    // An Option<Switch> that only `--no-failover` sets to off, so the struct holds no bool.
    #[arg(long, value_enum, num_args = 0, default_missing_value = "off")]
    pub(crate) no_failover: Option<Switch>,
}

#[cfg(feature = "source-logical")]
impl Logical {
    /// The source's configuration, with PGES_FAILOVER's value `env`.
    pub(crate) fn config(&self, env: Option<&str>) -> Result<logical::LogicalConfig, clap::Error> {
        let mut config = logical::LogicalConfig::default();
        config.slot = self.slot.clone();
        config.failover = self
            .failover(env)
            .map_err(|message| usage_error(ErrorKind::ValueValidation, message))?;

        Ok(config)
    }

    /// Whether any of these options is set, by a flag, the environment or `env` (PGES_FAILOVER).
    pub(crate) fn is_set(&self, env: Option<&str>) -> bool {
        self.replication_url.is_some()
            || self.slot.is_some()
            || self.failover.is_some()
            || self.no_failover.is_some()
            || env.is_some_and(|env| !env.is_empty())
    }

    /// `--failover` or `--no-failover`, whichever was given (clap refuses both), else `env`, the value of
    /// PGES_FAILOVER: `on` or `off`, and empty as if unset.
    // PGES_FAILOVER is read here, not by clap, so that either flag overrides it: clap counts a value from
    // the environment as given, and would refuse `--no-failover` with PGES_FAILOVER=on.
    pub(crate) fn failover(&self, env: Option<&str>) -> Result<logical::SlotFailover, String> {
        let from_env = match env {
            None | Some("") => None,
            Some(value) => Some(
                Switch::from_str(value, false)
                    .map_err(|_| format!("{FAILOVER_ENV} must be on or off, not {value:?}"))?,
            ),
        };

        Ok(match self.failover.or(self.no_failover).or(from_env) {
            None => logical::SlotFailover::Keep,
            Some(Switch::On) => {
                logical::SlotFailover::Set(pges_replication::connection::Failover::Enabled)
            }
            Some(Switch::Off) => {
                logical::SlotFailover::Set(pges_replication::connection::Failover::Disabled)
            }
        })
    }
}

/// The logical source as the options describe it, checked before anything connects.
#[cfg(feature = "source-logical")]
#[derive(Debug)]
pub(crate) struct LogicalPlan {
    pub(crate) replication_url: Option<String>,
    pub(crate) config: logical::LogicalConfig,
}

#[cfg(feature = "source-logical")]
impl LogicalPlan {
    pub(crate) fn new(options: &Logical, env: Option<&str>) -> Result<Self, clap::Error> {
        Ok(Self {
            replication_url: options.replication_url.clone(),
            config: options.config(env)?,
        })
    }

    pub(crate) fn source(
        self,
        database: &Database,
        pool: sqlx::PgPool,
    ) -> Result<logical::LogicalSource, Box<dyn std::error::Error>> {
        let url = self
            .replication_url
            .as_deref()
            .unwrap_or(&database.database_url);
        let replication = pges_replication::config::Config::from_url(url)?;

        Ok(logical::LogicalSource::new(pool, replication, self.config))
    }
}

#[cfg(feature = "source-logical")]
pub(crate) const FAILOVER_ENV: &str = "PGES_FAILOVER";

#[cfg(feature = "source-logical")]
pub(crate) fn slot_name(text: &str) -> Result<pges_replication::name::SlotName, String> {
    pges_replication::name::SlotName::new(text).map_err(|error| error.to_string())
}

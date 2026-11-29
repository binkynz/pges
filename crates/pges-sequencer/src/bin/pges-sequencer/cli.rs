//! The command line, and the options every command shares.

use clap::{CommandFactory, FromArgMatches, Parser, error::ErrorKind};
use sqlx::postgres::PgPoolOptions;

#[cfg(feature = "source-logical")]
use crate::{bootstrap, resequence};
use crate::{migrate, run};

/// The command line: the run's options, or a subcommand.
#[derive(Debug)]
pub(crate) enum Cli {
    Run(Box<run::Args>),
    Command(Command),
}

// Written out, not derived: clap derives no enum of a flattened `Args` and subcommands, a derived
// `Option<Args>` stays `None` whenever `Args` flattens another group, and a derived `Args` would need its
// required options to be optional for the subcommands' sake.
impl CommandFactory for Cli {
    fn command() -> clap::Command {
        let command = clap::Command::new("pges-sequencer")
            .version(env!("CARGO_PKG_VERSION"))
            .about(
                "Orders committed appends into each store's log. Run one or more per database; one \
                 leads.",
            );
        let command = <run::Args as clap::Args>::augment_args(command);

        <Command as clap::Subcommand>::augment_subcommands(command)
            .args_conflicts_with_subcommands(true)
            .subcommand_negates_reqs(true)
    }

    fn command_for_update() -> clap::Command {
        Self::command()
    }
}

impl FromArgMatches for Cli {
    fn from_arg_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        Self::from_arg_matches_mut(&mut matches.clone())
    }

    fn from_arg_matches_mut(matches: &mut clap::ArgMatches) -> Result<Self, clap::Error> {
        if matches.subcommand_name().is_some() {
            return Ok(Self::Command(Command::from_arg_matches_mut(matches)?));
        }

        Ok(Self::Run(Box::new(run::Args::from_arg_matches_mut(
            matches,
        )?)))
    }

    fn update_from_arg_matches(&mut self, matches: &clap::ArgMatches) -> Result<(), clap::Error> {
        *self = Self::from_arg_matches(matches)?;

        Ok(())
    }
}

impl Parser for Cli {}

#[derive(Debug, clap::Subcommand)]
pub(crate) enum Command {
    /// Migrates the database: the shared schema pges, then every store. Run it as the owner of the schema
    /// pges before a release that needs the new schema starts. With --status, only reports where each
    /// migration scope stands.
    #[command(mut_arg("database_url", |arg| arg.help("The database to migrate")))]
    Migrate(migrate::Migrate),
    /// Creates the logical source's publication and replication slot if they are missing, then exits. Run it
    /// after the migrations and before writers start, so the slot exists before the first append.
    #[cfg(feature = "source-logical")]
    #[command(mut_arg("database_url", |arg| {
        arg.help("The database whose publication and slot to create")
    }))]
    Bootstrap(bootstrap::Bootstrap),
    /// Recovers a halted database: replaces the lost replication slot, sequences the commits it never
    /// delivered, and clears pges.sequencer.halted. Stop every sequencer first.
    #[cfg(feature = "source-logical")]
    #[command(mut_arg("database_url", |arg| arg.help("The halted database to recover")))]
    Resequence(resequence::Resequence),
}

/// Where the database is.
#[derive(Debug, clap::Args)]
pub(crate) struct Database {
    /// The database to sequence.
    #[arg(long, env = "PGES_DATABASE_URL", hide_env_values = true)]
    pub(crate) database_url: String,
}

impl Database {
    /// A pool of at most `max_connections`, which connects on first use.
    pub(crate) fn pool(
        &self,
        max_connections: u32,
    ) -> Result<sqlx::PgPool, Box<dyn std::error::Error>> {
        Ok(PgPoolOptions::new()
            .max_connections(max_connections)
            .connect_lazy(&self.database_url)?)
    }
}

/// The value of an option that turns something on or off, so no struct holds a bool.
#[cfg(any(feature = "watch-notify", feature = "source-logical"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Switch {
    On,
    Off,
}

/// An error about the options, which exits with status 2 and the usage.
pub(crate) fn usage_error(kind: ErrorKind, message: impl std::fmt::Display) -> clap::Error {
    Cli::command().error(kind, message)
}

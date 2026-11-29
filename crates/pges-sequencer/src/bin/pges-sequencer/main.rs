//! `pges-sequencer`: runs a [`Sequencer`](pges_sequencer::sequencer::Sequencer) for one database until
//! SIGINT or SIGTERM, then finishes its batch, stores its token and releases the lease. A second SIGINT or
//! SIGTERM during that shutdown exits at once, with status 130 (SIGINT) or 143 (SIGTERM), without waiting
//! for the release: the lease may be left to expire. It exits with status 1 when the sequencer stops on an error (`Status::Halted`). A panic in the run ends the process with
//! Rust's status 101 and the run as `Status::Abandoned`: the lease is not released, and a standby takes
//! over once it expires.
//!
//! `pges-sequencer migrate` migrates the shared schema and every store (`migrate::run_all`), then prints one
//! line per migration scope to stdout: its schema version, `min_compatible`, this release's newest migration,
//! its state and its pending migrations. With `--status` it only prints them (`migrate::status`). It exits 0
//! when every scope is current or ahead of this release, and 1 otherwise or on an error. Run it as the owner
//! of the schema `pges`, before a release that needs the new schema starts.
//!
//! `pges-sequencer resequence` recovers a halted database (`LogicalSource::resequence`): stop every
//! sequencer, run it, then start the sequencers again. It replaces the lost slot, sequences the commits the
//! sequencers never saw, clears `pges.sequencer.halted` and exits 0, or exits 1 if it refused or failed.
//!
//! `pges-sequencer bootstrap` creates the logical source's publication and replication slot if they are
//! missing, then exits (`LogicalSource::bootstrap`). Run it after the migrations and before writers start.
//! With `--failover` the slot is created with `FAILOVER` (PostgreSQL 17+), so standbys with
//! `sync_replication_slots` on keep a copy of it. On an existing slot, `bootstrap --failover` turns
//! `FAILOVER` on and `bootstrap --no-failover` turns it off, with `ALTER_REPLICATION_SLOT`; stop the
//! sequencers first, because a slot in use cannot be altered. Without either flag, an existing slot keeps
//! its setting and a new slot is created without `FAILOVER`.
//!
//! With `--grpc-listen` (feature `watch-grpc`) it also serves the gRPC watch, `pges.watch.v1.Watch`, on that
//! address while it runs; a standby answers `UNAVAILABLE`. A host name (`localhost:50051`) is resolved at
//! start, and the watch is served on each of its addresses; an address the host does not have is skipped
//! with a warning. If the gRPC server fails, the sequencer shuts down and the process exits with status 1.
//! `--grpc-max-streams` caps the streams served at once (default 10 000). With `--grpc-tls-cert` and
//! `--grpc-tls-key` (feature `watch-grpc-tls`) it serves over TLS; `--grpc-tls-client-ca` also requires client
//! certificates signed by that CA. The files are read, and checked, before anything connects.
//!
//! Every option can also be set through the environment variable named in `--help`. Durations take a unit:
//! `250ms`, `10s`, `1m`; each is at most 30 days, and every one except `--token-interval` at least 1 ms. An
//! invalid option, or an option of the other source (`--slot`, `--replication-url`, `--failover`,
//! `--no-failover` or `PGES_FAILOVER` with `--source outbox`; `--recheck-interval` with `--source logical`),
//! exits with status 2 before anything connects. Logs go to stderr; `RUST_LOG` filters them (default
//! `info`).

mod arg;
#[cfg(feature = "source-logical")]
mod bootstrap;
mod cli;
mod migrate;
#[cfg(feature = "source-logical")]
mod replication;
#[cfg(feature = "source-logical")]
mod resequence;
mod run;
#[cfg(feature = "watch-grpc")]
mod serve;
mod signal;

use std::process::ExitCode;

use clap::Parser;
use tracing_subscriber::EnvFilter;

#[cfg(feature = "source-logical")]
use crate::{
    bootstrap::run_bootstrap,
    replication::{FAILOVER_ENV, LogicalPlan},
    resequence::{resequence_config, run_resequence},
};
use crate::{
    cli::{Cli, Command},
    migrate::run_migrate,
    run::{Plan, run},
};

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    #[cfg(feature = "source-logical")]
    let failover_env = std::env::var(FAILOVER_ENV).ok();
    #[cfg(not(feature = "source-logical"))]
    let failover_env: Option<String> = None;

    let args = match cli {
        Cli::Run(args) => *args,
        Cli::Command(Command::Migrate(migrate)) => {
            return match run_migrate(&migrate).await {
                Ok(code) => code,
                Err(error) => {
                    tracing::error!(%error, "migrate failed");
                    ExitCode::FAILURE
                }
            };
        }
        #[cfg(feature = "source-logical")]
        Cli::Command(Command::Bootstrap(bootstrap)) => {
            let logical = LogicalPlan::new(&bootstrap.logical, failover_env.as_deref())
                .unwrap_or_else(|error| error.exit());
            return match run_bootstrap(&bootstrap.database, logical).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    tracing::error!(%error, "bootstrap failed");
                    ExitCode::FAILURE
                }
            };
        }
        #[cfg(feature = "source-logical")]
        Cli::Command(Command::Resequence(resequence)) => {
            let logical = LogicalPlan::new(&resequence.logical, failover_env.as_deref())
                .unwrap_or_else(|error| error.exit());
            let config = resequence_config(&resequence).unwrap_or_else(|error| error.exit());
            return match run_resequence(&resequence.database, logical, &config).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    tracing::error!(%error, "resequence failed");
                    ExitCode::FAILURE
                }
            };
        }
    };
    let plan = Plan::new(args, failover_env.as_deref()).unwrap_or_else(|error| error.exit());
    match run(plan).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "the sequencer stopped");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use clap::{CommandFactory, error::ErrorKind};

    use pges_core::interval;
    #[cfg(feature = "source-logical")]
    use pges_sequencer::logical;
    use pges_sequencer::sequencer;

    use super::*;
    #[cfg(feature = "source-logical")]
    use crate::replication::Logical;
    #[cfg(feature = "watch-grpc")]
    use crate::serve::ListenAddress;
    use crate::{arg::interval_arg, migrate::MigrateMode, run::SourcePlan};

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("pges-sequencer").chain(args.iter().copied()))
    }

    /// The run's plan for `args` after `--database-url`.
    fn plan(args: &[&str], failover_env: Option<&str>) -> Result<Plan, clap::Error> {
        let mut argv = vec!["--database-url", "postgres://a/b"];
        argv.extend_from_slice(args);
        let Cli::Run(run) = parse(&argv)? else {
            panic!("not the run: {argv:?}");
        };
        Plan::new(*run, failover_env)
    }

    #[test]
    fn migrate_applies_unless_asked_for_the_status() {
        let mode = |args: &[&str]| -> Result<MigrateMode, clap::Error> {
            let mut argv = vec!["migrate", "--database-url", "postgres://a/b"];
            argv.extend_from_slice(args);
            match parse(&argv)? {
                Cli::Command(Command::Migrate(migrate)) => Ok(migrate.mode),
                other => panic!("not migrate: {other:?}"),
            }
        };

        assert_eq!(mode(&[]).unwrap(), MigrateMode::Apply);
        assert_eq!(mode(&["--status"]).unwrap(), MigrateMode::Status);
        assert!(mode(&["--source", "outbox"]).is_err());
    }

    #[test]
    fn intervals_are_at_least_a_millisecond() {
        assert_eq!(interval_arg("1ms"), Ok(interval::Interval::MIN));
        assert!(interval_arg("0s").is_err());
        assert!(interval_arg("43201m").is_err());

        for flag in [
            "--lease-ttl",
            "--renew-interval",
            "--acquire-interval",
            "--retry-interval",
            "--recheck-interval",
        ] {
            let error = plan(&[flag, "0ms"], None).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ValueValidation, "{flag}");
        }
        let error = plan(&["--token-interval", "43201m"], None).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ValueValidation);
        assert_eq!(
            plan(&["--token-interval", "0s"], None)
                .unwrap()
                .sequencer
                .token_interval,
            sequencer::TokenInterval::EveryBatch
        );
    }

    #[test]
    fn the_lease_is_renewed_before_it_expires() {
        let lease = plan(&[], None).unwrap().sequencer.lease;
        assert_eq!(lease, sequencer::Lease::DEFAULT);

        let lease = plan(&["--lease-ttl", "2s"], None).unwrap().sequencer.lease;
        assert_eq!(lease.renew(), Duration::from_secs(1));

        let lease = plan(&["--lease-ttl", "2s", "--renew-interval", "500ms"], None)
            .unwrap()
            .sequencer
            .lease;
        assert_eq!(lease.renew(), Duration::from_millis(500));

        for renew in ["2s", "3s"] {
            let error = plan(&["--lease-ttl", "2s", "--renew-interval", renew], None).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict, "{renew}");
        }
    }

    #[test]
    fn the_pool_needs_two_connections() {
        assert_eq!(plan(&[], None).unwrap().max_connections, 4);
        assert_eq!(
            plan(&["--max-connections", "2"], None)
                .unwrap()
                .max_connections,
            2
        );
        for few in ["0", "1"] {
            let error = plan(&["--max-connections", few], None).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ValueValidation, "{few}");
        }
    }

    #[test]
    fn options_of_the_other_source_are_refused() {
        let outbox = plan(&["--source", "outbox", "--recheck-interval", "250ms"], None).unwrap();
        // Without `source-logical` the outbox is the only source.
        #[allow(irrefutable_let_patterns)]
        let SourcePlan::Outbox(config) = outbox.source else {
            panic!("not the outbox: {outbox:?}");
        };
        assert_eq!(config.recheck_interval.get(), Duration::from_millis(250));

        #[cfg(feature = "source-logical")]
        {
            let error = plan(&["--recheck-interval", "250ms"], None).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict);

            for args in [
                &["--slot", "s1"][..],
                &["--replication-url", "postgres://a/b"][..],
                &["--failover"][..],
                &["--no-failover"][..],
            ] {
                let mut argv = vec!["--source", "outbox"];
                argv.extend_from_slice(args);
                let error = plan(&argv, None).unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ArgumentConflict, "{args:?}");
            }
            let error = plan(&["--source", "outbox"], Some("on")).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
            assert!(plan(&["--source", "outbox"], Some("")).is_ok());

            let logical = plan(&["--slot", "s1"], None).unwrap();
            let SourcePlan::Logical(logical) = logical.source else {
                panic!("not logical: {logical:?}");
            };
            assert_eq!(
                logical.config.slot.as_ref().map(|slot| slot.as_str()),
                Some("s1")
            );
        }
    }

    #[cfg(feature = "source-logical")]
    #[test]
    fn slot_names_are_checked_while_parsing() {
        for args in [
            &["--database-url", "postgres://a/b", "--slot", "Bad-Slot"][..],
            &[
                "bootstrap",
                "--database-url",
                "postgres://a/b",
                "--slot",
                "",
            ][..],
        ] {
            let error = parse(args).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ValueValidation, "{args:?}");
        }
    }

    #[cfg(feature = "source-logical")]
    #[test]
    fn failover_is_kept_unless_a_flag_or_the_environment_sets_it() {
        use pges_replication::connection::Failover;

        let parse_bootstrap = |args: &[&str]| -> Result<Logical, clap::Error> {
            let mut argv = vec!["bootstrap", "--database-url", "postgres://a/b"];
            argv.extend_from_slice(args);
            match parse(&argv)? {
                Cli::Command(Command::Bootstrap(bootstrap)) => Ok(bootstrap.logical),
                _ => panic!("not bootstrap: {args:?}"),
            }
        };
        let keep = Ok(logical::SlotFailover::Keep);
        let on = Ok(logical::SlotFailover::Set(Failover::Enabled));
        let off = Ok(logical::SlotFailover::Set(Failover::Disabled));

        for (args, env, expected) in [
            (&[][..], None, &keep),
            (&[][..], Some(""), &keep),
            (&["--failover"][..], None, &on),
            (&["--no-failover"][..], None, &off),
            (&[][..], Some("on"), &on),
            (&[][..], Some("off"), &off),
            (&["--no-failover"][..], Some("on"), &off),
            (&["--failover"][..], Some("off"), &on),
        ] {
            assert_eq!(
                &parse_bootstrap(args).unwrap().failover(env),
                expected,
                "{args:?} {env:?}"
            );
        }
        for env in ["true", "On", "yes"] {
            assert!(
                parse_bootstrap(&[]).unwrap().failover(Some(env)).is_err(),
                "{env}"
            );
            let error = LogicalPlan::new(&parse_bootstrap(&[]).unwrap(), Some(env)).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ValueValidation, "{env}");
        }

        for args in [
            &["--failover", "--no-failover"][..],
            &["--no-failover", "--failover"][..],
        ] {
            let error = parse_bootstrap(args).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict, "{args:?}");
        }
        for args in [&["--failover=on"][..], &["--no-failover=off"][..]] {
            assert!(parse_bootstrap(args).is_err(), "{args:?}");
        }

        // The run takes the same flags, for a slot it creates.
        let SourcePlan::Logical(logical) = plan(&["--failover"], None).unwrap().source else {
            panic!("not logical");
        };
        assert_eq!(Ok(logical.config.failover), on);
    }

    #[cfg(feature = "watch-grpc")]
    #[test]
    fn grpc_options_need_grpc_listen() {
        let listen = ["--source", "outbox", "--grpc-listen", "127.0.0.1:50051"];
        let max_streams = |plan: Plan| plan.grpc.map(|grpc| grpc.config.max_streams.get());

        assert_eq!(max_streams(plan(&listen, None).unwrap()), Some(10_000));
        let limited = [&listen[..], &["--grpc-max-streams", "7"]].concat();
        assert_eq!(max_streams(plan(&limited, None).unwrap()), Some(7));
        assert_eq!(
            max_streams(plan(&["--source", "outbox"], None).unwrap()),
            None
        );

        let error = plan(&["--source", "outbox", "--grpc-max-streams", "7"], None).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        let zero = [&listen[..], &["--grpc-max-streams", "0"]].concat();
        assert!(plan(&zero, None).is_err());
    }

    #[test]
    fn the_arguments_are_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn options_go_to_the_run_or_to_bootstrap() {
        let cli = parse(&["--database-url", "postgres://a/b"]).unwrap();
        let Cli::Run(run) = cli else {
            panic!("not the run: {cli:?}");
        };
        assert_eq!(run.database.database_url, "postgres://a/b");
        let error = parse(&[]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);

        #[cfg(feature = "watch-grpc")]
        {
            assert_eq!(run.grpc_listen, None);
            let cli = parse(&[
                "--database-url",
                "postgres://a/b",
                "--grpc-listen",
                "0.0.0.0:50051",
            ])
            .unwrap();
            let Cli::Run(run) = cli else {
                panic!("not the run: {cli:?}");
            };
            assert_eq!(
                run.grpc_listen,
                Some(ListenAddress("0.0.0.0:50051".to_owned()))
            );
            assert!(
                parse(&[
                    "--database-url",
                    "postgres://a/b",
                    "--grpc-listen",
                    "nowhere",
                ])
                .is_err()
            );
        }

        #[cfg(feature = "source-logical")]
        {
            let cli = parse(&[
                "bootstrap",
                "--database-url",
                "postgres://a/b",
                "--slot",
                "s1",
            ])
            .unwrap();
            let Cli::Command(Command::Bootstrap(bootstrap)) = cli else {
                panic!("not bootstrap: {cli:?}");
            };
            assert_eq!(bootstrap.database.database_url, "postgres://a/b");
            assert!(parse(&["bootstrap"]).is_err());
            assert_eq!(
                bootstrap.logical.slot.as_ref().map(|slot| slot.as_str()),
                Some("s1")
            );
            assert_eq!(
                bootstrap.logical.failover(None),
                Ok(logical::SlotFailover::Keep)
            );
            assert!(parse(&["--lease-ttl", "1s", "bootstrap"]).is_err());

            let cli = parse(&[
                "resequence",
                "--database-url",
                "postgres://a/b",
                "--writer-role",
                "app,jobs",
                "--writer-role",
                "audit",
            ])
            .unwrap();
            let Cli::Command(Command::Resequence(resequence)) = cli else {
                panic!("not resequence: {cli:?}");
            };
            assert_eq!(resequence.writer_roles, ["app", "jobs", "audit"]);
            let config = resequence_config(&resequence).unwrap();
            assert_eq!(
                config.writer_roles.iter().collect::<Vec<_>>(),
                ["app", "jobs", "audit"]
            );
            assert_eq!(config.lease, sequencer::Lease::DEFAULT);
            assert!(parse(&["resequence"]).is_err());
            assert!(
                parse(&["resequence", "--database-url", "postgres://a/b"]).is_err(),
                "resequence needs the writer roles"
            );
            assert!(
                parse(&[
                    "resequence",
                    "--database-url",
                    "postgres://a/b",
                    "--writer-role",
                    "app",
                    "--lease-ttl",
                    "0s",
                ])
                .is_err()
            );
            assert!(parse(&["--database-url", "postgres://a/b", "--writer-role", "app"]).is_err());
        }
    }
}

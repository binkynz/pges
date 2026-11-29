//! `pges-sequencer`: runs a [`Sequencer`](pges_sequencer::sequencer::Sequencer) for one database until
//! SIGINT or SIGTERM, and has the `migrate`, `bootstrap` and `resequence` subcommands.
//!
//! `pges-sequencer --help` lists every option and its environment variable. The operations guide documents
//! the subcommands, exit codes and signals:
//! <https://github.com/binkynz/pges/blob/main/docs/operations.md#the-sequencer-binary>.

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

/// The target of every log event the binary emits, whichever module emits it, so `RUST_LOG` filters and
/// log lines name the binary rather than its internal layout.
const LOG_TARGET: &str = "pges_sequencer";

use std::process::ExitCode;

use clap::Parser;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = cli::Cli::parse();
    #[cfg(feature = "source-logical")]
    let failover_env = std::env::var(replication::FAILOVER_ENV).ok();
    #[cfg(not(feature = "source-logical"))]
    let failover_env: Option<String> = None;

    match cli {
        cli::Cli::Run(args) => run::run(*args, failover_env.as_deref()).await,
        cli::Cli::Command(cli::Command::Migrate(options)) => migrate::run(&options).await,
        #[cfg(feature = "source-logical")]
        cli::Cli::Command(cli::Command::Bootstrap(options)) => {
            bootstrap::run(options, failover_env.as_deref()).await
        }
        #[cfg(feature = "source-logical")]
        cli::Cli::Command(cli::Command::Resequence(options)) => {
            resequence::run(options, failover_env.as_deref()).await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use clap::{CommandFactory, Parser, error::ErrorKind};

    use pges_core::interval;
    #[cfg(feature = "source-logical")]
    use pges_sequencer::logical;
    use pges_sequencer::sequencer;

    #[cfg(feature = "watch-grpc")]
    use crate::serve::ListenAddress;
    use crate::{
        arg::interval_arg,
        cli::{Cli, Command},
        migrate::MigrateMode,
        run::{Plan, SourcePlan},
    };
    #[cfg(feature = "source-logical")]
    use crate::{
        replication::{Logical, LogicalPlan},
        resequence::resequence_config,
    };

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

    /// The options' defaults, written out for `--help`, are the library's.
    #[test]
    fn the_defaults_are_the_library_defaults() {
        let library = sequencer::SequencerConfig::default();
        let run = plan(&[], None).unwrap().sequencer;
        assert_eq!(run.batch_size, library.batch_size);
        assert_eq!(run.lease, library.lease);
        assert_eq!(run.acquire_interval, library.acquire_interval);
        assert_eq!(run.token_interval, library.token_interval);
        assert_eq!(run.retry_interval, library.retry_interval);

        // Without `source-logical` the outbox is the only source.
        #[allow(irrefutable_let_patterns)]
        let SourcePlan::Outbox(outbox) = plan(&["--source", "outbox"], None).unwrap().source else {
            panic!("not the outbox");
        };
        assert_eq!(
            outbox.recheck_interval,
            pges_sequencer::outbox::OutboxConfig::default().recheck_interval
        );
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
            assert_eq!(run.grpc.grpc_listen, None);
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
                run.grpc.grpc_listen,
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

//! `pges-sequencer migrate`.

use std::process::ExitCode;

use clap::ValueEnum;
use sqlx::{Connection, PgConnection};

use pges_core::interval;

use crate::{arg, cli};

#[derive(Debug, clap::Args)]
pub(crate) struct Migrate {
    #[command(flatten)]
    pub(crate) database: cli::Database,

    /// Only report each scope's schema version against this release's migrations, and change nothing. Exits
    /// 1 when a scope is behind this release, no longer supports it, or has an edited migration.
    #[arg(
        long = "status",
        value_enum,
        num_args = 0,
        default_value = "apply",
        default_missing_value = "status"
    )]
    pub(crate) mode: MigrateMode,

    /// How long to wait in all for the migration lock and the stores' maintenance locks while other
    /// sessions hold them.
    #[arg(long, env = "PGES_LOCK_WAIT", default_value = "60s", value_parser = arg::interval_arg)]
    pub(crate) lock_wait: interval::Interval,
}

/// The values of `--status`, so the struct holds no bool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum MigrateMode {
    Apply,
    Status,
}

/// Migrates every scope, or with `--status` only reports them, and prints the report to stdout. Exits 0
/// when every scope is current or ahead of this release, and 1 otherwise or on an error.
pub(crate) async fn run(migrate: &Migrate) -> ExitCode {
    match migrate_and_report(migrate).await {
        Ok(code) => code,
        Err(error) => {
            tracing::error!(
                target: crate::LOG_TARGET,
                error = &*error as &dyn std::error::Error,
                "migrate failed");
            ExitCode::FAILURE
        }
    }
}

async fn migrate_and_report(migrate: &Migrate) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let mut conn = PgConnection::connect(&migrate.database.database_url).await?;
    if migrate.mode == MigrateMode::Apply {
        let config =
            pges_postgres::migrate::MigrateConfig::default().with_lock_wait(migrate.lock_wait);
        pges_postgres::migrate::run_all(&mut conn, config).await?;
    }

    let report = pges_postgres::migrate::status(&mut conn).await?;
    conn.close().await?;
    print!("{}", report_text(&report));
    let ready = report.iter().all(|scope| {
        matches!(
            scope.state,
            pges_postgres::migrate::ScopeState::Current | pges_postgres::migrate::ScopeState::Ahead
        )
    });

    Ok(if ready {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// One line per scope: its name, schema version, `min_compatible`, this release's newest migration, its
/// state and the migrations it is missing.
fn report_text(report: &[pges_postgres::migrate::ScopeStatus]) -> String {
    let mut text = format!(
        "{:<48} {:>7} {:>14} {:>8}  {:<17} pending\n",
        "scope", "version", "min_compatible", "embedded", "state"
    );
    for scope in report {
        let pending: Vec<&str> = scope.pending.iter().map(|m| m.name()).collect();
        text.push_str(&format!(
            "{:<48} {:>7} {:>14} {:>8}  {:<17} {}\n",
            scope.scope.to_string(),
            scope.schema_version,
            scope.min_compatible,
            scope.embedded,
            <&str>::from(scope.state),
            pending.join(",")
        ));
    }

    text
}

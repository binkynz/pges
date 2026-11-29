//! Append latency and sequencer lag with a synchronous standby, against the same run with the standby
//! asynchronous.
//!
//! It needs `--database-url` on a primary with one physical standby. The standby streams through the slot
//! `pges_standby` with the `application_name` `pges_standby`. `pges-bench server start --replica async` and
//! `bench/run.sh` set it up. Its role must be a superuser: each mode changes the primary's configuration
//! with `ALTER SYSTEM` and a reload, and the run puts back the mode it found at the end. A setting given on
//! the server's command line cannot be changed that way, and the run fails.
//!
//! - `async`: `synchronous_standby_names` and `synchronized_standby_slots` are empty, and the sequencer's
//!   slot is not a failover slot.
//! - `sync`: both name the standby, and the slot is a failover slot. A commit returns once the standby has
//!   flushed it, and logical decoding sends it only then.
//!
//! In each mode, for each source and payload, the `sequencer` benchmark runs in a scratch database: a
//! backlog drains, then writers append at `--rate` with `synchronous_commit = on`. The append latency
//! includes the wait for the standby. The lag counts from the append's return to the watch announcing it,
//! so it shows what sequencing adds once the commit is visible on the primary. Each record names the
//! standby, where it runs (`--standby-host`) and its synchronous state as the primary reported it.

use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;
use serde_json::json;
use sqlx::{Connection, Executor, PgConnection};

use pges::postgres::sql::typed::Query as _;
use pges::sequencer::logical;

use crate::{database, measure, report, sequencer, sql};

/// Options of `pges-bench sync-replica`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// Where the standby runs, recorded with every result: on the primary's machine or another.
    #[arg(long, value_enum)]
    pub standby_host: StandbyHost,
    /// Modes to compare, comma-separated, in this order.
    #[arg(long, value_enum, value_delimiter = ',', default_value = "async,sync")]
    pub modes: Vec<Mode>,
    /// Rounds over the modes. Every second round runs them in reverse order, so neither mode always
    /// comes first.
    #[arg(long, default_value_t = 2)]
    pub rounds: u32,
    /// Sources to compare, comma-separated.
    #[arg(long, value_enum, value_delimiter = ',', default_value = "logical")]
    pub sources: Vec<sequencer::Source>,
    /// Payload sizes in bytes, comma-separated.
    #[arg(long, value_delimiter = ',', default_value = "100")]
    pub payloads: Vec<usize>,
    /// Concurrent writers.
    #[arg(long, default_value_t = 8)]
    pub concurrency: usize,
    /// Events per second all writers aim for together; 0 appends as fast as they can.
    #[arg(long, default_value_t = 2000)]
    pub rate: u64,
    /// How long the writers append in each mode.
    #[arg(long, default_value = "10s", value_parser = crate::parse_duration)]
    pub duration: Duration,
    /// Events appended before the sequencer starts, for the drain; 0 skips it.
    #[arg(long, default_value_t = 20_000)]
    pub backlog: u64,
    /// Streams the appends spread over.
    #[arg(long, default_value_t = 10_000)]
    pub streams: usize,
    /// How long to wait for the sequencer to catch up before giving up.
    #[arg(long, default_value = "120s", value_parser = crate::parse_duration)]
    pub catch_up_limit: Duration,
}

/// Where the standby runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StandbyHost {
    /// On the primary's machine (another cluster or container): it competes for CPU and disk, and the
    /// network round trip is local.
    SameHost,
    /// On another machine.
    OtherHost,
}

/// Whether commits wait for the standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Mode {
    /// The standby streams, but nothing waits for it.
    Async,
    /// Commits and logical decoding wait for the standby's flush; the sequencer's slot is a failover slot.
    Sync,
}

/// How long the primary may take to apply a reload and report the standby's new synchronous state.
const SETTLE_LIMIT: Duration = Duration::from_secs(30);

/// The pause between checks while a mode settles.
const SETTLE_POLL: Duration = Duration::from_millis(100);

/// Runs every (mode, source, payload) triple.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    let Some(url) = server.url() else {
        bail!(
            "sync-replica needs --database-url: a primary with a standby on the slot pges_standby \
             (pges-bench server start --replica async, or bench/run.sh)"
        );
    };
    let mut admin = PgConnection::connect(url)
        .await
        .context("connecting to --database-url")?;
    let found = current_mode(&mut admin).await?;
    standby(&mut admin)
        .await?
        .context("no standby streams through the physical slot pges_standby")?;

    let mut report = report::Report::new(
        "sync-replica",
        &[
            "round",
            "mode",
            "source",
            "payload B",
            "appended ev/s",
            "append p50 ms",
            "append p99 ms",
            "append max ms",
            "lag p50 ms",
            "lag p99 ms",
            "lag max ms",
            "recovering",
        ],
    );
    let measured = measure_modes(server, &mut admin, args, &mut report).await;
    let restored = set_mode(&mut admin, found).await;
    admin.close().await?;
    measured?;
    restored.context("restoring the replication mode found at the start")?;

    Ok(report)
}

async fn measure_modes(
    server: &database::Server,
    admin: &mut PgConnection,
    args: &Args,
    report: &mut report::Report,
) -> Result<()> {
    for round in 1..=args.rounds {
        let mut modes = args.modes.clone();
        if round % 2 == 0 {
            modes.reverse();
        }
        for mode in modes {
            measure_mode(server, admin, args, report, Run { round, mode }).await?;
        }
    }

    Ok(())
}

/// One mode in one round.
#[derive(Debug, Clone, Copy)]
struct Run {
    round: u32,
    mode: Mode,
}

async fn measure_mode(
    server: &database::Server,
    admin: &mut PgConnection,
    args: &Args,
    report: &mut report::Report,
    run: Run,
) -> Result<()> {
    let mode = run.mode;
    let standby = set_mode(admin, mode).await?;
    let failover = match mode {
        Mode::Async => logical::SlotFailover::Keep,
        Mode::Sync => logical::SlotFailover::Set(pges::replication::connection::Failover::Enabled),
    };
    for payload in &args.payloads {
        for source in &args.sources {
            let sequencer_args = sequencer_args(args, *source, *payload);
            // Each measurement starts right after a checkpoint, so the full-page images that follow one
            // weigh on every mode alike.
            admin.execute(sql::statement::CHECKPOINT.sql()).await?;
            let scratch = server.scratch().await?;
            let result =
                sequencer::measure_pair(&scratch, *source, *payload, &sequencer_args, failover)
                    .await;
            scratch.cleanup().await?;
            let measured = result?;
            push(report, args, run, &standby, *source, *payload, &measured);
        }
    }

    Ok(())
}

/// The standby as the primary saw it once a mode settled.
#[derive(Debug, Clone)]
struct Standby {
    application_name: Option<String>,
    client_addr: Option<String>,
    sync_state: Option<String>,
}

fn push(
    report: &mut report::Report,
    args: &Args,
    run: Run,
    standby: &Standby,
    source: sequencer::Source,
    payload: usize,
    measured: &sequencer::Measured,
) {
    let mode = run.mode;
    let mode_name = label(mode);
    let source_name = sequencer::label(source);
    let append = measured.load.latency.summary();
    let lag = measured.lag.summary();
    let drain_rate = measured
        .drain
        .map(|drain| measure::per_second(drain.events, drain.elapsed));
    let record = json!({
        "bench": "sync-replica",
        "mode": mode_name,
        "round": run.round,
        "source": source_name,
        "payload_bytes": payload,
        "concurrency": args.concurrency,
        "target_rate": args.rate,
        "synchronous_commit": "on",
        "failover_slot": mode == Mode::Sync,
        "standby": {
            "host": args
                .standby_host
                .to_possible_value()
                .map(|value| value.get_name().to_owned()),
            "application_name": standby.application_name,
            "client_addr": standby.client_addr,
            "sync_state": standby.sync_state,
        },
        "backlog": args.backlog,
        "drain_events_per_s": drain_rate,
        "seconds": measured.load.elapsed.as_secs_f64(),
        "events": measured.load.events,
        "appended_events_per_s": measured.load.events_per_second(),
        "sequenced_events_per_s": measure::per_second(measured.load.events, measured.sequenced),
        "append_latency": append.json(),
        "lag": lag.json(),
        "announced_before_return": measured.early,
        "recovering": measured.recovering,
        "errors": measured.load.errors,
        "first_error": measured.load.first_error,
    });
    report.push(
        record,
        vec![
            run.round.to_string(),
            mode_name,
            source_name,
            payload.to_string(),
            report::rate(measured.load.events_per_second()),
            report::ms(append.p50),
            report::ms(append.p99),
            report::ms(append.max),
            report::ms(lag.p50),
            report::ms(lag.p99),
            report::ms(lag.max),
            measured.recovering.to_string(),
        ],
    );
}

/// The `sequencer` benchmark's options for one source and payload of this run.
fn sequencer_args(args: &Args, source: sequencer::Source, payload: usize) -> sequencer::Args {
    sequencer::Args {
        sources: vec![source],
        payloads: vec![payload],
        concurrency: args.concurrency,
        rate: args.rate,
        duration: args.duration,
        backlog: args.backlog,
        streams: args.streams,
        synchronous_commit: database::SynchronousCommit::On,
        catch_up_limit: args.catch_up_limit,
    }
}

/// The mode the primary's settings describe; fails on any other setting of the two.
async fn current_mode(conn: &mut PgConnection) -> Result<Mode> {
    let names = setting(conn, "synchronous_standby_names").await?;
    let slots = setting(conn, "synchronized_standby_slots").await?;

    match (names.as_str(), slots.as_str()) {
        ("", "") => Ok(Mode::Async),
        (STANDBY_NAME, STANDBY_NAME) => Ok(Mode::Sync),
        _ => bail!(
            "synchronous_standby_names is {names:?} and synchronized_standby_slots is {slots:?}; \
             sync-replica sets them only from both empty or both {STANDBY_NAME:?}"
        ),
    }
}

/// The name of the standby and of its physical slot, as the SQL in `sql/server` spells it.
const STANDBY_NAME: &str = "pges_standby";

/// Applies `mode`, waits until the primary reports the standby in it, and returns the standby.
async fn set_mode(conn: &mut PgConnection, mode: Mode) -> Result<Standby> {
    let (names, slots, wanted) = match mode {
        Mode::Async => (
            &sql::statement::ASYNCHRONOUS_STANDBY,
            &sql::statement::NO_STANDBY_SLOTS,
            "async",
        ),
        Mode::Sync => (
            &sql::statement::SYNCHRONOUS_STANDBY,
            &sql::statement::STANDBY_SLOTS,
            "sync",
        ),
    };
    conn.execute(names.sql())
        .await
        .context("changing the replication mode; the role must be a superuser")?;
    conn.execute(slots.sql()).await?;
    conn.execute(sql::statement::RELOAD.sql()).await?;

    let deadline = tokio::time::Instant::now() + SETTLE_LIMIT;
    loop {
        let applied = current_mode(conn).await.ok() == Some(mode);
        let standby = standby(conn).await?;
        let state = standby
            .as_ref()
            .and_then(|standby| standby.sync_state.as_deref());
        if applied && state == Some(wanted) {
            return standby.context("the standby disconnected");
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "the primary did not report the standby as {wanted} within {SETTLE_LIMIT:?} (settings \
             applied: {applied}, standby state: {state:?}). The standby's application_name must be \
             {STANDBY_NAME}, and a setting on the server's command line overrides ALTER SYSTEM"
        );
        tokio::time::sleep(SETTLE_POLL).await;
    }
}

async fn standby(conn: &mut PgConnection) -> Result<Option<Standby>> {
    let row = sql::statement::standby::Query::fixed()
        .bind(sql::statement::standby::Params {})
        .fetch_optional(&mut *conn)
        .await
        .context("reading pg_stat_replication")?;

    Ok(row.map(|row| Standby {
        application_name: row.application_name,
        client_addr: row.client_addr,
        sync_state: row.sync_state,
    }))
}

async fn setting(conn: &mut PgConnection, name: &str) -> Result<String> {
    let value = sql::statement::setting::Query::fixed()
        .bind(sql::statement::setting::Params { name })
        .fetch_one(&mut *conn)
        .await?
        .value;

    Ok(value.unwrap_or_default())
}

fn label(mode: Mode) -> String {
    mode.to_possible_value()
        .map_or_else(|| format!("{mode:?}"), |value| value.get_name().to_owned())
}

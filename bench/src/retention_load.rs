//! Retention under load: how long `Admin::apply_retention` takes to drop old time leaves while writers
//! append, `load`s run and a subscription reads, and what the drops do to their latency and lag.
//!
//! In one scratch database: the bench category gets daily leaves from `--days` days before today, created
//! with the statements `Admin::maintain` runs, and `--events` single-event commits spread evenly over them,
//! each on a stream of its own, so retention finds no long-lived stream. A sequencer with the logical
//! source runs throughout and sequences them. `--load-streams` streams of `--length` events are written
//! today. The database caps transactions at the store's `max_txn_age`, as retention requires of the
//! writers.
//!
//! Two phases follow, each with a new subscription of the category that starts at the log's end. After
//! `--warmup`, for `--duration`, writers append single events to `--streams` streams at `--rate` events per
//! second together, and loaders `load` the load streams at `--load-rate` loads per second together, both
//! open loop:
//!
//! - `baseline`: nothing else runs;
//! - `retention`: `--runs` retention runs start at even intervals. Run `r` of `n` sets a window that keeps
//!   `days - (days - 2) * r / n` days and applies it, so each run drops the leaves the window no longer keeps.
//!
//! The subscription's lag is from an append returning to its handler receiving the event, as in `wake`.
//! A retention run that ends after `--duration` delays the end of the phase, and the report says so. The
//! baseline runs first, so the retention phase meets a larger leaf for today and warmer caches; compare
//! phases of one run, not across runs of other sizes.

use std::{
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum as _;
use serde_json::json;
use sqlx::{Executor as _, PgPool};
use tokio::{sync::oneshot, time::Instant};
use url::Url;

use pges::core::{event::Event as _, stream, version};
use pges::postgres::{
    limit, retention,
    sql::{self as postgres_sql, template, typed::Query as _},
    store,
};
use pges::replication::config;
use pges::sequencer::{logical, sequencer, source, watch};
use pges::subscribe::{
    subscription::{self, StoreExt},
    waker,
};

use crate::{database, event, measure, partitions, report, run_pg, sql, wake};

/// Options of `pges-bench retention-load`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// Daily leaves before today that the fill writes to; retention drops all but the last two.
    #[arg(long, default_value_t = 30)]
    pub days: u32,
    /// Commits spread over the leaves, one stream each.
    #[arg(long, default_value_t = 100_000)]
    pub events: u64,
    /// Retention runs in the retention phase, at even intervals.
    #[arg(long, default_value_t = 5)]
    pub runs: u32,
    /// Events per second all writers aim for together.
    #[arg(long, default_value_t = 500)]
    pub rate: u64,
    /// Loads per second all loaders aim for together.
    #[arg(long, default_value_t = 200)]
    pub load_rate: u64,
    /// Concurrent writers, and as many loaders.
    #[arg(long, default_value_t = 8)]
    pub concurrency: usize,
    /// Streams the appends spread over.
    #[arg(long, default_value_t = 10_000)]
    pub streams: usize,
    /// Streams the loads pick from.
    #[arg(long, default_value_t = 100)]
    pub load_streams: usize,
    /// Events in each load stream.
    #[arg(long, default_value_t = 20)]
    pub length: usize,
    /// How long each phase measures.
    #[arg(long, default_value = "10s", value_parser = crate::parse_duration)]
    pub duration: Duration,
    /// How long each phase runs unmeasured first, once its subscription runs.
    #[arg(long, default_value = "2s", value_parser = crate::parse_duration)]
    pub warmup: Duration,
    /// Bytes of payload per event.
    #[arg(long, default_value_t = 100)]
    pub payload: usize,
    /// How long to wait for sequencing or the subscription before giving up.
    #[arg(long, default_value = "300s", value_parser = crate::parse_duration)]
    pub limit: Duration,
}

/// The days the last retention run keeps: today's leaf, which the writers and load streams use, and
/// yesterday's, which holds commits less than a day old and is within `max_clock_skew` of the window.
pub const KEEP_DAYS_AT_LEAST: u32 = 2;

/// Runs both phases.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    ensure!(
        args.runs > 0 && args.days >= KEEP_DAYS_AT_LEAST + args.runs,
        "--runs must be at least 1, and --days at least --runs + {KEEP_DAYS_AT_LEAST}, so each run drops a leaf"
    );
    ensure!(
        args.events > 0 && args.streams > 0 && args.load_streams > 0 && args.length > 0,
        "--events, --streams, --load-streams and --length must be at least 1"
    );
    ensure!(
        args.rate > 0 && args.load_rate > 0,
        "--rate and --load-rate must be at least 1"
    );

    let mut report = report::Report::new(
        "retention-load",
        &[
            "what",
            "appends/s",
            "append p50/p99/max ms",
            "loads/s",
            "load p50/p99/max ms",
            "lag p50/p99/max ms",
            "retention s",
        ],
    );
    let scratch = server.scratch().await?;
    let result = measure_all(&scratch, args, &mut report).await;
    scratch.cleanup().await?;
    result?;

    Ok(report)
}

/// Whether a phase applies retention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Phase {
    Baseline,
    Retention,
}

impl Phase {
    fn label(self) -> String {
        self.to_possible_value()
            .map_or_else(|| format!("{self:?}"), |value| value.get_name().to_owned())
    }
}

/// What every phase shares.
struct Setup {
    store: store::Store,
    watch: watch::Watch,
    writer_role: String,
    load_streams: Arc<[stream::StreamId]>,
}

async fn measure_all(
    scratch: &database::Scratch,
    args: &Args,
    report: &mut report::Report,
) -> Result<()> {
    let url = Url::parse(scratch.url()).context("parsing the scratch database URL")?;
    let database = url.path().trim_start_matches('/').to_owned();

    // Appends, loads, the subscription and retention's sessions share it; none waits for a connection.
    let pool = scratch
        .pool(u32::try_from(args.concurrency)?.saturating_mul(2) + SPARE_CONNECTIONS)
        .await?;
    let store = prepare(&pool, &database, args).await?;
    fill(&pool, &store, args).await?;
    let writer_role = sql::statement::current_user::Query::fixed()
        .bind(sql::statement::current_user::Params {})
        .fetch_one(&pool)
        .await?
        .role;

    let sequencer_pool = scratch.pool(SEQUENCER_CONNECTIONS).await?;
    let mut source = logical::LogicalSource::new(
        sequencer_pool.clone(),
        config::Config::from_url(scratch.url())?,
        logical::LogicalConfig::default(),
    );
    // The store already holds the filled commits, so bootstrap halts and resequence writes their log rows
    // in commit id order. Sequenced as they come, the template commit, the newest, would come first, and
    // retention would find the leaves' commits after it unsequenced.
    match source.bootstrap().await {
        Ok(_) => {}
        Err(source::SourceError::Halt(_)) => {
            source
                .resequence(&logical::ResequenceConfig::new(limit::WriterRoles::one(
                    writer_role.clone(),
                )))
                .await
                .context("resequencing the filled commits")?;
        }
        Err(error) => return Err(error).context("bootstrapping the logical source"),
    }
    let sequencer = sequencer::Sequencer::new(
        sequencer_pool.clone(),
        source,
        sequencer::SequencerConfig::default(),
    );
    let watch = sequencer.watch();
    let (stop, stopped) = oneshot::channel::<()>();
    let sequencing = tokio::spawn(sequencer.run(async { stopped.await.unwrap_or_default() }));

    let measured = async {
        let load_streams = load_streams(&store, &watch, args).await?;
        let setup = Setup {
            store: store.clone(),
            watch,
            writer_role,
            load_streams,
        };
        for phase in [Phase::Baseline, Phase::Retention] {
            let measured = measure_phase(&setup, phase, args).await?;
            push_phase(report, phase, &measured, args);
        }
        anyhow::Ok(())
    }
    .await;

    let _ = stop.send(());
    let ended = sequencing.await;
    sequencer_pool.close().await;
    pool.close().await;
    measured?;
    ended.context("the sequencer panicked")??;

    Ok(())
}

/// Connections the pool keeps beyond the writers and loaders, for the subscription and retention.
const SPARE_CONNECTIONS: u32 = 4;

/// The sequencer's pool, as in the other benchmarks that run one.
const SEQUENCER_CONNECTIONS: u32 = 8;

/// Opens the store, creates the category with its past leaves, and caps the database's transactions.
async fn prepare(pool: &PgPool, database: &str, args: &Args) -> Result<store::Store> {
    let mut config = store::StoreConfig::new(pges::core::store_name!("bench"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(store::StoreDefinition::default());
    let store = store::Store::open(pool.clone(), config)
        .await
        .context("opening the store")?;

    let category = event::BenchEvent::CATEGORY;
    let values = template::Values::new()
        .store(postgres_sql::store_name(&store))
        .category(category);
    partitions::create_leaves(pool, &values, category, i64::from(args.days))
        .await
        .context("creating the category and its leaves")?;
    store
        .admin()
        .maintain()
        .await
        .context("creating the log partitions")?;
    store
        .register::<event::BenchEvent>()
        .await
        .context("registering the event type")?;

    let database = partitions::ident(database)?;
    pool.execute(sql::statement::TRANSACTION_TIMEOUT.render_text(
        &template::Values::new().ident(template::IdentPlaceholder::Database, &database),
    ))
    .await
    .context("capping the database's transactions")?;

    Ok(store)
}

/// Fills the past leaves with generated commits.
async fn fill(pool: &PgPool, store: &store::Store, args: &Args) -> Result<()> {
    // One real append gives a payload frame the subscriptions can decode; every generated commit copies it.
    let template_event = event::BenchEvent::sized(args.payload, &mut event::Rng::new(18));
    store
        .append(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            std::slice::from_ref(&template_event),
        )
        .await
        .context("appending the template event")?;
    let values = template::Values::new().store(postgres_sql::store_name(store));
    let filled = sql::statement::fill::Query::render(&values)
        .bind(sql::statement::fill::Params {
            events: i32::try_from(args.events)?,
            streams: i32::try_from(args.events)?,
            back: i32::try_from(args.days)?,
        })
        .execute(pool)
        .await
        .context("filling the leaves")?;
    ensure!(
        filled.rows_affected() == args.events,
        "filled {} commits",
        filled.rows_affected()
    );
    sql::statement::fill_retained_streams::Query::render(&values)
        .bind(sql::statement::fill_retained_streams::Params {})
        .execute(pool)
        .await
        .context("writing the filled streams")?;

    Ok(())
}

/// Waits until the sequencer has sequenced the filled commits, then writes the load streams.
async fn load_streams(
    store: &store::Store,
    watch: &watch::Watch,
    args: &Args,
) -> Result<Arc<[stream::StreamId]>> {
    let target = args.events + 1;
    let mut high_water = watch.high_water(store.store_id());
    tokio::time::timeout(
        args.limit,
        high_water.wait_for(|high_water| high_water.store().get() >= target),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the log did not reach {target} within {:?}", args.limit))?
    .context("the sequencer is gone")?;

    let events = event::BenchEvent::batch(args.length, args.payload, &mut event::Rng::new(19));
    let load_streams: Arc<[stream::StreamId]> = (0..args.load_streams)
        .map(|_| stream::StreamId::new_v7())
        .collect();
    for id in load_streams.iter() {
        store
            .append(*id, version::ExpectedVersion::NoStream, &events)
            .await?;
    }
    // As autovacuum would, so no analyze of the filled tables starts during a phase.
    store
        .pool()
        .execute(sql::statement::VACUUM_ANALYZE.sql())
        .await?;

    Ok(load_streams)
}

/// What one phase measured.
struct Measured {
    appends: measure::Load,
    loads: measure::Load,
    lag: measure::Latency,
    delivered: u64,
    early: u64,
    recovering: u64,
    runs: Vec<RetentionRun>,
    /// From the measurement's start to the end of the last retention run, when that is after `--duration`.
    overran: Option<Duration>,
}

/// One retention run of the retention phase.
struct RetentionRun {
    keep_days: u32,
    /// From the measurement's start.
    started: Duration,
    elapsed: Duration,
    dropped: usize,
    log_partitions: usize,
    refused: Vec<String>,
}

async fn measure_phase(setup: &Setup, phase: Phase, args: &Args) -> Result<Measured> {
    let returned: wake::Returned = Arc::new(RwLock::new(Default::default()));
    let measuring = Arc::new(AtomicBool::new(false));
    let delivered = Arc::new(Mutex::new(wake::Delivered::new()?));
    let recovering = Arc::new(AtomicU64::new(0));
    let name =
        subscription::SubscriptionName::parse(format!("bench.retention-load-{}", phase.label()))
            .context("a subscription name")?;
    let handle = setup
        .store
        .subscription(name)
        .start(subscription::Start::Now)
        .category::<event::BenchEvent>()
        .waker(waker::inproc::InprocWaker::new(
            setup.watch.high_water(setup.store.store_id()),
        ))
        .run(wake::LagHandler {
            returned: returned.clone(),
            measuring: measuring.clone(),
            delivered: delivered.clone(),
        })
        .spawn();
    wake::count_recovering(handle.status_changes(), recovering.clone());

    let measured = async {
        run_pg::wait_running(&handle, args.limit).await?;
        let (appends, loads, runs, overran) =
            drive(setup, phase, &returned, &measuring, args).await?;
        let head = wake::head_after(setup.store.pool(), &returned, args.limit).await?;
        wake::every_subscription_reaches(std::slice::from_ref(&handle), head, args.limit).await?;
        anyhow::Ok((appends, loads, runs, overran))
    }
    .await;
    handle.shutdown().await?;
    let (appends, loads, runs, overran) = measured?;

    let (lag, delivered, early) = wake::merge_lag(&[delivered], &returned)?;
    Ok(Measured {
        appends,
        loads,
        lag,
        delivered,
        early,
        recovering: recovering.load(Ordering::Relaxed),
        runs,
        overran,
    })
}

/// Runs the writers and loaders for `--warmup`, then measures them for `--duration` beside the phase's
/// retention runs.
async fn drive(
    setup: &Setup,
    phase: Phase,
    returned: &wake::Returned,
    measuring: &Arc<AtomicBool>,
    args: &Args,
) -> Result<(
    measure::Load,
    measure::Load,
    Vec<RetentionRun>,
    Option<Duration>,
)> {
    let streams: Arc<[stream::StreamId]> = (0..args.streams)
        .map(|_| stream::StreamId::new_v7())
        .collect();
    let appends = wake::TimedAppend {
        store: setup.store.clone(),
        streams,
        events: event::BenchEvent::batch(64, args.payload, &mut event::Rng::new(20)).into(),
        returned: returned.clone(),
        measuring: measuring.clone(),
    };
    let loads = LoadOperation {
        store: setup.store.clone(),
        streams: setup.load_streams.clone(),
        length: args.length as u64,
    };
    let workers = args.concurrency.max(1);
    let append_pacing =
        measure::Pacing::Every(Duration::from_secs_f64(workers as f64 / args.rate as f64));
    let load_pacing = measure::Pacing::Every(Duration::from_secs_f64(
        workers as f64 / args.load_rate as f64,
    ));

    if !args.warmup.is_zero() {
        let (warm_appends, warm_loads) = tokio::join!(
            measure::drive(appends.clone(), workers, args.warmup, append_pacing, 21),
            measure::drive(loads.clone(), workers, args.warmup, load_pacing, 22),
        );
        for warm in [warm_appends?, warm_loads?] {
            if let Some(error) = warm.first_error {
                bail!("warming up: {error}");
            }
        }
    }

    measuring.store(true, Ordering::Relaxed);
    let started = Instant::now();
    let (appended, loaded, runs) = tokio::join!(
        measure::drive(appends, workers, args.duration, append_pacing, 23),
        measure::drive(loads, workers, args.duration, load_pacing, 24),
        apply_retention(setup, phase, started, args),
    );
    let ended = started.elapsed();
    measuring.store(false, Ordering::Relaxed);
    let overran = (ended > args.duration + RETENTION_SLACK).then_some(ended);

    Ok((appended?, loaded?, runs?, overran))
}

/// How far past `--duration` a phase may end before the report says retention ran past the load: the
/// drivers' last calls end a little after `--duration` even without retention.
const RETENTION_SLACK: Duration = Duration::from_millis(100);

/// Applies `--runs` retention runs at even intervals from `started`, each keeping fewer days than the last.
async fn apply_retention(
    setup: &Setup,
    phase: Phase,
    started: Instant,
    args: &Args,
) -> Result<Vec<RetentionRun>> {
    if phase == Phase::Baseline {
        return Ok(Vec::new());
    }

    let admin = setup.store.admin();
    let config =
        retention::RetentionConfig::new(limit::WriterRoles::one(setup.writer_role.clone()));
    let interval = args.duration / args.runs;
    let mut runs = Vec::new();
    for run in 1..=args.runs {
        tokio::time::sleep_until(started + interval * (run - 1) + interval / 2).await;
        let keep_days = args.days - (args.days - KEEP_DAYS_AT_LEAST) * run / args.runs;
        admin
            .set_retention(
                event::BenchEvent::CATEGORY,
                retention::Retention::Window {
                    keep: DAY * keep_days,
                    then: retention::AfterWindow::Drop,
                },
            )
            .await?;

        let run_started = Instant::now();
        let applied = admin.apply_retention(&config).await?;
        runs.push(RetentionRun {
            keep_days,
            started: run_started.duration_since(started),
            elapsed: run_started.elapsed(),
            dropped: applied.dropped.len(),
            log_partitions: applied.log_partitions.len(),
            refused: applied
                .refused
                .iter()
                .map(|refusal| format!("{refusal:?}"))
                .collect(),
        });
    }

    Ok(runs)
}

/// One day, the unit of the retention windows.
const DAY: Duration = Duration::from_secs(86_400);

/// A `load` of a load stream, checked for its length.
#[derive(Clone)]
struct LoadOperation {
    store: store::Store,
    streams: Arc<[stream::StreamId]>,
    length: u64,
}

impl measure::Operation for LoadOperation {
    async fn call(&self, rng: &mut event::Rng) -> Result<u64> {
        let stream = self.streams[rng.below(self.streams.len())];
        let loaded = self.store.load::<event::Counter>(stream).await?;
        ensure!(
            loaded.state().events == self.length,
            "loaded {} events, expected {}",
            loaded.state().events,
            self.length
        );

        Ok(loaded.state().events)
    }
}

fn push_phase(report: &mut report::Report, phase: Phase, measured: &Measured, args: &Args) {
    let append = measured.appends.latency.summary();
    let load = measured.loads.latency.summary();
    let lag = measured.lag.summary();
    let retention_seconds: f64 = measured
        .runs
        .iter()
        .map(|run| run.elapsed.as_secs_f64())
        .sum();
    let triple = |summary: &measure::Summary| {
        format!(
            "{} / {} / {}",
            report::ms(summary.p50),
            report::ms(summary.p99),
            report::ms(summary.max)
        )
    };
    report.push(
        json!({
            "bench": "retention-load",
            "what": phase.label(),
            "days": args.days,
            "filled_events": args.events,
            "runs": measured.runs.len(),
            "target_rate": args.rate,
            "target_load_rate": args.load_rate,
            "concurrency": args.concurrency,
            "payload_bytes": args.payload,
            "seconds": measured.appends.elapsed.as_secs_f64(),
            "appends": measured.appends.calls,
            "appended_events_per_s": measured.appends.events_per_second(),
            "append_latency": append.json(),
            "loads": measured.loads.calls,
            "loads_per_s": measured.loads.calls_per_second(),
            "load_latency": load.json(),
            "delivered": measured.delivered,
            "lag": lag.json(),
            "delivered_before_return": measured.early,
            "recovering": measured.recovering,
            "retention_seconds": retention_seconds,
            "overran_seconds": measured.overran.map(|overran| overran.as_secs_f64()),
            "errors": measured.appends.errors + measured.loads.errors,
            "first_error": measured
                .appends
                .first_error
                .clone()
                .or_else(|| measured.loads.first_error.clone()),
        }),
        vec![
            phase.label(),
            report::rate(measured.appends.events_per_second()),
            triple(&append),
            report::rate(measured.loads.calls_per_second()),
            triple(&load),
            triple(&lag),
            match phase {
                Phase::Baseline => "-".into(),
                Phase::Retention => format!("{retention_seconds:.2}"),
            },
        ],
    );

    for (index, run) in measured.runs.iter().enumerate() {
        if run.dropped == 0 || !run.refused.is_empty() {
            eprintln!(
                "warning: retention run {} dropped {} leaves and was refused {:?}; its time is not that of a drop",
                index + 1,
                run.dropped,
                run.refused
            );
        }
        report.push(
            json!({
                "bench": "retention-load",
                "what": "retention run",
                "run": index + 1,
                "keep_days": run.keep_days,
                "started_seconds": run.started.as_secs_f64(),
                "seconds": run.elapsed.as_secs_f64(),
                "dropped": run.dropped,
                "log_partitions_dropped": run.log_partitions,
                "refused": run.refused,
            }),
            vec![
                format!(
                    "run {} (keep {}d, {} dropped, {} refused)",
                    index + 1,
                    run.keep_days,
                    run.dropped,
                    run.refused.len()
                ),
                "-".into(),
                "-".into(),
                "-".into(),
                "-".into(),
                "-".into(),
                format!("{:.2}", run.elapsed.as_secs_f64()),
            ],
        );
    }
}

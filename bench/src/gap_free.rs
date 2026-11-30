//! Does the sequencer earn its complexity? pges against the simpler ways to give readers a gap-free, tail-safe
//! log, under the same concurrent writers: append throughput and latency, the time from a commit to a tailing
//! reader seeing it, and the CPU each costs.
//!
//! The arms:
//!
//! - `sequencer`: pges as shipped. Writers append to a store, a sequencer (logical or outbox source) assigns
//!   log positions, and the tailing reader is a subscription of the bench category woken by the sequencer's
//!   in-process watch.
//! - `pges-append-only`: pges's append with no sequencer and no reader. It has no visibility to measure; it
//!   separates what pges's append costs over a bare INSERT from what ordering costs.
//! - `frontier-lock`: a plain events table. A statement-level trigger takes the next block of positions from
//!   a one-row frontier under `SELECT ... FOR UPDATE`, held until commit, so commits are serialised in
//!   position order (`sql/gap_free/frontier_schema.sql`). The reader reads `position > cursor`.
//! - `watermark`: a plain events table with a sequence id and no sequencer. Each row records its transaction
//!   id, and the reader reads only below the xmin of its snapshot, in (transaction id, id) order
//!   (`sql/gap_free/watermark_read.sql` says why that never skips).
//!
//! The table arms run once per `--wakes`: their reader polls every `--poll-interval`, or also wakes on a
//! NOTIFY that a statement trigger sends on every append. The two table arms write one statement per commit,
//! in a transaction of its own: the least work, and the shortest lock, either design allows.
//!
//! Each case runs in a scratch database of its own. The reader starts from the beginning before the writers.
//! Writers append for `--warmup`, then for `--duration` measured; then the run waits until the reader has
//! seen every commit, or `--catch-up-limit` passes. The visibility latency of a commit is the time from its
//! append returning to the reader holding all of its events. A commit the reader saw before its append
//! returned counts as zero, and the report says how many did.
//!
//! With `--long-transaction`, an unrelated session takes a transaction id when the measured appends start and
//! holds it open that long. The commits that returned meanwhile get a latency of their own,
//! `visibility_during_hold`. Transaction ids are server-wide, so this is what any long transaction on the
//! server does to the watermark's horizon.
//!
//! The CPU of the measured appends is recorded from `/proc` (Linux only): this process's (`client_cpu_cores`,
//! including the sequencer and the reader) and the rest of the machine's busy time (`server_cpu_cores`, the
//! server's on a machine that runs nothing else).
//!
//! Every case with a reader checks what it saw against what the writers committed: every committed event
//! exactly once (`missing`, `duplicates`, `unknown`), the reader's order keys strictly increasing with each
//! commit's events together (`out_of_order`), and a commit that returned before another started read before
//! it (`real_time_violations`). A case that fails a check is reported with `correct` false, so its numbers do
//! not pass for those of a working log.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use serde_json::json;
use sqlx::{Executor as _, PgPool, postgres::PgListener};
use tokio::{sync::oneshot, time::Instant};
use uuid::Uuid;

use pges::core::{stream, version};
use pges::postgres::{
    sql::typed::{self, Query as _},
    store,
};
use pges::replication::config;
use pges::sequencer::{logical, outbox, sequencer as pges_sequencer};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    waker,
};

use crate::{append, database, event, measure, report, sequencer, sql, wake};

/// Options of `pges-bench gap-free`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// Arms to compare, comma-separated.
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "sequencer,pges-append-only,frontier-lock,watermark"
    )]
    pub arms: Vec<Arm>,
    /// How the table arms' reader learns of new rows, comma-separated: each table arm runs once per wake.
    #[arg(long, value_enum, value_delimiter = ',', default_value = "poll,notify")]
    pub wakes: Vec<Wake>,
    /// Concurrent writers, comma-separated: one measurement per count.
    #[arg(long, value_delimiter = ',', default_value = "1,4,16,64")]
    pub writers: Vec<usize>,
    /// Events per commit, comma-separated: one measurement per count.
    #[arg(long, value_delimiter = ',', default_value = "1,10")]
    pub events_per_commit: Vec<usize>,
    /// Commits per second all writers aim for together; 0 appends as fast as they can.
    #[arg(long, default_value_t = 0)]
    pub rate: u64,
    /// How long each case appends, measured.
    #[arg(long, default_value = "5s", value_parser = crate::parse_duration)]
    pub duration: Duration,
    /// How long each case appends unmeasured first, once the reader runs.
    #[arg(long, default_value = "1s", value_parser = crate::parse_duration)]
    pub warmup: Duration,
    /// Bytes of payload per event.
    #[arg(long, default_value_t = 100)]
    pub payload: usize,
    /// Streams the pges arms' appends spread over.
    #[arg(long, default_value_t = 10_000)]
    pub streams: usize,
    /// The sequencer arm's source.
    #[arg(long, value_enum, default_value = "logical")]
    pub source: sequencer::Source,
    /// How long the table arms' reader waits after a read that found fewer rows than `--read-batch`, unless
    /// a NOTIFY wakes it first.
    #[arg(long, default_value = "10ms", value_parser = crate::parse_duration)]
    pub poll_interval: Duration,
    /// The most rows the table arms' reader reads at once.
    #[arg(long, default_value_t = 1024)]
    pub read_batch: u32,
    /// How long an unrelated session holds a transaction id open from the start of the measured appends; 0
    /// for none. `pges-append-only` has no reader and does not run with it.
    #[arg(long, default_value = "0s", value_parser = crate::parse_duration)]
    pub long_transaction: Duration,
    /// The writers' synchronous_commit. The pges-testing servers run with it off.
    #[arg(long, value_enum, default_value = "server")]
    pub synchronous_commit: database::SynchronousCommit,
    /// How long to wait for the reader to see every commit after the writers stop.
    #[arg(long, default_value = "60s", value_parser = crate::parse_duration)]
    pub catch_up_limit: Duration,
}

/// How the log gets its gap-free order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Arm {
    /// pges: a store, its sequencer and a subscription.
    Sequencer,
    /// pges's append alone: no sequencer, no reader.
    PgesAppendOnly,
    /// A trigger assigns positions under a one-row frontier lock held to commit.
    FrontierLock,
    /// A sequence id and the transaction id per row; readers stay below the snapshot's xmin.
    Watermark,
}

/// How a table arm's reader learns of new rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Wake {
    /// It reads again every `--poll-interval`.
    Poll,
    /// It listens for the NOTIFY every append sends, and reads every `--poll-interval` too.
    Notify,
}

/// The NOTIFY channel of the table arms; `sql/gap_free/*_notify.sql` send on it.
pub const NOTIFY_CHANNEL: &str = "bench_gap_free";

/// Runs every (events per commit, writers, arm, wake) case.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    if args.writers.contains(&0) || args.events_per_commit.contains(&0) || args.read_batch == 0 {
        bail!("--writers, --events-per-commit and --read-batch must be at least 1");
    }
    if args.wakes.is_empty() {
        bail!("--wakes needs at least one wake");
    }

    let mut report = report::Report::new(
        "gap-free",
        &[
            "arm",
            "wake",
            "writers",
            "ev/commit",
            "commits/s",
            "events/s",
            "append p50 ms",
            "append p99 ms",
            "visible p50 ms",
            "visible p99 ms",
            "visible max ms",
            "hold p99 ms",
            "server CPU",
            "client CPU",
            "missing",
            "dup",
            "order",
            "correct",
        ],
    );
    for case in cases(args) {
        let scratch = server.scratch().await?;
        let result = measure_case(&scratch, case, args).await;
        scratch.cleanup().await?;
        push(&mut report, case, args, &result?);
    }

    Ok(report)
}

/// One measurement.
#[derive(Debug, Clone, Copy)]
struct Case {
    arm: Arm,
    /// The table arms' wake; `None` for the pges arms.
    wake: Option<Wake>,
    writers: usize,
    events_per_commit: usize,
}

fn cases(args: &Args) -> Vec<Case> {
    let mut cases = Vec::new();
    for &events_per_commit in &args.events_per_commit {
        for &writers in &args.writers {
            for &arm in &args.arms {
                let wakes = match arm {
                    Arm::Sequencer => vec![None],
                    Arm::PgesAppendOnly if !args.long_transaction.is_zero() => vec![],
                    Arm::PgesAppendOnly => vec![None],
                    Arm::FrontierLock | Arm::Watermark => {
                        args.wakes.iter().copied().map(Some).collect()
                    }
                };
                cases.extend(wakes.into_iter().map(|wake| Case {
                    arm,
                    wake,
                    writers,
                    events_per_commit,
                }));
            }
        }
    }

    cases
}

/// What one case measured.
struct Measured {
    load: measure::Load,
    /// The measured appends' CPU; `None` off Linux.
    cpu: Option<Cpu>,
    /// What the reader saw; `None` without one.
    tailed: Option<Tailed>,
    /// How often the sequencer or the subscription reported `Recovering`; `None` for the other arms.
    recovering: Option<u64>,
}

/// What the reader saw, checked, and how long commits took to reach it.
struct Tailed {
    check: Check,
    visibility: measure::Latency,
    /// The commits that returned while the long transaction was open; `None` without one.
    during_hold: Option<measure::Latency>,
    /// Measured commits the reader held before their append returned.
    early: u64,
}

/// What the reader saw against what the writers committed.
#[derive(Debug, Clone, Copy, Default)]
pub struct Check {
    /// Commits the writers committed.
    pub committed: u64,
    /// Committed commits the reader did not see all events of.
    pub missing: u64,
    /// Events seen more than once, and commits whose events were not read together.
    pub duplicates: u64,
    /// Commits seen that no writer reported committed.
    pub unknown: u64,
    /// Reads whose order key did not grow.
    pub out_of_order: u64,
    /// Commits read after one that started only once they had returned.
    pub real_time_violations: u64,
}

impl Check {
    /// Whether the reader saw every committed event exactly once, in a consistent order.
    pub fn passed(&self) -> bool {
        self.missing == 0
            && self.duplicates == 0
            && self.unknown == 0
            && self.out_of_order == 0
            && self.real_time_violations == 0
    }
}

/// CPU used per second of the measured appends, in cores.
#[derive(Debug, Clone, Copy)]
struct Cpu {
    client: f64,
    server: f64,
}

fn push(report: &mut report::Report, case: Case, args: &Args, measured: &Measured) {
    let name = label(case.arm);
    let wake_name = case.wake.map(wake_label);
    let append_latency = measured.load.latency.summary();
    let tailed = measured.tailed.as_ref();
    let check = tailed.map(|tailed| tailed.check);
    let visibility = tailed.map(|tailed| tailed.visibility.summary());
    let during_hold = tailed
        .and_then(|tailed| tailed.during_hold.as_ref())
        .map(measure::Latency::summary);
    let source = match case.arm {
        Arm::Sequencer => Some(sequencer::label(args.source)),
        Arm::PgesAppendOnly | Arm::FrontierLock | Arm::Watermark => None,
    };
    let poll_interval_ms = case.wake.map(|_| args.poll_interval.as_secs_f64() * 1000.0);
    let record = json!({
        "bench": "gap-free",
        "arm": name,
        "wake": wake_name,
        "source": source,
        "writers": case.writers,
        "events_per_commit": case.events_per_commit,
        "payload_bytes": args.payload,
        "target_rate": args.rate,
        "poll_interval_ms": poll_interval_ms,
        "long_transaction_s": args.long_transaction.as_secs_f64(),
        "synchronous_commit": format!("{:?}", args.synchronous_commit).to_lowercase(),
        "seconds": measured.load.elapsed.as_secs_f64(),
        "commits": measured.load.calls,
        "events": measured.load.events,
        "commits_per_s": measured.load.calls_per_second(),
        "events_per_s": measured.load.events_per_second(),
        "append_latency": append_latency.json(),
        "visibility": visibility.map(|summary| summary.json()),
        "visibility_during_hold": during_hold.map(|summary| summary.json()),
        "visible_before_return": tailed.map(|tailed| tailed.early),
        "server_cpu_cores": measured.cpu.map(|cpu| cpu.server),
        "client_cpu_cores": measured.cpu.map(|cpu| cpu.client),
        "committed": check.map(|check| check.committed),
        "missing": check.map(|check| check.missing),
        "duplicates": check.map(|check| check.duplicates),
        "unknown": check.map(|check| check.unknown),
        "out_of_order": check.map(|check| check.out_of_order),
        "real_time_violations": check.map(|check| check.real_time_violations),
        "correct": check.map(|check| check.passed()),
        "recovering": measured.recovering,
        "errors": measured.load.errors,
        "first_error": measured.load.first_error,
    });
    if let Some(check) = check.filter(|check| !check.passed()) {
        eprintln!("gap-free: {name} failed its check: {check:?}");
    }

    let dash = || "-".to_owned();
    let ms = |summary: Option<measure::Summary>, pick: fn(&measure::Summary) -> u64| {
        summary.map_or_else(dash, |summary| report::ms(pick(&summary)))
    };
    let count = |pick: fn(&Check) -> u64| check.map_or_else(dash, |check| pick(&check).to_string());
    report.push(
        record,
        vec![
            name,
            wake_name.unwrap_or_else(dash),
            case.writers.to_string(),
            case.events_per_commit.to_string(),
            report::rate(measured.load.calls_per_second()),
            report::rate(measured.load.events_per_second()),
            report::ms(append_latency.p50),
            report::ms(append_latency.p99),
            ms(visibility, |summary| summary.p50),
            ms(visibility, |summary| summary.p99),
            ms(visibility, |summary| summary.max),
            ms(during_hold, |summary| summary.p99),
            measured
                .cpu
                .map_or_else(dash, |cpu| format!("{:.2}", cpu.server)),
            measured
                .cpu
                .map_or_else(dash, |cpu| format!("{:.2}", cpu.client)),
            count(|check| check.missing),
            count(|check| check.duplicates),
            count(|check| check.out_of_order + check.real_time_violations),
            check.map_or_else(dash, |check| check.passed().to_string()),
        ],
    );
}

async fn measure_case(scratch: &database::Scratch, case: Case, args: &Args) -> Result<Measured> {
    match (case.arm, case.wake) {
        (Arm::Sequencer, _) => measure_sequencer(scratch, case, args).await,
        (Arm::PgesAppendOnly, _) => measure_append_only(scratch, case, args).await,
        (Arm::FrontierLock, wake) => {
            measure_table(
                scratch,
                Table::FrontierLock,
                wake.unwrap_or(Wake::Poll),
                case,
                args,
            )
            .await
        }
        (Arm::Watermark, wake) => {
            measure_table(
                scratch,
                Table::Watermark,
                wake.unwrap_or(Wake::Poll),
                case,
                args,
            )
            .await
        }
    }
}

async fn measure_append_only(
    scratch: &database::Scratch,
    case: Case,
    args: &Args,
) -> Result<Measured> {
    let pool = scratch
        .pool_with(append::connections(case.writers), args.synchronous_commit)
        .await?;
    let store = database::open_store(
        pool.clone(),
        pges::core::store_name!("bench"),
        store::Outbox::Disabled,
    )
    .await?;
    let writes = write(store_target(&store, case, args), case, args, None).await;
    pool.close().await;
    let writes = writes?;

    Ok(Measured {
        load: writes.load,
        cpu: writes.cpu,
        tailed: None,
        recovering: None,
    })
}

async fn measure_sequencer(
    scratch: &database::Scratch,
    case: Case,
    args: &Args,
) -> Result<Measured> {
    let outbox_option = match args.source {
        sequencer::Source::Logical => store::Outbox::Disabled,
        sequencer::Source::Outbox => store::Outbox::Enabled,
    };
    let pool = scratch
        .pool_with(append::connections(case.writers), args.synchronous_commit)
        .await?;
    let store = database::open_store(
        pool.clone(),
        pges::core::store_name!("bench"),
        outbox_option,
    )
    .await?;
    let sequencer_pool = scratch.pool(8).await?;
    let subscriber_pool = scratch.pool(4).await?;
    let holder_pool = scratch.pool(1).await?;

    let config = pges_sequencer::SequencerConfig::default();
    let (stop_sequencer, sequencer_stopped) = oneshot::channel::<()>();
    let (watch, sequencing) = match args.source {
        sequencer::Source::Logical => {
            let replication = config::Config::from_url(scratch.url())?;
            let mut source = logical::LogicalSource::new(
                sequencer_pool.clone(),
                replication,
                logical::LogicalConfig::default(),
            );
            source.bootstrap().await.context("creating the slot")?;
            let sequencer = pges_sequencer::Sequencer::new(sequencer_pool.clone(), source, config);
            let watch = sequencer.watch();
            let running =
                tokio::spawn(sequencer.run(async { sequencer_stopped.await.unwrap_or_default() }));
            (watch, running)
        }
        sequencer::Source::Outbox => {
            let source =
                outbox::OutboxSource::new(sequencer_pool.clone(), outbox::OutboxConfig::default());
            let sequencer = pges_sequencer::Sequencer::new(sequencer_pool.clone(), source, config);
            let watch = sequencer.watch();
            let running =
                tokio::spawn(sequencer.run(async { sequencer_stopped.await.unwrap_or_default() }));
            (watch, running)
        }
    };
    let sequencer_recovering = sequencer::count_recovering(&watch);

    let measured = tail_sequencer(&store, &subscriber_pool, &holder_pool, &watch, case, args).await;

    let _ = stop_sequencer.send(());
    let ended = sequencing.await;
    holder_pool.close().await;
    subscriber_pool.close().await;
    sequencer_pool.close().await;
    pool.close().await;
    let mut measured = measured?;
    ended.context("the sequencer panicked")??;
    let recovering = measured.recovering.unwrap_or(0) + *sequencer_recovering.borrow();
    measured.recovering = Some(recovering);

    Ok(measured)
}

async fn tail_sequencer(
    store: &store::Store,
    subscriber_pool: &PgPool,
    holder_pool: &PgPool,
    watch: &pges::sequencer::watch::Watch,
    case: Case,
    args: &Args,
) -> Result<Measured> {
    sequencer::leading(watch, args.catch_up_limit).await?;

    let tail = Arc::new(Mutex::new(Tail::new(case.events_per_commit)));
    let subscriber_store = store::Store::open(
        subscriber_pool.clone(),
        store::StoreConfig::new(pges::core::store_name!("bench")),
    )
    .await
    .context("opening the subscriber's store")?;
    let name = subscription::SubscriptionName::parse("bench.gap-free".to_owned())
        .context("a subscription name")?;
    let handle = subscriber_store
        .subscription(name)
        .start(subscription::Start::Beginning)
        .category::<event::BenchEvent>()
        .waker(waker::inproc::InprocWaker::new(
            watch.high_water(store.store_id()),
        ))
        .run(TailHandler { tail: tail.clone() })
        .spawn();
    let recovering = Arc::new(AtomicU64::new(0));
    wake::count_recovering(handle.status_changes(), recovering.clone());

    let target = store_target(store, case, args);
    let measured = write_and_tail(target, &tail, holder_pool, case, args).await;
    handle.shutdown().await?;
    let mut measured = measured?;
    measured.recovering = Some(recovering.load(Ordering::Relaxed));

    Ok(measured)
}

fn store_target(store: &store::Store, case: Case, args: &Args) -> Target {
    let mut rng = event::Rng::new(11);
    Target::Store {
        store: store.clone(),
        streams: (0..args.streams.max(1))
            .map(|_| stream::StreamId::new_v7())
            .collect(),
        events: event::BenchEvent::batch(case.events_per_commit, args.payload, &mut rng).into(),
    }
}

/// A table arm's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Table {
    /// `bench_frontier_event`, positions from the frontier lock.
    FrontierLock,
    /// `bench_watermark_event`, read below the snapshot's xmin.
    Watermark,
}

async fn measure_table(
    scratch: &database::Scratch,
    table: Table,
    wake: Wake,
    case: Case,
    args: &Args,
) -> Result<Measured> {
    let pool = scratch
        .pool_with(append::connections(case.writers), args.synchronous_commit)
        .await?;
    // One connection reads; with NOTIFY, a second one listens.
    let reader_pool = scratch.pool(2).await?;
    let holder_pool = scratch.pool(1).await?;
    let measured = tail_table(&pool, &reader_pool, &holder_pool, table, wake, case, args).await;
    holder_pool.close().await;
    reader_pool.close().await;
    pool.close().await;

    measured
}

async fn tail_table(
    pool: &PgPool,
    reader_pool: &PgPool,
    holder_pool: &PgPool,
    table: Table,
    wake: Wake,
    case: Case,
    args: &Args,
) -> Result<Measured> {
    let statement = match table {
        Table::FrontierLock => {
            pool.execute(sql::statement::FRONTIER_SCHEMA.sql()).await?;
            sql::statement::frontier_append::Query::fixed()
        }
        Table::Watermark => {
            pool.execute(sql::statement::WATERMARK_SCHEMA.sql()).await?;
            typed::Rendered::variant::<sql::statement::watermark_append::Query>(
                &pges::postgres::sql::template::Values::new(),
            )
        }
    };
    let notify = match table {
        Table::FrontierLock => &sql::statement::FRONTIER_NOTIFY,
        Table::Watermark => &sql::statement::WATERMARK_NOTIFY,
    };
    let listener = match wake {
        Wake::Poll => None,
        Wake::Notify => {
            pool.execute(notify.sql()).await?;
            let mut listener = PgListener::connect_with(reader_pool)
                .await
                .context("connecting the listener")?;
            listener
                .listen(NOTIFY_CHANNEL)
                .await
                .context("listening for appends")?;
            Some(listener)
        }
    };

    let tail = Arc::new(Mutex::new(Tail::new(case.events_per_commit)));
    let (stop_reader, reader_stopped) = oneshot::channel::<()>();
    let reader = tokio::spawn(read_table(
        reader_pool.clone(),
        table,
        tail.clone(),
        Polling {
            interval: args.poll_interval,
            batch: args.read_batch,
            listener,
        },
        reader_stopped,
    ));

    let mut rng = event::Rng::new(12);
    let payloads = (0..case.events_per_commit)
        .map(|_| match event::BenchEvent::sized(args.payload, &mut rng) {
            event::BenchEvent::Recorded { data } => data.into_bytes(),
        })
        .collect();
    let target = Target::Table {
        pool: pool.clone(),
        statement,
        payloads: Arc::new(payloads),
    };
    let measured = write_and_tail(target, &tail, holder_pool, case, args).await;
    let _ = stop_reader.send(());
    let read = reader.await.context("the reader panicked")?;
    let measured = measured?;
    read?;

    Ok(measured)
}

/// How the table arms' reader learns of new rows.
pub struct Polling {
    /// The longest wait after a read that was not full.
    pub interval: Duration,
    /// The most rows per read.
    pub batch: u32,
    /// Listening on [`NOTIFY_CHANNEL`], to read as soon as an append commits; `None` to poll only.
    pub listener: Option<PgListener>,
}

/// Tails `table` from the beginning into `tail` until `stop` fires.
pub async fn read_table(
    pool: PgPool,
    table: Table,
    tail: Arc<Mutex<Tail>>,
    mut polling: Polling,
    mut stop: oneshot::Receiver<()>,
) -> Result<()> {
    let mut cursor = Key::default();

    loop {
        let rows = read_after(&pool, table, cursor, polling.batch).await?;
        let read_at = Instant::now();
        let full = rows.len() >= polling.batch as usize;
        if let Some((last, _)) = rows.last() {
            cursor = *last;
        }
        {
            let mut tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
            for (key, commit_id) in rows {
                tail.record(key, commit_id, read_at);
            }
        }

        if full {
            if stop.try_recv().is_ok() {
                return Ok(());
            }
            continue;
        }
        let sleep = tokio::time::sleep(polling.interval);
        match polling.listener.as_mut() {
            None => tokio::select! {
                _ = &mut stop => return Ok(()),
                () = sleep => {}
            },
            Some(listener) => tokio::select! {
                _ = &mut stop => return Ok(()),
                () = sleep => {}
                notified = listener.recv() => {
                    notified.context("waiting for a NOTIFY")?;
                    // The next read sees every commit these announce.
                    while listener.next_buffered().is_some() {}
                }
            },
        }
    }
}

/// Reads up to `batch` rows of `table` after `cursor`, in log order.
pub async fn read_after(
    pool: &PgPool,
    table: Table,
    cursor: Key,
    batch: u32,
) -> Result<Vec<(Key, Uuid)>> {
    let limit = i64::from(batch);
    match table {
        Table::FrontierLock => {
            let rows = sql::statement::frontier_read::Query::fixed()
                .bind(sql::statement::frontier_read::Params {
                    after: cursor.major,
                    limit,
                })
                .fetch_all(pool)
                .await
                .context("reading the frontier-lock log")?;
            rows.into_iter()
                .map(|row| {
                    let position = row.position.context("a visible row without a position")?;
                    Ok((
                        Key {
                            major: position,
                            minor: 0,
                        },
                        row.commit_id,
                    ))
                })
                .collect()
        }
        Table::Watermark => {
            let rows = sql::statement::watermark_read::Query::fixed()
                .bind(sql::statement::watermark_read::Params {
                    after_tx: cursor.major,
                    after_id: cursor.minor,
                    limit,
                })
                .fetch_all(pool)
                .await
                .context("reading the watermark log")?;
            Ok(rows
                .into_iter()
                .map(|row| {
                    (
                        Key {
                            major: row.tx,
                            minor: row.id,
                        },
                        row.commit_id,
                    )
                })
                .collect())
        }
    }
}

/// Where an event sits in a log: `(position, 0)` for the positioned logs, `(tx, id)` for the watermark log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    /// The position, or the transaction id.
    pub major: i64,
    /// 0, or the row's id within its transaction.
    pub minor: i64,
}

/// What the writers did: the measured load, every commit they committed, the measured appends' CPU, and when
/// the long transaction was open.
struct Writes {
    load: measure::Load,
    ledger: HashMap<Uuid, Committed>,
    cpu: Option<Cpu>,
    hold: Option<Window>,
}

/// When a long transaction held its transaction id.
#[derive(Debug, Clone, Copy)]
struct Window {
    from: Instant,
    to: Instant,
}

/// Appends for the warm-up and the measured run; with `holder` and `--long-transaction`, holds a transaction
/// id open from the start of the measured run.
async fn write(target: Target, case: Case, args: &Args, holder: Option<&PgPool>) -> Result<Writes> {
    let ledger: Ledger = Arc::new(Mutex::new(HashMap::new()));
    let pacing = match args.rate {
        0 => measure::Pacing::Closed,
        rate => measure::Pacing::Every(Duration::from_secs_f64(case.writers as f64 / rate as f64)),
    };
    let warm_up = Append {
        target,
        ledger: ledger.clone(),
        phase: Phase::WarmUp,
    };
    if !args.warmup.is_zero() {
        let load = measure::drive(warm_up.clone(), case.writers, args.warmup, pacing, 13).await?;
        if let Some(error) = load.first_error {
            bail!("warming up: {error}");
        }
    }

    let holding = holder
        .filter(|_| !args.long_transaction.is_zero())
        .map(|pool| tokio::spawn(hold_transaction(pool.clone(), args.long_transaction)));
    let measured = Append {
        phase: Phase::Measured,
        ..warm_up
    };
    let before = cpu_ticks();
    let load = measure::drive(measured, case.writers, args.duration, pacing, 17).await?;
    let cpu = before
        .zip(cpu_ticks())
        .map(|(before, after)| cpu_between(before, after, load.elapsed));
    let hold = match holding {
        Some(holding) => Some(holding.await.context("the long transaction panicked")??),
        None => None,
    };

    let ledger = std::mem::take(&mut *ledger.lock().unwrap_or_else(PoisonError::into_inner));
    Ok(Writes {
        load,
        ledger,
        cpu,
        hold,
    })
}

/// Holds a transaction id open for `duration` on a connection of `pool`, then commits.
async fn hold_transaction(pool: PgPool, duration: Duration) -> Result<Window> {
    let mut transaction = pool.begin().await?;
    sql::statement::hold_xid::Query::fixed()
        .bind(sql::statement::hold_xid::Params {})
        .fetch_one(&mut *transaction)
        .await
        .context("taking a transaction id")?;
    let from = Instant::now();
    tokio::time::sleep(duration).await;
    transaction.commit().await?;

    Ok(Window {
        from,
        to: Instant::now(),
    })
}

/// Writes, then waits for the reader and checks what it saw.
async fn write_and_tail(
    target: Target,
    tail: &Arc<Mutex<Tail>>,
    holder: &PgPool,
    case: Case,
    args: &Args,
) -> Result<Measured> {
    let writes = write(target, case, args, Some(holder)).await?;

    let committed = writes.ledger.len() as u64;
    let deadline = Instant::now() + args.catch_up_limit;
    while tail.lock().unwrap_or_else(PoisonError::into_inner).complete < committed
        && Instant::now() < deadline
    {
        tokio::time::sleep(CATCH_UP_CHECK).await;
    }

    let tailed = tail
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .check(&writes.ledger, writes.hold)?;

    Ok(Measured {
        load: writes.load,
        cpu: writes.cpu,
        tailed: Some(tailed),
        recovering: None,
    })
}

/// How often the run checks whether the reader has caught up, once the writers stop. It only bounds how long
/// the run waits; the visibility latency comes from the reader's own clock.
const CATCH_UP_CHECK: Duration = Duration::from_millis(10);

/// When each committed commit's append started and returned, by commit id.
type Ledger = Arc<Mutex<HashMap<Uuid, Committed>>>;

#[derive(Debug, Clone, Copy)]
struct Committed {
    started: Instant,
    returned: Instant,
    phase: Phase,
}

/// Whether an append counts towards the visibility latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    WarmUp,
    Measured,
}

/// One commit of `events_per_commit` events, recorded in the ledger once it returns.
#[derive(Clone)]
struct Append {
    target: Target,
    ledger: Ledger,
    phase: Phase,
}

#[derive(Clone)]
enum Target {
    Store {
        store: store::Store,
        streams: Arc<[stream::StreamId]>,
        events: Arc<[event::BenchEvent]>,
    },
    Table {
        pool: PgPool,
        statement: typed::Rendered<sql::statement::frontier_append::Query>,
        payloads: Arc<Vec<Vec<u8>>>,
    },
}

impl measure::Operation for Append {
    async fn call(&self, rng: &mut event::Rng) -> Result<u64> {
        let started = Instant::now();
        let (commit_id, events) = match &self.target {
            Target::Store {
                store,
                streams,
                events,
            } => {
                let stream = streams[rng.below(streams.len())];
                let appended = store
                    .append(stream, version::ExpectedVersion::Any, events)
                    .await?;
                (appended.commit_id.as_uuid(), events.len())
            }
            Target::Table {
                pool,
                statement,
                payloads,
            } => {
                let commit_id = Uuid::now_v7();
                statement
                    .bind(sql::statement::frontier_append::Params {
                        commit_id,
                        payloads,
                    })
                    .execute(pool)
                    .await?;
                (commit_id, payloads.len())
            }
        };
        let returned = Instant::now();
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                commit_id,
                Committed {
                    started,
                    returned,
                    phase: self.phase,
                },
            );

        Ok(events as u64)
    }
}

/// Feeds the subscription's events into the tail.
struct TailHandler {
    tail: Arc<Mutex<Tail>>,
}

impl handler::Handler for TailHandler {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let now = Instant::now();
        let mut tail = self.tail.lock().unwrap_or_else(PoisonError::into_inner);
        for recorded in batch.iter() {
            let batch::RawRecorded::Event(event) = recorded else {
                continue;
            };
            let key = Key {
                major: event.position.to_i64(),
                minor: 0,
            };
            tail.record(key, event.commit_id.as_uuid(), now);
        }

        Ok(())
    }
}

/// What a tailing reader saw, in the order it saw it.
#[derive(Debug)]
pub struct Tail {
    events_per_commit: u64,
    last: Option<(Key, Uuid)>,
    commits: HashMap<Uuid, Seen>,
    /// Commits in the order the reader first saw them.
    order: Vec<Uuid>,
    /// Commits seen with all their events.
    complete: u64,
    out_of_order: u64,
    /// Commits seen again after another commit's events.
    split: u64,
}

#[derive(Debug)]
struct Seen {
    events: u64,
    completed_at: Option<Instant>,
}

impl Tail {
    /// A reader that has seen nothing, of a log whose commits hold `events_per_commit` events each.
    pub fn new(events_per_commit: usize) -> Self {
        Self {
            events_per_commit: events_per_commit as u64,
            last: None,
            commits: HashMap::new(),
            order: Vec::new(),
            complete: 0,
            out_of_order: 0,
            split: 0,
        }
    }

    /// Records one event the reader saw at `at`.
    pub fn record(&mut self, key: Key, commit_id: Uuid, at: Instant) {
        if let Some((last_key, last_commit)) = self.last {
            if key <= last_key {
                self.out_of_order += 1;
            }
            if commit_id != last_commit && self.commits.contains_key(&commit_id) {
                self.split += 1;
            }
        }
        self.last = Some((key, commit_id));

        if !self.commits.contains_key(&commit_id) {
            self.order.push(commit_id);
        }
        let seen = self.commits.entry(commit_id).or_insert(Seen {
            events: 0,
            completed_at: None,
        });
        seen.events += 1;
        if seen.events == self.events_per_commit {
            seen.completed_at = Some(at);
            self.complete += 1;
        }
    }

    /// Checks what was seen against `ledger`, and measures the visibility latency of its measured commits,
    /// also of those that returned during `hold`.
    fn check(&self, ledger: &HashMap<Uuid, Committed>, hold: Option<Window>) -> Result<Tailed> {
        let mut check = Check {
            committed: ledger.len() as u64,
            out_of_order: self.out_of_order,
            duplicates: self.split,
            ..Check::default()
        };
        let mut visibility = measure::Latency::new()?;
        let mut during_hold = match hold {
            Some(_) => Some(measure::Latency::new()?),
            None => None,
        };
        let mut early = 0;

        for (commit_id, committed) in ledger {
            let completed_at = self
                .commits
                .get(commit_id)
                .and_then(|seen| seen.completed_at);
            let Some(completed_at) = completed_at else {
                check.missing += 1;
                continue;
            };
            if committed.phase == Phase::Measured {
                if completed_at < committed.returned {
                    early += 1;
                }
                let latency = completed_at.saturating_duration_since(committed.returned);
                visibility.record(latency);
                let held =
                    hold.is_some_and(|hold| (hold.from..=hold.to).contains(&committed.returned));
                if let Some(during_hold) = during_hold.as_mut().filter(|_| held) {
                    during_hold.record(latency);
                }
            }
        }
        for (commit_id, seen) in &self.commits {
            check.duplicates += seen.events.saturating_sub(self.events_per_commit);
            if !ledger.contains_key(commit_id) {
                check.unknown += 1;
            }
        }
        // A commit that returned before another started must be read before it. Scanning in read order, a
        // commit that returned before the latest start among the commits read before it breaks that.
        let mut latest_start: Option<Instant> = None;
        for commit_id in &self.order {
            let Some(committed) = ledger.get(commit_id) else {
                continue;
            };
            if latest_start.is_some_and(|start| committed.returned < start) {
                check.real_time_violations += 1;
            }
            latest_start = latest_start.max(Some(committed.started));
        }

        Ok(Tailed {
            check,
            visibility,
            during_hold,
            early,
        })
    }
}

/// Linux's clock ticks per second in `/proc` (`USER_HZ`), fixed by its ABI.
const TICKS_PER_SECOND: f64 = 100.0;

/// CPU time from `/proc`, in ticks: the whole machine's busy time and this process's.
#[derive(Debug, Clone, Copy)]
struct CpuTicks {
    machine_busy: u64,
    client: u64,
}

/// The machine's and this process's CPU time; `None` where `/proc` does not have them.
fn cpu_ticks() -> Option<CpuTicks> {
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let machine: Vec<u64> = stat
        .lines()
        .next()?
        .strip_prefix("cpu ")?
        .split_whitespace()
        .map(|field| field.parse().ok())
        .collect::<Option<_>>()?;
    // user, nice, system, idle, iowait, irq, softirq, steal; guest time is already in user.
    let busy = [0, 1, 2, 5, 6, 7]
        .iter()
        .map(|&index| machine.get(index).copied().unwrap_or(0))
        .sum();

    let own = std::fs::read_to_string("/proc/self/stat").ok()?;
    // Fields after the command name, which may hold spaces: utime and stime are the 12th and 13th.
    let fields: Vec<&str> = own.rsplit_once(')')?.1.split_whitespace().collect();
    let user: u64 = fields.get(11)?.parse().ok()?;
    let system: u64 = fields.get(12)?.parse().ok()?;

    Some(CpuTicks {
        machine_busy: busy,
        client: user + system,
    })
}

fn cpu_between(before: CpuTicks, after: CpuTicks, elapsed: Duration) -> Cpu {
    let seconds = elapsed.as_secs_f64().max(f64::EPSILON);
    let machine = after.machine_busy.saturating_sub(before.machine_busy) as f64;
    let client = after.client.saturating_sub(before.client) as f64;

    Cpu {
        client: client / TICKS_PER_SECOND / seconds,
        server: (machine - client).max(0.0) / TICKS_PER_SECOND / seconds,
    }
}

fn label(arm: Arm) -> String {
    arm.to_possible_value()
        .map_or_else(|| format!("{arm:?}"), |value| value.get_name().to_owned())
}

fn wake_label(wake: Wake) -> String {
    wake.to_possible_value()
        .map_or_else(|| format!("{wake:?}"), |value| value.get_name().to_owned())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, time::Duration};

    use tokio::time::Instant;
    use uuid::Uuid;

    use super::{Committed, Key, Phase, Tail, Window};

    fn key(major: i64) -> Key {
        Key { major, minor: 0 }
    }

    fn committed(base: Instant, started: u64, returned: u64) -> Committed {
        Committed {
            started: base + Duration::from_millis(started),
            returned: base + Duration::from_millis(returned),
            phase: Phase::Measured,
        }
    }

    #[test]
    fn a_complete_ordered_tail_passes() {
        let base = Instant::now();
        let [a, b] = [Uuid::now_v7(), Uuid::now_v7()];
        let ledger = HashMap::from([(a, committed(base, 0, 10)), (b, committed(base, 5, 15))]);
        let mut tail = Tail::new(2);
        let seen = base + Duration::from_millis(20);
        for (n, commit) in [a, a, b, b].into_iter().enumerate() {
            tail.record(key(n as i64 + 1), commit, seen);
        }

        let tailed = tail.check(&ledger, None).unwrap();
        assert!(tailed.check.passed(), "{:?}", tailed.check);
        assert_eq!(tailed.visibility.count(), 2);
        assert!(tailed.during_hold.is_none());
        assert_eq!(tailed.early, 0);
    }

    #[test]
    fn commits_returned_during_the_hold_are_measured_apart() {
        let base = Instant::now();
        let [before, during] = [Uuid::now_v7(), Uuid::now_v7()];
        let ledger = HashMap::from([
            (before, committed(base, 0, 10)),
            (during, committed(base, 20, 30)),
        ]);
        let mut tail = Tail::new(1);
        tail.record(key(1), before, base + Duration::from_millis(11));
        tail.record(key(2), during, base + Duration::from_millis(500));
        let hold = Window {
            from: base + Duration::from_millis(15),
            to: base + Duration::from_millis(490),
        };

        let tailed = tail.check(&ledger, Some(hold)).unwrap();
        assert!(tailed.check.passed(), "{:?}", tailed.check);
        let during_hold = tailed.during_hold.unwrap().summary();
        assert_eq!(during_hold.count, 1);
        assert!(
            (465_000..=475_000).contains(&during_hold.max),
            "{during_hold:?}"
        );
        assert_eq!(tailed.visibility.count(), 2);
    }

    #[test]
    fn the_check_catches_each_fault() {
        let base = Instant::now();
        let [a, b, c, stray] = [
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
        ];
        // `b` started after `a` returned, so it must not be read first; `c` is never read.
        let ledger = HashMap::from([
            (a, committed(base, 0, 10)),
            (b, committed(base, 20, 30)),
            (c, committed(base, 40, 50)),
        ]);
        let mut tail = Tail::new(1);
        let seen = base + Duration::from_millis(60);
        tail.record(key(1), b, seen);
        tail.record(key(2), a, seen);
        tail.record(key(2), stray, seen);
        tail.record(key(3), b, seen);

        let check = tail.check(&ledger, None).unwrap().check;
        assert_eq!(check.committed, 3);
        assert_eq!(check.missing, 1);
        assert_eq!(check.duplicates, 2);
        assert_eq!(check.unknown, 1);
        assert_eq!(check.out_of_order, 1);
        assert_eq!(check.real_time_violations, 1);
        assert!(!check.passed());
    }
}

//! Does the sequencer earn its complexity? Three ways to give readers a gap-free, tail-safe log, under the
//! same concurrent writers: append throughput and latency, and the time from a commit to a tailing reader
//! seeing it.
//!
//! The arms:
//!
//! - `sequencer`: pges as shipped. Writers append to a store, a sequencer (logical or outbox source) assigns
//!   log positions, and the tailing reader is a subscription of the bench category woken by the sequencer's
//!   in-process watch.
//! - `frontier-lock`: a plain events table. A statement-level trigger takes the next block of positions from
//!   a one-row frontier under `SELECT ... FOR UPDATE`, held until commit, so commits are serialised in
//!   position order (`sql/gap_free/frontier_schema.sql`). The reader polls `position > cursor`.
//! - `watermark`: a plain events table with a sequence id and no sequencer. Each row records its transaction
//!   id, and the reader reads only below the xmin of its snapshot, in (transaction id, id) order
//!   (`sql/gap_free/watermark_read.sql` says why that never skips).
//!
//! The two table arms write one statement per commit, in a transaction of its own: the least work, and the
//! shortest lock, either design allows. pges's append does more per commit (the stream's row, its version
//! check, the commits table), so the comparison includes that cost.
//!
//! Each (arm, writers, events per commit) case runs in a scratch database of its own. The reader starts from
//! the beginning before the writers. Writers append for `--warmup`, then for `--duration` measured; then the
//! run waits until the reader has seen every commit, or `--catch-up-limit` passes. The visibility latency of a
//! commit is the time from its append returning to the reader holding all of its events. A commit the reader
//! saw before its append returned counts as zero, and the report says how many did.
//!
//! Every case checks what the reader saw against what the writers committed: every committed event exactly
//! once (`missing`, `duplicates`, `unknown`), the reader's order keys strictly increasing with each commit's
//! events together (`out_of_order`), and a commit that returned before another started read before it
//! (`real_time_violations`). A case that fails a check is reported with `correct` false, so its numbers do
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
use sqlx::{Executor as _, PgPool};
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
        default_value = "sequencer,frontier-lock,watermark"
    )]
    pub arms: Vec<Arm>,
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
    /// Streams the sequencer arm's appends spread over.
    #[arg(long, default_value_t = 10_000)]
    pub streams: usize,
    /// The sequencer arm's source.
    #[arg(long, value_enum, default_value = "logical")]
    pub source: sequencer::Source,
    /// How long the table arms' reader sleeps after a read that found fewer rows than `--read-batch`.
    #[arg(long, default_value = "1ms", value_parser = crate::parse_duration)]
    pub poll_interval: Duration,
    /// The most rows the table arms' reader reads at once.
    #[arg(long, default_value_t = 1024)]
    pub read_batch: u32,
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
    /// A trigger assigns positions under a one-row frontier lock held to commit.
    FrontierLock,
    /// A sequence id and the transaction id per row; readers stay below the snapshot's xmin.
    Watermark,
}

/// Runs every (events per commit, writers, arm) case.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    if args.writers.contains(&0) || args.events_per_commit.contains(&0) || args.read_batch == 0 {
        bail!("--writers, --events-per-commit and --read-batch must be at least 1");
    }

    let mut report = report::Report::new(
        "gap-free",
        &[
            "arm",
            "writers",
            "ev/commit",
            "commits/s",
            "events/s",
            "append p50 ms",
            "append p99 ms",
            "visible p50 ms",
            "visible p99 ms",
            "visible max ms",
            "missing",
            "dup",
            "order",
            "correct",
        ],
    );
    for &events_per_commit in &args.events_per_commit {
        for &writers in &args.writers {
            for &arm in &args.arms {
                let case = Case {
                    arm,
                    writers,
                    events_per_commit,
                };
                let scratch = server.scratch().await?;
                let result = measure_case(&scratch, case, args).await;
                scratch.cleanup().await?;
                push(&mut report, case, args, &result?);
            }
        }
    }

    Ok(report)
}

/// One measurement.
#[derive(Debug, Clone, Copy)]
struct Case {
    arm: Arm,
    writers: usize,
    events_per_commit: usize,
}

/// What one case measured.
struct Measured {
    load: measure::Load,
    check: Check,
    visibility: measure::Latency,
    /// Measured commits the reader held before their append returned.
    early: u64,
    /// How often the sequencer or the subscription reported `Recovering`; `None` for the table arms.
    recovering: Option<u64>,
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

fn push(report: &mut report::Report, case: Case, args: &Args, measured: &Measured) {
    let name = label(case.arm);
    let append_latency = measured.load.latency.summary();
    let visibility = measured.visibility.summary();
    let check = &measured.check;
    let (source, poll_interval_ms) = match case.arm {
        Arm::Sequencer => (Some(sequencer::label(args.source)), None),
        Arm::FrontierLock | Arm::Watermark => {
            (None, Some(args.poll_interval.as_secs_f64() * 1000.0))
        }
    };
    let record = json!({
        "bench": "gap-free",
        "arm": name,
        "source": source,
        "writers": case.writers,
        "events_per_commit": case.events_per_commit,
        "payload_bytes": args.payload,
        "target_rate": args.rate,
        "poll_interval_ms": poll_interval_ms,
        "synchronous_commit": format!("{:?}", args.synchronous_commit).to_lowercase(),
        "seconds": measured.load.elapsed.as_secs_f64(),
        "commits": measured.load.calls,
        "events": measured.load.events,
        "commits_per_s": measured.load.calls_per_second(),
        "events_per_s": measured.load.events_per_second(),
        "append_latency": append_latency.json(),
        "visibility": visibility.json(),
        "visible_before_return": measured.early,
        "committed": check.committed,
        "missing": check.missing,
        "duplicates": check.duplicates,
        "unknown": check.unknown,
        "out_of_order": check.out_of_order,
        "real_time_violations": check.real_time_violations,
        "correct": check.passed(),
        "recovering": measured.recovering,
        "errors": measured.load.errors,
        "first_error": measured.load.first_error,
    });
    if !check.passed() {
        eprintln!("gap-free: {name} failed its check: {check:?}");
    }
    report.push(
        record,
        vec![
            name,
            case.writers.to_string(),
            case.events_per_commit.to_string(),
            report::rate(measured.load.calls_per_second()),
            report::rate(measured.load.events_per_second()),
            report::ms(append_latency.p50),
            report::ms(append_latency.p99),
            report::ms(visibility.p50),
            report::ms(visibility.p99),
            report::ms(visibility.max),
            check.missing.to_string(),
            check.duplicates.to_string(),
            (check.out_of_order + check.real_time_violations).to_string(),
            check.passed().to_string(),
        ],
    );
}

async fn measure_case(scratch: &database::Scratch, case: Case, args: &Args) -> Result<Measured> {
    match case.arm {
        Arm::Sequencer => measure_sequencer(scratch, case, args).await,
        Arm::FrontierLock => measure_table(scratch, Table::FrontierLock, case, args).await,
        Arm::Watermark => measure_table(scratch, Table::Watermark, case, args).await,
    }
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

    let measured = tail_sequencer(&store, &subscriber_pool, &watch, case, args).await;

    let _ = stop_sequencer.send(());
    let ended = sequencing.await;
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

    let mut rng = event::Rng::new(11);
    let target = Target::Store {
        store: store.clone(),
        streams: (0..args.streams.max(1))
            .map(|_| stream::StreamId::new_v7())
            .collect(),
        events: event::BenchEvent::batch(case.events_per_commit, args.payload, &mut rng).into(),
    };
    let measured = write_and_tail(target, &tail, case, args).await;
    handle.shutdown().await?;
    let mut measured = measured?;
    measured.recovering = Some(recovering.load(Ordering::Relaxed));

    Ok(measured)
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
    case: Case,
    args: &Args,
) -> Result<Measured> {
    let pool = scratch
        .pool_with(append::connections(case.writers), args.synchronous_commit)
        .await?;
    let reader_pool = scratch.pool(1).await?;
    let measured = tail_table(&pool, &reader_pool, table, case, args).await;
    reader_pool.close().await;
    pool.close().await;

    measured
}

async fn tail_table(
    pool: &PgPool,
    reader_pool: &PgPool,
    table: Table,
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

    let tail = Arc::new(Mutex::new(Tail::new(case.events_per_commit)));
    let (stop_reader, reader_stopped) = oneshot::channel::<()>();
    let reader = tokio::spawn(read_table(
        reader_pool.clone(),
        table,
        tail.clone(),
        Polling {
            interval: args.poll_interval,
            batch: args.read_batch,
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
    let measured = write_and_tail(target, &tail, case, args).await;
    let _ = stop_reader.send(());
    let read = reader.await.context("the reader panicked")?;
    let measured = measured?;
    read?;

    Ok(measured)
}

/// How the table arms' reader polls.
#[derive(Debug, Clone, Copy)]
pub struct Polling {
    /// The sleep after a read that was not full.
    pub interval: Duration,
    /// The most rows per read.
    pub batch: u32,
}

/// Tails `table` from the beginning into `tail` until `stop` fires.
pub async fn read_table(
    pool: PgPool,
    table: Table,
    tail: Arc<Mutex<Tail>>,
    polling: Polling,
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
        tokio::select! {
            _ = &mut stop => return Ok(()),
            () = tokio::time::sleep(polling.interval) => {}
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

/// Appends for the warm-up and the measured run, then waits for the reader and checks what it saw.
async fn write_and_tail(
    target: Target,
    tail: &Arc<Mutex<Tail>>,
    case: Case,
    args: &Args,
) -> Result<Measured> {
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

    let measured = Append {
        phase: Phase::Measured,
        ..warm_up
    };
    let load = measure::drive(measured, case.writers, args.duration, pacing, 17).await?;

    let committed = ledger.lock().unwrap_or_else(PoisonError::into_inner).len() as u64;
    let deadline = Instant::now() + args.catch_up_limit;
    while tail.lock().unwrap_or_else(PoisonError::into_inner).complete < committed
        && Instant::now() < deadline
    {
        tokio::time::sleep(CATCH_UP_CHECK).await;
    }

    let ledger = ledger.lock().unwrap_or_else(PoisonError::into_inner);
    let tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
    let (check, visibility, early) = tail.check(&ledger)?;

    Ok(Measured {
        load,
        check,
        visibility,
        early,
        recovering: None,
    })
}

/// How often the run checks whether the reader has caught up, once the writers stop. It only bounds how long
/// the run waits; the visibility latency comes from the reader's own clock.
const CATCH_UP_CHECK: Duration = Duration::from_millis(10);

/// When each committed commit's append started and returned, by commit id.
type Ledger = Arc<Mutex<HashMap<Uuid, Written>>>;

#[derive(Debug, Clone, Copy)]
struct Written {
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
                Written {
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

    /// Checks what was seen against `ledger`, and measures the visibility latency of its measured commits.
    fn check(&self, ledger: &HashMap<Uuid, Written>) -> Result<(Check, measure::Latency, u64)> {
        let mut check = Check {
            committed: ledger.len() as u64,
            out_of_order: self.out_of_order,
            duplicates: self.split,
            ..Check::default()
        };
        let mut visibility = measure::Latency::new()?;
        let mut early = 0;

        for (commit_id, written) in ledger {
            let completed_at = self
                .commits
                .get(commit_id)
                .and_then(|seen| seen.completed_at);
            let Some(completed_at) = completed_at else {
                check.missing += 1;
                continue;
            };
            if written.phase == Phase::Measured {
                if completed_at < written.returned {
                    early += 1;
                }
                visibility.record(completed_at.saturating_duration_since(written.returned));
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
            let Some(written) = ledger.get(commit_id) else {
                continue;
            };
            if latest_start.is_some_and(|start| written.returned < start) {
                check.real_time_violations += 1;
            }
            latest_start = latest_start.max(Some(written.started));
        }

        Ok((check, visibility, early))
    }
}

fn label(arm: Arm) -> String {
    arm.to_possible_value()
        .map_or_else(|| format!("{arm:?}"), |value| value.get_name().to_owned())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, time::Duration};

    use tokio::time::Instant;
    use uuid::Uuid;

    use super::{Key, Phase, Tail, Written};

    fn key(major: i64) -> Key {
        Key { major, minor: 0 }
    }

    fn written(base: Instant, started: u64, returned: u64) -> Written {
        Written {
            started: base + Duration::from_millis(started),
            returned: base + Duration::from_millis(returned),
            phase: Phase::Measured,
        }
    }

    #[test]
    fn a_complete_ordered_tail_passes() {
        let base = Instant::now();
        let [a, b] = [Uuid::now_v7(), Uuid::now_v7()];
        let ledger = HashMap::from([(a, written(base, 0, 10)), (b, written(base, 5, 15))]);
        let mut tail = Tail::new(2);
        let seen = base + Duration::from_millis(20);
        for (n, commit) in [a, a, b, b].into_iter().enumerate() {
            tail.record(key(n as i64 + 1), commit, seen);
        }

        let (check, visibility, early) = tail.check(&ledger).unwrap();
        assert!(check.passed(), "{check:?}");
        assert_eq!(visibility.count(), 2);
        assert_eq!(early, 0);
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
            (a, written(base, 0, 10)),
            (b, written(base, 20, 30)),
            (c, written(base, 40, 50)),
        ]);
        let mut tail = Tail::new(1);
        let seen = base + Duration::from_millis(60);
        tail.record(key(1), b, seen);
        tail.record(key(2), a, seen);
        tail.record(key(2), stray, seen);
        tail.record(key(3), b, seen);

        let (check, _, _) = tail.check(&ledger).unwrap();
        assert_eq!(check.committed, 3);
        assert_eq!(check.missing, 1);
        assert_eq!(check.duplicates, 2);
        assert_eq!(check.unknown, 1);
        assert_eq!(check.out_of_order, 1);
        assert_eq!(check.real_time_violations, 1);
        assert!(!check.passed());
    }
}

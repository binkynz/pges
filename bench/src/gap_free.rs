//! Does the sequencer earn its complexity? pges against the simpler ways to give readers a gap-free, tail-safe
//! log, under the same concurrent writers: throughput to a tailing reader, append latency, the time from a
//! commit to the reader seeing it, and the CPU each costs.
//!
//! The arms:
//!
//! - `sequencer`: pges as shipped. Writers append to a store, a sequencer (logical or outbox source) assigns
//!   log positions, and the tailing reader is a subscription of the bench category woken by the sequencer's
//!   in-process watch, in the same process as the sequencer.
//! - `pges-append-only`: pges's append with no sequencer and no reader. It separates what pges's append costs
//!   over a bare INSERT from what ordering costs.
//! - `frontier-lock`: a plain events table. Each append takes the next block of positions from a one-row
//!   frontier in its own statement, under the frontier's row lock held until commit, so commits are
//!   serialised in position order (`sql/gap_free/frontier_append.sql`). The reader reads `position > cursor`.
//! - `watermark`: a plain events table with a sequence id and no sequencer. Each row records its transaction
//!   id, and the reader reads only below the xmin of its snapshot, in (transaction id, id) order
//!   (`sql/gap_free/watermark_read.sql` says why that never skips).
//!
//! A hidden arm, `unsafe-id-cursor`, reads the watermark table by id alone with no horizon. It skips commits
//! and exists so a test can show the check catches a broken log.
//!
//! The table arms run once per `--wakes`: their reader polls every `--poll-interval`, or also wakes on a
//! NOTIFY that a statement trigger sends on every append. The table arms write one statement per commit, in
//! a transaction of its own: the least work, and the shortest lock, either design allows.
//!
//! Each case runs in a scratch database of its own, after a CHECKPOINT and `--settle`. The reader starts from
//! the beginning before the writers. Writers append for `--warmup`, then for `--duration` measured, closed
//! loop or at `--rate` commits per second. An open loop measures each append's latency from when it was due.
//! A rate may carry a label, `capacity` (a share of the slowest arm's maximum) or `overload` (beyond what some
//! arms sustain), which the record gives as `load`. A case is `sustained` when every run appended at least
//! 99% of its target rate and its reader caught up within a second of the writers stopping. The latencies of
//! a case that is not sustained describe a growing queue, not a steady state.
//! Then the run waits until the reader has seen every commit (`catch_up_seconds`), or `--catch-up-limit`
//! passes, and stops the reader before checking what it read.
//!
//! - `events_per_s` and `commits_per_s` are what reached the reader, over the measured appends and the
//!   catch-up (`throughput` is `delivered`). For `pges-append-only`, which has no reader, they are the append
//!   rate (`throughput` is `appended`). `append_rate_events_per_s` is the append rate of every arm.
//! - The visibility latency of a commit is the time from its append returning to the reader holding all of its
//!   events. A commit the reader saw before its append returned counts as zero.
//! - CPU covers the measured appends and the catch-up. `client_cpu_cores` is this process's (with the
//!   sequencer and the reader). `server_cpu_cores` is the PostgreSQL server's process tree, read from `/proc`
//!   when the server runs on this machine and is visible there; otherwise it is null. Steal time is not CPU
//!   any process used, so it is not counted.
//!
//! With `--long-transaction`, an unrelated session takes a transaction id when the measured appends start and
//! holds it open that long. The commits that returned meanwhile get a latency of their own,
//! `visibility_during_hold`. Transaction ids are server-wide, so this is what any long transaction on the
//! server does to the watermark's horizon.
//!
//! `--repeats` runs every case that many times, rotating the order of the arms in each round. Each record
//! gives the median over the runs (latency percentiles as medians of the runs' percentiles), with
//! `events_per_s_min` and `events_per_s_max`, and the runs' own figures in `*_runs` arrays.
//!
//! Every case with a reader checks what it saw against what the writers committed: every committed event
//! exactly once (`missing`, `duplicates`, `unknown`), the reader's order keys strictly increasing with each
//! commit's events together (`out_of_order`), no hole in a log whose positions are contiguous (`gaps`), and a
//! commit that returned before another started read before it (`real_time_violations`). A case is `correct`
//! only if every run passed, committed something, and its reader saw commits while writers were still
//! appending (`visible_during_writes`), so a reader that only read a quiet table proves nothing.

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
use serde_json::{Value, json};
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

use crate::{append, database, event, measure, report, sequencer, sql, wake, wal};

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
    /// Commits per second all writers aim for together, comma-separated: one measurement per rate. 0 appends
    /// as fast as they can (closed loop); a rate is an open loop whose latency counts from when each append
    /// was due. `N:capacity` or `N:overload` labels a rate in the results.
    #[arg(long = "rate", value_delimiter = ',', default_value = "0", value_parser = parse_rate)]
    pub rates: Vec<Rate>,
    /// How long each case appends, measured.
    #[arg(long, default_value = "5s", value_parser = crate::parse_duration)]
    pub duration: Duration,
    /// How long each case appends unmeasured first, once the reader runs.
    #[arg(long, default_value = "1s", value_parser = crate::parse_duration)]
    pub warmup: Duration,
    /// How many times each case runs; each record gives the median.
    #[arg(long, default_value_t = 1)]
    pub repeats: usize,
    /// Whether to run CHECKPOINT before each case.
    #[arg(long, value_enum, default_value = "before")]
    pub checkpoint: wal::Checkpoint,
    /// How long to wait after the checkpoint, before a case starts.
    #[arg(long, default_value = "1s", value_parser = crate::parse_duration)]
    pub settle: Duration,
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
    /// Positions from a one-row frontier, locked until commit.
    FrontierLock,
    /// A sequence id and the transaction id per row; readers stay below the snapshot's xmin.
    Watermark,
    /// Broken on purpose: the watermark table read by id alone. For the test that the check fails it.
    #[value(hide = true)]
    UnsafeIdCursor,
}

/// How a table arm's reader learns of new rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Wake {
    /// It reads again every `--poll-interval`.
    Poll,
    /// It listens for the NOTIFY every append sends, and reads every `--poll-interval` too.
    Notify,
}

/// A target append rate, and what it stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rate {
    /// Commits per second all writers aim for together; 0 for as fast as they can.
    pub per_second: u64,
    /// What the rate stands for.
    pub load: Load,
}

/// What a target rate stands for, as the results label it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Load {
    /// No target: each writer appends again as soon as its append returns.
    Closed,
    /// A fixed rate every arm is expected to sustain.
    Fixed,
    /// A share of the slowest arm's closed-loop maximum, so every arm runs below its own.
    Capacity,
    /// Beyond what some arms sustain: their latency grows for the whole run.
    Overload,
}

/// Parses `--rate`'s values: `N`, or `N:capacity` / `N:overload`.
pub fn parse_rate(text: &str) -> Result<Rate, String> {
    let (number, label) = text.split_once(':').unwrap_or((text, "fixed"));
    let per_second: u64 = number
        .trim()
        .parse()
        .map_err(|_| format!("not a rate: {text:?} (try 1000 or 1000:capacity)"))?;
    let load =
        Load::from_str(label.trim(), true).map_err(|_| format!("not a rate label: {label:?}"))?;

    match (per_second, load) {
        (0, _) => Ok(Rate {
            per_second,
            load: Load::Closed,
        }),
        (_, Load::Closed) => Err(format!("{text:?}: a rate above 0 is not closed")),
        (_, load) => Ok(Rate { per_second, load }),
    }
}

/// The least share of its target rate a run must append to count as sustained.
const SUSTAINED_RATE_SHARE: f64 = 0.99;

/// The longest catch-up after the writers stop for a run to count as sustained: a reader that needs longer
/// was falling behind.
const SUSTAINED_CATCH_UP: Duration = Duration::from_secs(1);

/// The NOTIFY channel of the table arms; `sql/gap_free/*_notify.sql` send on it.
pub const NOTIFY_CHANNEL: &str = "bench_gap_free";

/// Runs every case `--repeats` times, then reports each case's median.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    if args.writers.contains(&0) || args.events_per_commit.contains(&0) || args.read_batch == 0 {
        bail!("--writers, --events-per-commit and --read-batch must be at least 1");
    }
    if args.wakes.is_empty() || args.repeats == 0 {
        bail!("--wakes needs a wake, and --repeats must be at least 1");
    }

    let mut report = report::Report::new(
        "gap-free",
        &[
            "arm",
            "wake",
            "writers",
            "ev/commit",
            "rate",
            "load",
            "events/s",
            "appended ev/s",
            "catch-up s",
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
            "sustained",
        ],
    );
    let cells = cells(args);
    let variants = variants(args);
    let mut runs: Vec<Vec<Result<Measured, String>>> = (0..cells.len() * variants.len())
        .map(|_| Vec::new())
        .collect();
    for round in 0..args.repeats {
        for (c, cell) in cells.iter().enumerate() {
            // Rotated each round, so no arm always follows the same one.
            for k in 0..variants.len() {
                let v = (k + round) % variants.len();
                let case = Case {
                    variant: variants[v],
                    cell: *cell,
                };
                let scratch = server.scratch().await?;
                let result = measure_case(&scratch, case, args).await;
                scratch.cleanup().await?;
                if let Err(error) = &result {
                    eprintln!("gap-free: {case:?} failed: {error:#}");
                }
                runs[c * variants.len() + v].push(result.map_err(|error| format!("{error:#}")));
            }
        }
    }

    for (c, cell) in cells.iter().enumerate() {
        for (v, variant) in variants.iter().enumerate() {
            let case = Case {
                variant: *variant,
                cell: *cell,
            };
            push(&mut report, case, args, &runs[c * variants.len() + v]);
        }
    }

    Ok(report)
}

/// The load of a measurement, shared by every arm.
#[derive(Debug, Clone, Copy)]
struct Cell {
    writers: usize,
    events_per_commit: usize,
    rate: Rate,
}

/// An arm, and for a table arm its wake.
#[derive(Debug, Clone, Copy)]
struct Variant {
    arm: Arm,
    wake: Option<Wake>,
}

/// One measurement.
#[derive(Debug, Clone, Copy)]
struct Case {
    variant: Variant,
    cell: Cell,
}

fn cells(args: &Args) -> Vec<Cell> {
    let mut cells = Vec::new();
    for &rate in &args.rates {
        for &events_per_commit in &args.events_per_commit {
            for &writers in &args.writers {
                cells.push(Cell {
                    writers,
                    events_per_commit,
                    rate,
                });
            }
        }
    }

    cells
}

fn variants(args: &Args) -> Vec<Variant> {
    let mut variants = Vec::new();
    for &arm in &args.arms {
        match arm {
            Arm::Sequencer => variants.push(Variant { arm, wake: None }),
            Arm::PgesAppendOnly if !args.long_transaction.is_zero() => {}
            Arm::PgesAppendOnly => variants.push(Variant { arm, wake: None }),
            Arm::FrontierLock | Arm::Watermark | Arm::UnsafeIdCursor => {
                variants.extend(args.wakes.iter().map(|&wake| Variant {
                    arm,
                    wake: Some(wake),
                }));
            }
        }
    }

    variants
}

/// What one run of a case measured.
struct Measured {
    load: measure::Load,
    cpu: Cpu,
    /// What the reader saw; `None` without one.
    delivery: Option<Delivery>,
    /// How often the sequencer or the subscription reported `Recovering`; `None` for the other arms.
    recovering: Option<u64>,
}

/// What the reader saw, checked, and how long commits took to reach it.
struct Delivery {
    check: Check,
    visibility: measure::Latency,
    /// The commits that returned while the long transaction was open; `None` without one.
    during_hold: Option<measure::Latency>,
    /// Measured commits the reader held before their append returned.
    early: u64,
    /// Measured commits the reader held before the writers stopped, as a share of them.
    visible_during_writes: f64,
    /// From the writers stopping to the reader holding every commit.
    catch_up: Duration,
    /// Events and commits of the measured appends the reader holds.
    events: u64,
    commits: u64,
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
    /// Holes in a log whose positions are contiguous.
    pub gaps: u64,
    /// Commits read after one that started only once they had returned.
    pub real_time_violations: u64,
}

impl Check {
    /// Whether the writers committed something and the reader saw every committed event exactly once, in a
    /// consistent order.
    pub fn passed(&self) -> bool {
        self.committed > 0
            && self.missing == 0
            && self.duplicates == 0
            && self.unknown == 0
            && self.out_of_order == 0
            && self.gaps == 0
            && self.real_time_violations == 0
    }

    fn add(&mut self, other: &Check) {
        self.committed += other.committed;
        self.missing += other.missing;
        self.duplicates += other.duplicates;
        self.unknown += other.unknown;
        self.out_of_order += other.out_of_order;
        self.gaps += other.gaps;
        self.real_time_violations += other.real_time_violations;
    }
}

/// CPU used per second of the measured appends and the catch-up, in cores.
#[derive(Debug, Clone, Copy)]
struct Cpu {
    client: Option<f64>,
    /// The server's process tree; `None` where it is not visible from here.
    server: Option<f64>,
}

/// Reports a case: the median of its runs, and every run's figures.
fn push(report: &mut report::Report, case: Case, args: &Args, runs: &[Result<Measured, String>]) {
    let name = label(case.variant.arm);
    let wake_name = case.variant.wake.map(wake_label);
    let ok: Vec<&Measured> = runs.iter().filter_map(|run| run.as_ref().ok()).collect();
    let failed = runs.len() - ok.len();
    let first_error = runs
        .iter()
        .find_map(|run| run.as_ref().err().cloned())
        .or_else(|| ok.iter().find_map(|run| run.load.first_error.clone()));

    let throughput = |run: &Measured| match &run.delivery {
        Some(delivery) => {
            let seconds = run.load.elapsed + delivery.catch_up;
            (
                measure::per_second(delivery.events, seconds),
                measure::per_second(delivery.commits, seconds),
            )
        }
        None => (run.load.events_per_second(), run.load.calls_per_second()),
    };
    let events_runs: Vec<f64> = ok.iter().map(|run| throughput(run).0).collect();
    let commits_runs: Vec<f64> = ok.iter().map(|run| throughput(run).1).collect();
    let appended_runs: Vec<f64> = ok.iter().map(|run| run.load.events_per_second()).collect();
    let deliveries: Vec<&Delivery> = ok.iter().filter_map(|run| run.delivery.as_ref()).collect();
    let has_reader = !matches!(case.variant.arm, Arm::PgesAppendOnly);
    let catch_up_runs: Vec<f64> = deliveries
        .iter()
        .map(|delivery| delivery.catch_up.as_secs_f64())
        .collect();
    let during_writes_runs: Vec<f64> = deliveries
        .iter()
        .map(|delivery| delivery.visible_during_writes)
        .collect();
    let mut check = Check::default();
    for delivery in &deliveries {
        check.add(&delivery.check);
    }
    let correct = has_reader.then(|| {
        failed == 0
            && !deliveries.is_empty()
            && deliveries
                .iter()
                .all(|delivery| delivery.check.passed() && delivery.visible_during_writes > 0.0)
    });
    let target = case.cell.rate.per_second as f64;
    let sustained = failed == 0
        && !ok.is_empty()
        && ok.iter().all(|run| {
            let kept_rate =
                target == 0.0 || run.load.calls_per_second() >= SUSTAINED_RATE_SHARE * target;
            let kept_reader = run
                .delivery
                .as_ref()
                .is_none_or(|delivery| delivery.catch_up <= SUSTAINED_CATCH_UP);
            kept_rate && kept_reader
        });
    let server_runs: Option<Vec<f64>> = ok.iter().map(|run| run.cpu.server).collect();
    let client_runs: Option<Vec<f64>> = ok.iter().map(|run| run.cpu.client).collect();
    let server_cpu = server_runs.as_deref().and_then(median);
    let client_cpu = client_runs.as_deref().and_then(median);

    let append_latency = median_summary(ok.iter().map(|run| run.load.latency.summary()));
    let visibility = median_summary(
        deliveries
            .iter()
            .map(|delivery| delivery.visibility.summary()),
    );
    let during_hold = median_summary(
        deliveries
            .iter()
            .filter_map(|delivery| delivery.during_hold.as_ref())
            .map(measure::Latency::summary),
    );
    let source = match case.variant.arm {
        Arm::Sequencer => Some(sequencer::label(args.source)),
        _ => None,
    };
    let mut record = json!({
        "bench": "gap-free",
        "arm": name,
        "wake": wake_name,
        "source": source,
        "throughput": if has_reader { "delivered" } else { "appended" },
        "writers": case.cell.writers,
        "events_per_commit": case.cell.events_per_commit,
        "target_rate": case.cell.rate.per_second,
        "load": load_label(case.cell.rate.load),
        "sustained": sustained,
        "payload_bytes": args.payload,
        "poll_interval_ms": case.variant.wake.map(|_| args.poll_interval.as_secs_f64() * 1000.0),
        "long_transaction_s": (!args.long_transaction.is_zero()).then_some(args.long_transaction.as_secs_f64()),
        "synchronous_commit": format!("{:?}", args.synchronous_commit).to_lowercase(),
        "repeats": runs.len(),
        "failed_runs": failed,
        "seconds": median(&ok.iter().map(|run| run.load.elapsed.as_secs_f64()).collect::<Vec<_>>()),
        "commits": ok.iter().map(|run| run.load.calls).sum::<u64>(),
        "events": ok.iter().map(|run| run.load.events).sum::<u64>(),
        "events_per_s": median(&events_runs),
        "events_per_s_min": events_runs.iter().copied().reduce(f64::min),
        "events_per_s_max": events_runs.iter().copied().reduce(f64::max),
        "events_per_s_runs": events_runs,
        "commits_per_s": median(&commits_runs),
        "append_rate_events_per_s": median(&appended_runs),
        "append_rate_events_per_s_runs": appended_runs,
        "catch_up_seconds": median(&catch_up_runs),
        "catch_up_seconds_runs": catch_up_runs,
        "visible_during_writes": median(&during_writes_runs),
    });
    let results = json!({
        "append_latency": append_latency.as_ref().map(MedianSummary::json),
        "visibility": visibility.as_ref().map(MedianSummary::json),
        "visibility_during_hold": during_hold.as_ref().map(MedianSummary::json),
        "visible_before_return": has_reader.then(|| deliveries.iter().map(|delivery| delivery.early).sum::<u64>()),
        "server_cpu_cores": server_cpu,
        "client_cpu_cores": client_cpu,
        "total_cpu_cores": server_cpu.zip(client_cpu).map(|(server, client)| server + client),
        "server_cpu_cores_runs": server_runs,
        "committed": has_reader.then_some(check.committed),
        "missing": has_reader.then_some(check.missing),
        "duplicates": has_reader.then_some(check.duplicates),
        "unknown": has_reader.then_some(check.unknown),
        "out_of_order": has_reader.then_some(check.out_of_order),
        "gaps": has_reader.then_some(check.gaps),
        "real_time_violations": has_reader.then_some(check.real_time_violations),
        "correct": correct,
        "recovering": ok.iter().map(|run| run.recovering).sum::<Option<u64>>(),
        "errors": ok.iter().map(|run| run.load.errors).sum::<u64>(),
        "first_error": first_error,
    });
    // Two objects: one json! of every field exceeds the macro recursion limit.
    if let (Some(fields), Value::Object(results)) = (record.as_object_mut(), results) {
        fields.extend(results);
    }
    if correct == Some(false) {
        eprintln!("gap-free: {name} {wake_name:?} failed its check: {check:?}");
    }
    if !sustained {
        eprintln!(
            "gap-free: {name} {wake_name:?} at {:?} was not sustained; its latencies are not steady-state",
            case.cell.rate
        );
    }

    let dash = || "-".to_owned();
    let ms = |summary: &Option<MedianSummary>, pick: fn(&MedianSummary) -> u64| {
        summary
            .as_ref()
            .map_or_else(dash, |summary| report::ms(pick(summary)))
    };
    let count = |value: u64| {
        if has_reader {
            value.to_string()
        } else {
            dash()
        }
    };
    report.push(
        record,
        vec![
            name,
            wake_name.unwrap_or_else(dash),
            case.cell.writers.to_string(),
            case.cell.events_per_commit.to_string(),
            match case.cell.rate.per_second {
                0 => "max".into(),
                rate => rate.to_string(),
            },
            load_label(case.cell.rate.load),
            median(&events_runs).map_or_else(dash, report::rate),
            median(&appended_runs).map_or_else(dash, report::rate),
            median(&catch_up_runs).map_or_else(dash, |seconds| format!("{seconds:.2}")),
            ms(&append_latency, |summary| summary.p50),
            ms(&append_latency, |summary| summary.p99),
            ms(&visibility, |summary| summary.p50),
            ms(&visibility, |summary| summary.p99),
            ms(&visibility, |summary| summary.max),
            ms(&during_hold, |summary| summary.p99),
            server_cpu.map_or_else(dash, |cores| format!("{cores:.2}")),
            client_cpu.map_or_else(dash, |cores| format!("{cores:.2}")),
            count(check.missing),
            count(check.duplicates),
            count(check.out_of_order + check.gaps + check.real_time_violations),
            correct.map_or_else(dash, |correct| correct.to_string()),
            sustained.to_string(),
        ],
    );
}

/// The median of each percentile over several runs, and how many values they recorded together.
#[derive(Debug, Clone, Copy)]
struct MedianSummary {
    count: u64,
    p50: u64,
    p99: u64,
    p999: u64,
    max: u64,
}

impl MedianSummary {
    fn json(&self) -> Value {
        json!({
            "count": self.count,
            "p50_us": self.p50,
            "p99_us": self.p99,
            "p999_us": self.p999,
            "max_us": self.max,
        })
    }
}

fn median_summary(summaries: impl Iterator<Item = measure::Summary>) -> Option<MedianSummary> {
    let summaries: Vec<measure::Summary> = summaries.collect();
    let pick = |field: fn(&measure::Summary) -> u64| {
        let mut values: Vec<u64> = summaries.iter().map(field).collect();
        values.sort_unstable();
        values.get(values.len() / 2).copied()
    };

    Some(MedianSummary {
        count: summaries.iter().map(|summary| summary.count).sum(),
        p50: pick(|summary| summary.p50)?,
        p99: pick(|summary| summary.p99)?,
        p999: pick(|summary| summary.p999)?,
        max: pick(|summary| summary.max)?,
    })
}

/// The median of `values`; the upper one of an even count. `None` when empty.
fn median(values: &[f64]) -> Option<f64> {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted.get(sorted.len() / 2).copied()
}

async fn measure_case(scratch: &database::Scratch, case: Case, args: &Args) -> Result<Measured> {
    let admin = scratch.pool(1).await?;
    if args.checkpoint == wal::Checkpoint::Before {
        admin
            .execute(sql::statement::CHECKPOINT.sql())
            .await
            .context("CHECKPOINT; the role needs pg_checkpoint")?;
    }
    let server = server_process(&admin).await;
    admin.close().await;
    tokio::time::sleep(args.settle).await;

    let wake = case.variant.wake.unwrap_or(Wake::Poll);
    match case.variant.arm {
        Arm::Sequencer => measure_sequencer(scratch, case, args, server).await,
        Arm::PgesAppendOnly => measure_append_only(scratch, case, args, server).await,
        Arm::FrontierLock => {
            measure_table(scratch, Table::FrontierLock, wake, case, args, server).await
        }
        Arm::Watermark => measure_table(scratch, Table::Watermark, wake, case, args, server).await,
        Arm::UnsafeIdCursor => {
            measure_table(scratch, Table::UnsafeIdCursor, wake, case, args, server).await
        }
    }
}

async fn measure_append_only(
    scratch: &database::Scratch,
    case: Case,
    args: &Args,
    server: Option<ServerProcess>,
) -> Result<Measured> {
    let pool = scratch
        .pool_with(
            append::connections(case.cell.writers),
            args.synchronous_commit,
        )
        .await?;
    let store = database::open_store(
        pool.clone(),
        pges::core::store_name!("bench"),
        store::Outbox::Disabled,
    )
    .await?;
    let writes = write(store_target(&store, case, args), case, args, None, server).await;
    // Read before the pool closes: a backend that has exited but is not yet reaped drops out of the tree.
    let cpu = writes
        .as_ref()
        .ok()
        .map(|writes| writes.cpu_since_start(writes.load.elapsed));
    pool.close().await;
    let writes = writes?;
    let cpu = cpu.unwrap_or(Cpu {
        client: None,
        server: None,
    });

    Ok(Measured {
        load: writes.load,
        cpu,
        delivery: None,
        recovering: None,
    })
}

async fn measure_sequencer(
    scratch: &database::Scratch,
    case: Case,
    args: &Args,
    server: Option<ServerProcess>,
) -> Result<Measured> {
    let outbox_option = match args.source {
        sequencer::Source::Logical => store::Outbox::Disabled,
        sequencer::Source::Outbox => store::Outbox::Enabled,
    };
    let pool = scratch
        .pool_with(
            append::connections(case.cell.writers),
            args.synchronous_commit,
        )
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

    let measured = tail_sequencer(
        &store,
        &subscriber_pool,
        &holder_pool,
        &watch,
        case,
        args,
        server,
    )
    .await;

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
    server: Option<ServerProcess>,
) -> Result<Measured> {
    sequencer::leading(watch, args.catch_up_limit).await?;

    let tail = Arc::new(Mutex::new(Tail::new(
        case.cell.events_per_commit,
        Positions::Contiguous,
    )));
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
    let written = write_and_wait(target, &tail, holder_pool, case, args, server).await;
    // Stopped before the check, so it sees everything the reader delivered.
    handle.shutdown().await?;
    let (writes, caught_up) = written?;
    let mut measured = finish(writes, caught_up, &tail)?;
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
        events: event::BenchEvent::batch(case.cell.events_per_commit, args.payload, &mut rng)
            .into(),
    }
}

/// A table arm's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Table {
    /// `bench_frontier_event`, positions from the frontier lock.
    FrontierLock,
    /// `bench_watermark_event`, read below the snapshot's xmin.
    Watermark,
    /// `bench_watermark_event` read by id alone, with no horizon: broken on purpose.
    UnsafeIdCursor,
}

async fn measure_table(
    scratch: &database::Scratch,
    table: Table,
    wake: Wake,
    case: Case,
    args: &Args,
    server: Option<ServerProcess>,
) -> Result<Measured> {
    let pool = scratch
        .pool_with(
            append::connections(case.cell.writers),
            args.synchronous_commit,
        )
        .await?;
    // One connection reads; with NOTIFY, a second one listens.
    let reader_pool = scratch.pool(2).await?;
    let holder_pool = scratch.pool(1).await?;
    let measured = tail_table(
        &pool,
        &reader_pool,
        &holder_pool,
        table,
        wake,
        case,
        args,
        server,
    )
    .await;
    holder_pool.close().await;
    reader_pool.close().await;
    pool.close().await;

    measured
}

#[expect(
    clippy::too_many_arguments,
    reason = "the pools, the case and its probes"
)]
async fn tail_table(
    pool: &PgPool,
    reader_pool: &PgPool,
    holder_pool: &PgPool,
    table: Table,
    wake: Wake,
    case: Case,
    args: &Args,
    server: Option<ServerProcess>,
) -> Result<Measured> {
    let (statement, notify, positions) = match table {
        Table::FrontierLock => {
            pool.execute(sql::statement::FRONTIER_SCHEMA.sql()).await?;
            (
                sql::statement::frontier_append::Query::fixed(),
                &sql::statement::FRONTIER_NOTIFY,
                Positions::Contiguous,
            )
        }
        Table::Watermark | Table::UnsafeIdCursor => {
            pool.execute(sql::statement::WATERMARK_SCHEMA.sql()).await?;
            (
                typed::Rendered::variant::<sql::statement::watermark_append::Query>(
                    &pges::postgres::sql::template::Values::new(),
                ),
                &sql::statement::WATERMARK_NOTIFY,
                Positions::Increasing,
            )
        }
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

    let tail = Arc::new(Mutex::new(Tail::new(
        case.cell.events_per_commit,
        positions,
    )));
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
    let payloads = (0..case.cell.events_per_commit)
        .map(|_| match event::BenchEvent::sized(args.payload, &mut rng) {
            event::BenchEvent::Recorded { data } => data.into_bytes(),
        })
        .collect();
    let target = Target::Table {
        pool: pool.clone(),
        statement,
        payloads: Arc::new(payloads),
    };
    let written = write_and_wait(target, &tail, holder_pool, case, args, server).await;
    // Stopped before the check, so it sees everything the reader read.
    let _ = stop_reader.send(());
    let read = reader.await.context("the reader panicked")?;
    let (writes, caught_up) = written?;
    read?;

    finish(writes, caught_up, &tail)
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
    let positioned = |position: i64, commit_id: Uuid| {
        (
            Key {
                major: position,
                minor: 0,
            },
            commit_id,
        )
    };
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
            Ok(rows
                .into_iter()
                .map(|row| positioned(row.position, row.commit_id))
                .collect())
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
        Table::UnsafeIdCursor => {
            let rows = sql::statement::unsafe_id_read::Query::fixed()
                .bind(sql::statement::unsafe_id_read::Params {
                    after: cursor.major,
                    limit,
                })
                .fetch_all(pool)
                .await
                .context("reading the watermark log by id")?;
            Ok(rows
                .into_iter()
                .map(|row| positioned(row.id, row.commit_id))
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

/// What the writers did: the measured load, every commit they committed, and when things happened.
struct Writes {
    load: measure::Load,
    ledger: HashMap<Uuid, Committed>,
    /// When the measured appends started and stopped.
    started: Instant,
    stopped: Instant,
    /// CPU when the measured appends started.
    cpu_start: CpuTicks,
    server: Option<ServerProcess>,
    hold: Option<Window>,
}

impl Writes {
    /// CPU per second over `elapsed` since the measured appends started, read now.
    fn cpu_since_start(&self, elapsed: Duration) -> Cpu {
        cpu_between(self.cpu_start, cpu_ticks(self.server), elapsed)
    }
}

/// When a long transaction held its transaction id.
#[derive(Debug, Clone, Copy)]
struct Window {
    from: Instant,
    to: Instant,
}

/// Appends for the warm-up and the measured run; with `holder` and `--long-transaction`, holds a transaction
/// id open from the start of the measured run.
async fn write(
    target: Target,
    case: Case,
    args: &Args,
    holder: Option<&PgPool>,
    server: Option<ServerProcess>,
) -> Result<Writes> {
    let ledger: Ledger = Arc::new(Mutex::new(HashMap::new()));
    let pacing = match case.cell.rate.per_second {
        0 => measure::Pacing::Closed,
        rate => measure::Pacing::Every(Duration::from_secs_f64(
            case.cell.writers as f64 / rate as f64,
        )),
    };
    let warm_up = Append {
        target,
        ledger: ledger.clone(),
        phase: Phase::WarmUp,
    };
    if !args.warmup.is_zero() {
        let load =
            measure::drive(warm_up.clone(), case.cell.writers, args.warmup, pacing, 13).await?;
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
    let cpu_start = cpu_ticks(server);
    let started = Instant::now();
    let load = measure::drive(measured, case.cell.writers, args.duration, pacing, 17).await?;
    let stopped = Instant::now();
    let hold = match holding {
        Some(holding) => Some(holding.await.context("the long transaction panicked")??),
        None => None,
    };

    let ledger = std::mem::take(&mut *ledger.lock().unwrap_or_else(PoisonError::into_inner));
    Ok(Writes {
        load,
        ledger,
        started,
        stopped,
        cpu_start,
        server,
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

/// When the reader held every commit, and the CPU used from the start of the measured appends until then.
struct CaughtUp {
    at: Instant,
    cpu: Cpu,
}

/// Writes, then waits until the reader holds every commit or `--catch-up-limit` passes.
async fn write_and_wait(
    target: Target,
    tail: &Arc<Mutex<Tail>>,
    holder: &PgPool,
    case: Case,
    args: &Args,
    server: Option<ServerProcess>,
) -> Result<(Writes, CaughtUp)> {
    let writes = write(target, case, args, Some(holder), server).await?;

    let committed = writes.ledger.len() as u64;
    let deadline = Instant::now() + args.catch_up_limit;
    while tail.lock().unwrap_or_else(PoisonError::into_inner).complete < committed
        && Instant::now() < deadline
    {
        tokio::time::sleep(CATCH_UP_CHECK).await;
    }
    let at = Instant::now();
    let cpu = writes.cpu_since_start(at.saturating_duration_since(writes.started));

    Ok((writes, CaughtUp { at, cpu }))
}

/// Checks what the stopped reader saw.
fn finish(writes: Writes, caught_up: CaughtUp, tail: &Arc<Mutex<Tail>>) -> Result<Measured> {
    let tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
    let mut delivery = tail.check(&writes.ledger, writes.hold, writes.stopped)?;
    delivery.catch_up = caught_up.at.saturating_duration_since(writes.stopped);

    Ok(Measured {
        load: writes.load,
        cpu: caught_up.cpu,
        delivery: Some(delivery),
        recovering: None,
    })
}

/// How often the run checks whether the reader has caught up, once the writers stop. It bounds how precisely
/// `catch_up_seconds` is measured; the visibility latency comes from the reader's own clock.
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

/// Feeds the subscription's records into the tail.
struct TailHandler {
    tail: Arc<Mutex<Tail>>,
}

impl handler::Handler for TailHandler {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let now = Instant::now();
        let mut tail = self.tail.lock().unwrap_or_else(PoisonError::into_inner);
        for recorded in batch.iter() {
            let key = Key {
                major: recorded.position().to_i64(),
                minor: 0,
            };
            match recorded {
                batch::RawRecorded::Event(event) => {
                    tail.record(key, event.commit_id.as_uuid(), now);
                }
                // A system event takes a position too; the log is contiguous only with it counted.
                _ => tail.pass(key),
            }
        }

        Ok(())
    }
}

/// Whether a log's positions follow each other with no hole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Positions {
    /// Each position is the previous one plus one: pges's log and the frontier-lock log.
    Contiguous,
    /// Positions only grow: the watermark log, whose ids a rolled-back append leaves holes in.
    Increasing,
}

/// What a tailing reader saw, in the order it saw it.
#[derive(Debug)]
pub struct Tail {
    events_per_commit: u64,
    positions: Positions,
    last_key: Option<Key>,
    last_commit: Option<Uuid>,
    commits: HashMap<Uuid, Seen>,
    /// Commits in the order the reader first saw them.
    order: Vec<Uuid>,
    /// Commits seen with all their events.
    complete: u64,
    out_of_order: u64,
    gaps: u64,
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
    pub fn new(events_per_commit: usize, positions: Positions) -> Self {
        Self {
            events_per_commit: events_per_commit as u64,
            positions,
            last_key: None,
            last_commit: None,
            commits: HashMap::new(),
            order: Vec::new(),
            complete: 0,
            out_of_order: 0,
            gaps: 0,
            split: 0,
        }
    }

    /// Records one event the reader saw at `at`.
    pub fn record(&mut self, key: Key, commit_id: Uuid, at: Instant) {
        self.pass(key);
        if self
            .last_commit
            .is_some_and(|last| last != commit_id && self.commits.contains_key(&commit_id))
        {
            self.split += 1;
        }
        self.last_commit = Some(commit_id);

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

    /// Records a position the reader passed that holds no measured event.
    pub fn pass(&mut self, key: Key) {
        match self.last_key {
            Some(last) if key <= last => self.out_of_order += 1,
            Some(last)
                if self.positions == Positions::Contiguous && key.major != last.major + 1 =>
            {
                self.gaps += 1;
            }
            // A contiguous log starts at position 1, and the reader reads it from the beginning.
            None if self.positions == Positions::Contiguous && key.major != 1 => self.gaps += 1,
            _ => {}
        }
        self.last_key = Some(key);
    }

    /// Checks what was seen against `ledger`, and measures the visibility latency of its measured commits,
    /// also of those that returned during `hold`. The writers stopped at `stopped`.
    fn check(
        &self,
        ledger: &HashMap<Uuid, Committed>,
        hold: Option<Window>,
        stopped: Instant,
    ) -> Result<Delivery> {
        let mut check = Check {
            committed: ledger.len() as u64,
            out_of_order: self.out_of_order,
            gaps: self.gaps,
            duplicates: self.split,
            ..Check::default()
        };
        let mut visibility = measure::Latency::new()?;
        let mut during_hold = match hold {
            Some(_) => Some(measure::Latency::new()?),
            None => None,
        };
        let mut early = 0;
        let mut measured = 0_u64;
        let mut seen_during_writes = 0_u64;

        for (commit_id, committed) in ledger {
            let completed_at = self
                .commits
                .get(commit_id)
                .and_then(|seen| seen.completed_at);
            let Some(completed_at) = completed_at else {
                check.missing += 1;
                continue;
            };
            if committed.phase != Phase::Measured {
                continue;
            }
            measured += 1;
            if completed_at < stopped {
                seen_during_writes += 1;
            }
            if completed_at < committed.returned {
                early += 1;
            }
            let latency = completed_at.saturating_duration_since(committed.returned);
            visibility.record(latency);
            let held = hold.is_some_and(|hold| (hold.from..=hold.to).contains(&committed.returned));
            if let Some(during_hold) = during_hold.as_mut().filter(|_| held) {
                during_hold.record(latency);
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

        Ok(Delivery {
            check,
            visibility,
            during_hold,
            early,
            visible_during_writes: if measured == 0 {
                0.0
            } else {
                seen_during_writes as f64 / measured as f64
            },
            catch_up: Duration::ZERO,
            events: measured * self.events_per_commit,
            commits: measured,
        })
    }
}

/// The PostgreSQL server's postmaster, when it runs on this machine and its processes are visible here.
#[derive(Debug, Clone, Copy)]
struct ServerProcess {
    postmaster: u32,
}

/// Finds the server's postmaster through this connection's backend: the backend's process must exist here
/// and name this database in its title, so a server elsewhere, or in another PID namespace, gives `None`.
async fn server_process(pool: &PgPool) -> Option<ServerProcess> {
    let backend = sql::statement::backend::Query::fixed()
        .bind(sql::statement::backend::Params {})
        .fetch_one(pool)
        .await
        .ok()?;
    let pid = u32::try_from(backend.pid).ok()?;
    let title = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let title = String::from_utf8_lossy(&title);
    if !title.starts_with("postgres:") || !title.contains(backend.database.as_str()) {
        return None;
    }
    let postmaster = process_stat(pid)?.parent;

    Some(ServerProcess { postmaster })
}

/// Linux's clock ticks per second in `/proc` (`USER_HZ`), fixed by its ABI.
const TICKS_PER_SECOND: f64 = 100.0;

/// CPU time from `/proc`, in ticks.
#[derive(Debug, Clone, Copy)]
struct CpuTicks {
    client: Option<u64>,
    server: Option<u64>,
}

fn cpu_ticks(server: Option<ServerProcess>) -> CpuTicks {
    CpuTicks {
        client: process_stat(std::process::id()).map(|stat| stat.own),
        server: server.and_then(|server| server_ticks(server.postmaster)),
    }
}

/// The CPU of the postmaster and every process it started: the live ones, and through the postmaster's
/// waited-for children's time, the ones that have exited.
fn server_ticks(postmaster: u32) -> Option<u64> {
    let mut total = process_stat(postmaster)?.with_children;
    for entry in std::fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if let Some(stat) = process_stat(pid).filter(|stat| stat.parent == postmaster) {
            total += stat.own;
        }
    }

    Some(total)
}

/// What `/proc/<pid>/stat` says about a process's CPU, in ticks.
#[derive(Debug, Clone, Copy)]
struct ProcessStat {
    parent: u32,
    /// Its own user and system time.
    own: u64,
    /// Its own time and that of the children it has waited for.
    with_children: u64,
}

fn process_stat(pid: u32) -> Option<ProcessStat> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_stat(&stat)
}

fn parse_stat(stat: &str) -> Option<ProcessStat> {
    // Fields after the command name, which may hold spaces: ppid is the 2nd, utime, stime, cutime and
    // cstime the 12th to 15th.
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let number = |index: usize| fields.get(index)?.parse::<u64>().ok();
    let own = number(11)? + number(12)?;

    Some(ProcessStat {
        parent: fields.get(1)?.parse().ok()?,
        own,
        with_children: own + number(13)? + number(14)?,
    })
}

fn cpu_between(before: CpuTicks, after: CpuTicks, elapsed: Duration) -> Cpu {
    let seconds = elapsed.as_secs_f64().max(f64::EPSILON);
    let cores = |before: Option<u64>, after: Option<u64>| {
        let ticks = after?.checked_sub(before?)?;
        Some(ticks as f64 / TICKS_PER_SECOND / seconds)
    };

    Cpu {
        client: cores(before.client, after.client),
        server: cores(before.server, after.server),
    }
}

fn label(arm: Arm) -> String {
    arm.to_possible_value()
        .map_or_else(|| format!("{arm:?}"), |value| value.get_name().to_owned())
}

fn load_label(load: Load) -> String {
    load.to_possible_value()
        .map_or_else(|| format!("{load:?}"), |value| value.get_name().to_owned())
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

    use super::{Committed, Key, Phase, Positions, Tail, Window, median, parse_stat, server_ticks};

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
        let mut tail = Tail::new(2, Positions::Contiguous);
        let seen = base + Duration::from_millis(20);
        for (n, commit) in [a, a, b, b].into_iter().enumerate() {
            tail.record(key(n as i64 + 1), commit, seen);
        }

        let delivery = tail
            .check(&ledger, None, base + Duration::from_millis(100))
            .unwrap();
        assert!(delivery.check.passed(), "{:?}", delivery.check);
        assert_eq!(delivery.visibility.count(), 2);
        assert!(delivery.during_hold.is_none());
        assert_eq!(delivery.early, 0);
        assert!((delivery.visible_during_writes - 1.0).abs() < f64::EPSILON);
        assert_eq!(delivery.events, 4);
    }

    #[test]
    fn a_tail_read_after_the_writers_stopped_shows_it() {
        let base = Instant::now();
        let a = Uuid::now_v7();
        let ledger = HashMap::from([(a, committed(base, 0, 10))]);
        let mut tail = Tail::new(1, Positions::Contiguous);
        tail.record(key(1), a, base + Duration::from_millis(200));

        let delivery = tail
            .check(&ledger, None, base + Duration::from_millis(100))
            .unwrap();
        assert!(delivery.check.passed());
        assert!(delivery.visible_during_writes.abs() < f64::EPSILON);
    }

    #[test]
    fn commits_returned_during_the_hold_are_measured_apart() {
        let base = Instant::now();
        let [before, during] = [Uuid::now_v7(), Uuid::now_v7()];
        let ledger = HashMap::from([
            (before, committed(base, 0, 10)),
            (during, committed(base, 20, 30)),
        ]);
        let mut tail = Tail::new(1, Positions::Contiguous);
        tail.record(key(1), before, base + Duration::from_millis(11));
        tail.record(key(2), during, base + Duration::from_millis(500));
        let hold = Window {
            from: base + Duration::from_millis(15),
            to: base + Duration::from_millis(490),
        };

        let delivery = tail
            .check(&ledger, Some(hold), base + Duration::from_millis(600))
            .unwrap();
        assert!(delivery.check.passed(), "{:?}", delivery.check);
        let during_hold = delivery.during_hold.unwrap().summary();
        assert_eq!(during_hold.count, 1);
        assert!(
            (465_000..=475_000).contains(&during_hold.max),
            "{during_hold:?}"
        );
        assert_eq!(delivery.visibility.count(), 2);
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
        let mut tail = Tail::new(1, Positions::Contiguous);
        let seen = base + Duration::from_millis(60);
        tail.record(key(1), b, seen);
        tail.record(key(2), a, seen);
        tail.record(key(2), stray, seen);
        tail.record(key(5), b, seen);

        let check = tail
            .check(&ledger, None, base + Duration::from_millis(100))
            .unwrap()
            .check;
        assert_eq!(check.committed, 3);
        assert_eq!(check.missing, 1);
        assert_eq!(check.duplicates, 2);
        assert_eq!(check.unknown, 1);
        assert_eq!(check.out_of_order, 1);
        assert_eq!(check.gaps, 1);
        assert_eq!(check.real_time_violations, 1);
        assert!(!check.passed());
    }

    #[test]
    fn nothing_committed_does_not_pass() {
        let tail = Tail::new(1, Positions::Increasing);

        let check = tail
            .check(&HashMap::new(), None, Instant::now())
            .unwrap()
            .check;
        assert!(!check.passed());
    }

    #[test]
    fn a_process_stat_parses() {
        let stat =
            "1234 (postgres: a b) S 99 1234 1234 0 -1 4194560 100 0 0 0 7 3 20 10 20 0 1 0 5 0 0";

        let parsed = parse_stat(stat).unwrap();
        assert_eq!(parsed.parent, 99);
        assert_eq!(parsed.own, 10);
        assert_eq!(parsed.with_children, 40);
    }

    #[test]
    fn a_process_tree_counts_its_own_time() {
        // This process has no children; its tree's time is at least its own.
        let pid = std::process::id();

        assert!(server_ticks(pid).is_some());
    }

    #[test]
    fn rates_parse_with_their_labels() {
        let rate = |per_second, load| super::Rate { per_second, load };

        assert_eq!(super::parse_rate("0"), Ok(rate(0, super::Load::Closed)));
        assert_eq!(super::parse_rate("250"), Ok(rate(250, super::Load::Fixed)));
        assert_eq!(
            super::parse_rate("20000:overload"),
            Ok(rate(20000, super::Load::Overload))
        );
        assert_eq!(
            super::parse_rate("3500:capacity"),
            Ok(rate(3500, super::Load::Capacity))
        );
        assert!(super::parse_rate("1000:closed").is_err());
        assert!(super::parse_rate("fast").is_err());
    }

    #[test]
    fn medians_take_the_middle() {
        assert_eq!(median(&[3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(median(&[]), None);
    }
}

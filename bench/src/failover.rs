//! The delivery gap while a lease changes hands, with the sequencer and the subscriptions running in this
//! process as libraries.
//!
//! Each measurement runs in a scratch database of its own. Writers append single events at `--rate` for
//! `--before`, then the holder of a lease stops, and the writers go on for `--after`. A `clean` stop shuts
//! the holder down, so it releases its lease. A `crash` aborts its task and closes its pool, as a killed
//! process closes its connections; its lease lapses after its time to live.
//!
//! - `sequencer`: two sequencers with pools of their own; the first leads. The run records when the second
//!   leads, and when it first announces a position above the log's newest at the stop: the first position
//!   the new leader logged. The lag of an event is the time from its append returning to the first
//!   announcement of its position by either sequencer.
//! - `subscription`: one sequencer, and two instances of one subscription of the bench category, each with
//!   a pool of its own and the sequencer's in-process watch. With one shard, the first holds the lease and
//!   the second stands by. With more, each holds some shards, and the second takes over the first's. Each
//!   handler writes a row per event to `bench_handled`: in the batch's transaction for `run-pg`, after it
//!   for `run`. Missing events are appended ones with no row; duplicates are rows beyond one per event. The
//!   lag of an event is the time from its append returning to its first delivery whose row committed. The
//!   handling gap is the longest time between two such deliveries. With shards, the first delivery and
//!   the gap count only the events of the shards the first instance held at the stop.
//!
//! Every lag is reported for all events, and for the events appended after the stop.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use serde_json::json;
use sqlx::{Executor, PgPool};
use tokio::{
    sync::{oneshot, watch as channel},
    task::JoinHandle,
    time::Instant,
};
use uuid::Uuid;

use pges::core::{interval, stream};
use pges::postgres::{
    sql::{template, typed::Query as _},
    store,
};
use pges::replication::config;
use pges::sequencer::{logical, outbox, sequencer as seq, source, watch};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    waker,
};

use crate::{append as append_bench, database, event, measure, report, sequencer, sql};

/// Options of `pges-bench failover`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// What changes hands, comma-separated.
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "sequencer,subscription"
    )]
    pub targets: Vec<Target>,
    /// How the holder stops, comma-separated.
    #[arg(long, value_enum, value_delimiter = ',', default_value = "clean,crash")]
    pub stops: Vec<Stop>,
    /// The sequencers' source.
    #[arg(long, value_enum, default_value = "logical")]
    pub source: sequencer::Source,
    /// Shards of the subscription, comma-separated: one measurement per count; 1 is not sharded.
    #[arg(long, value_delimiter = ',', default_value = "1,4")]
    pub shards: Vec<u16>,
    /// How the subscription delivers, comma-separated.
    #[arg(long, value_enum, value_delimiter = ',', default_value = "run-pg,run")]
    pub deliveries: Vec<Delivery>,
    /// Events per second all writers aim for together.
    #[arg(long, default_value_t = 1000)]
    pub rate: u64,
    /// Concurrent writers.
    #[arg(long, default_value_t = 8)]
    pub concurrency: usize,
    /// Streams the appends spread over.
    #[arg(long, default_value_t = 10_000)]
    pub streams: usize,
    /// Bytes of payload per event.
    #[arg(long, default_value_t = 100)]
    pub payload: usize,
    /// The writers' synchronous_commit. The pges-testing servers run with it off, which delays logical
    /// decoding by up to `wal_writer_delay`.
    #[arg(long, value_enum, default_value = "server")]
    pub synchronous_commit: database::SynchronousCommit,
    /// How long the writers append before the holder stops.
    #[arg(long, default_value = "5s", value_parser = crate::parse_duration)]
    pub before: Duration,
    /// How long the writers append after the holder stops. Longer than a lease, so a crash's takeover
    /// happens while they append.
    #[arg(long, default_value = "25s", value_parser = crate::parse_duration)]
    pub after: Duration,
    /// The sequencers' lease time to live.
    #[arg(long, default_value = "10s", value_parser = parse_interval)]
    pub sequencer_lease: interval::Interval,
    /// The subscription's lease time to live.
    #[arg(long, default_value = "15s", value_parser = parse_interval)]
    pub subscription_lease: interval::Interval,
    /// How often a standby sequencer or subscription instance tries to take a lease.
    #[arg(long, default_value = "1s", value_parser = parse_interval)]
    pub acquire_interval: interval::Interval,
    /// How long to wait for a takeover, or for the log and the subscription to catch up, before giving up.
    #[arg(long, default_value = "120s", value_parser = crate::parse_duration)]
    pub catch_up_limit: Duration,
}

/// What changes hands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Target {
    /// The sequencer's lease, between two sequencers.
    Sequencer,
    /// A subscription's lease, or its shards' leases, between two instances.
    Subscription,
}

/// How the holder stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Stop {
    /// A shutdown: it finishes its batch and releases its lease.
    Clean,
    /// Its task is aborted and its pool closed: the lease lapses.
    Crash,
}

/// How the subscription hands batches to its handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Delivery {
    /// `run_pg`: the handler's row and the checkpoint commit together, exactly once.
    RunPg,
    /// `run`: the handler's row commits before the checkpoint, at least once.
    Run,
}

/// Parses a duration that must be a valid [`interval::Interval`].
pub fn parse_interval(text: &str) -> Result<interval::Interval, String> {
    let duration = crate::parse_duration(text)?;
    interval::Interval::new(duration).ok_or_else(|| format!("{text:?}: from 1 ms to 30 days"))
}

/// Runs every target and stop, and for subscriptions every shard count and delivery.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    let mut report = report::Report::new(
        "failover",
        &[
            "target",
            "stop",
            "variant",
            "appended ev/s",
            "takeover s",
            "first new s",
            "gap s",
            "lag p50 ms",
            "lag p99 ms",
            "lag max ms",
            "missing",
            "dups",
            "recovering",
        ],
    );
    for target in &args.targets {
        for stop in &args.stops {
            match target {
                Target::Sequencer => {
                    let scratch = server.scratch().await?;
                    let result = sequencer_failover(&scratch, *stop, args).await;
                    scratch.cleanup().await?;
                    push(&mut report, args, *stop, &result?);
                }
                Target::Subscription => {
                    for shards in &args.shards {
                        for delivery in &args.deliveries {
                            let scratch = server.scratch().await?;
                            let result =
                                subscription_failover(&scratch, *stop, *shards, *delivery, args)
                                    .await;
                            scratch.cleanup().await?;
                            push(&mut report, args, *stop, &result?);
                        }
                    }
                }
            }
        }
    }

    Ok(report)
}

/// What one failover measured.
struct Measured {
    /// `sequencer` or `subscription`, with what varies within it.
    target: Target,
    variant: serde_json::Value,
    /// The appends.
    load: measure::Load,
    /// From the stop's start until it returned.
    stopping: Duration,
    /// From the stop until the other holds what the stopped one held.
    takeover: Duration,
    /// Sequencer: from the stop until the new leader announced a position it logged. Subscription: from
    /// the stop until the other instance first delivered an event of a shard that changed hands.
    first_new: Option<Duration>,
    /// The longest time with no delivery (subscription) or no announcement (sequencer) between two.
    /// Subscription: only the events of the shards that changed hands.
    gap: Option<Duration>,
    /// The lag of every event, and of those appended after the stop.
    lag: measure::Latency,
    lag_after_stop: measure::Latency,
    /// Subscription only: appended events never delivered, and deliveries beyond one per event.
    missing: Option<u64>,
    duplicates: Option<u64>,
    /// `Recovering` states seen on either side.
    recovering: u64,
}

fn push(report: &mut report::Report, args: &Args, stop: Stop, measured: &Measured) {
    let lag = measured.lag.summary();
    let after = measured.lag_after_stop.summary();
    let target = name(measured.target);
    let stop_name = name(stop);
    let variant = match &measured.variant {
        serde_json::Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| match value {
                serde_json::Value::String(text) => format!("{key}={text}"),
                other => format!("{key}={other}"),
            })
            .collect::<Vec<_>>()
            .join(" "),
        other => other.to_string(),
    };
    let lease = match measured.target {
        Target::Sequencer => args.sequencer_lease,
        Target::Subscription => args.subscription_lease,
    };
    let seconds = |duration: Duration| duration.as_secs_f64();
    let record = json!({
        "bench": "failover",
        "target": target,
        "stop": stop_name,
        "variant": measured.variant,
        "concurrency": args.concurrency,
        "target_rate": args.rate,
        "synchronous_commit": format!("{:?}", args.synchronous_commit).to_lowercase(),
        "lease_seconds": lease.get().as_secs_f64(),
        "acquire_interval_seconds": args.acquire_interval.get().as_secs_f64(),
        "before_seconds": args.before.as_secs_f64(),
        "after_seconds": args.after.as_secs_f64(),
        "seconds": measured.load.elapsed.as_secs_f64(),
        "events": measured.load.events,
        "appended_events_per_s": measured.load.events_per_second(),
        "append_latency": measured.load.latency.summary().json(),
        "stop_seconds": seconds(measured.stopping),
        "takeover_seconds": seconds(measured.takeover),
        "first_new_seconds": measured.first_new.map(seconds),
        "gap_seconds": measured.gap.map(seconds),
        "lag": lag.json(),
        "lag_after_stop": after.json(),
        "missing": measured.missing,
        "duplicates": measured.duplicates,
        "recovering": measured.recovering,
        "errors": measured.load.errors,
        "first_error": measured.load.first_error,
    });
    let optional = |value: Option<u64>| value.map_or_else(|| "-".to_owned(), |n| n.to_string());
    report.push(
        record,
        vec![
            target,
            stop_name,
            variant,
            report::rate(measured.load.events_per_second()),
            format!("{:.2}", seconds(measured.takeover)),
            measured
                .first_new
                .map_or_else(|| "-".to_owned(), |first| format!("{:.2}", seconds(first))),
            measured
                .gap
                .map_or_else(|| "-".to_owned(), |gap| format!("{:.2}", seconds(gap))),
            report::ms(lag.p50),
            report::ms(lag.p99),
            report::ms(lag.max),
            optional(measured.missing),
            optional(measured.duplicates),
            measured.recovering.to_string(),
        ],
    );
}

async fn sequencer_failover(
    scratch: &database::Scratch,
    stop: Stop,
    args: &Args,
) -> Result<Measured> {
    let (writer_pool, store) = open_writers(scratch, args, args.source).await?;
    let mut config = seq::SequencerConfig::default();
    config.lease = seq::Lease::new(args.sequencer_lease);
    config.acquire_interval = args.acquire_interval;
    let limit = args.catch_up_limit + args.sequencer_lease.get();

    let leader = Running::start(scratch, args.source, config.clone(), Bootstrap::Slot).await?;
    sequencer::leading(&leader.watch, limit).await?;
    let standby = Running::start(scratch, args.source, config, Bootstrap::Existing).await?;
    wait_status(&standby.watch, limit, |status| {
        matches!(status, seq::Status::Standby)
    })
    .await
    .context("waiting for the second sequencer to stand by")?;
    let recovering = [
        sequencer::count_recovering(&leader.watch),
        sequencer::count_recovering(&standby.watch),
    ];

    let measured = measure_sequencers(&store, &leader, &standby, stop, args, limit).await;

    let leader_ended = leader.stop(Stop::Clean).await;
    let standby_ended = standby.stop(Stop::Clean).await;
    writer_pool.close().await;
    let mut measured = measured?;
    leader_ended?;
    standby_ended?;
    measured.recovering = recovering.iter().map(|count| *count.borrow()).sum();

    Ok(measured)
}

async fn measure_sequencers(
    store: &store::Store,
    leader: &Running,
    standby: &Running,
    stop: Stop,
    args: &Args,
    limit: Duration,
) -> Result<Measured> {
    let timelines = [&leader.watch, &standby.watch].map(|watch| {
        let (stop_timeline, stopped) = oneshot::channel::<()>();
        let timeline = tokio::spawn(sequencer::record_timeline(
            watch.high_water(store.store_id()),
            stopped,
        ));
        (stop_timeline, timeline)
    });
    let returned = Arc::new(Mutex::new(Vec::new()));
    let writers = spawn_writers(store, &returned, args);

    tokio::time::sleep(args.before).await;
    let takeover = {
        let mut status = standby.watch.status();
        tokio::spawn(async move {
            let _ = status
                .wait_for(|status| matches!(status, seq::Status::Leading(_)))
                .await;
            Instant::now()
        })
    };
    let stopped_at = Instant::now();
    leader.stop_now(stop).await?;
    let stopping = stopped_at.elapsed();
    let newest_at_stop = newest_position(store).await?;

    let load = writers.await.context("the writers panicked")??;
    let returned = std::mem::take(&mut *returned.lock().unwrap_or_else(PoisonError::into_inner));
    let positions = sequencer::sustained_positions(store, &returned, limit).await?;
    let newest = positions.iter().copied().max().unwrap_or(0);
    let mut high_water = standby.watch.high_water(store.store_id());
    let reached = sequencer::reach(&mut high_water, newest, limit).await;
    let took_over_at = tokio::time::timeout(limit, takeover).await;
    let mut recorded = Vec::new();
    for (stop_timeline, timeline) in timelines {
        let _ = stop_timeline.send(());
        recorded.push(timeline.await.context("a watch recorder panicked")?);
    }
    reached?;
    let took_over_at = took_over_at
        .context("the second sequencer did not lead")?
        .context("the takeover watcher panicked")?;
    let [leader_timeline, standby_timeline]: [Vec<(Instant, u64)>; 2] = recorded
        .try_into()
        .map_err(|_| anyhow::anyhow!("two timelines"))?;

    let first_new = standby_timeline
        .iter()
        .find(|(_, high_water)| *high_water > newest_at_stop)
        .map(|(at, _)| at.saturating_duration_since(stopped_at));
    let mut announced: Vec<Instant> = leader_timeline
        .iter()
        .chain(&standby_timeline)
        .map(|(at, _)| *at)
        .collect();
    announced.sort();
    let gap = longest_gap(&announced);

    let mut lag = measure::Latency::new()?;
    let mut lag_after_stop = measure::Latency::new()?;
    for ((_, returned_at), position) in returned.iter().zip(&positions) {
        let announced_at = [&leader_timeline, &standby_timeline]
            .into_iter()
            .filter_map(|timeline| first_at(timeline, *position))
            .min()
            .with_context(|| format!("no sequencer announced position {position}"))?;
        let event_lag = announced_at.saturating_duration_since(*returned_at);
        lag.record(event_lag);
        if *returned_at >= stopped_at {
            lag_after_stop.record(event_lag);
        }
    }

    Ok(Measured {
        target: Target::Sequencer,
        variant: json!({ "source": sequencer::label(args.source) }),
        load,
        stopping,
        takeover: took_over_at.saturating_duration_since(stopped_at),
        first_new,
        gap: Some(gap),
        lag,
        lag_after_stop,
        missing: None,
        duplicates: None,
        recovering: 0,
    })
}

async fn subscription_failover(
    scratch: &database::Scratch,
    stop: Stop,
    shards: u16,
    delivery: Delivery,
    args: &Args,
) -> Result<Measured> {
    let shards = subscription::Shards::new(shards).context("--shards: from 1 to 1024")?;
    let (writer_pool, store) = open_writers(scratch, args, sequencer::Source::Logical).await?;
    writer_pool
        .execute(sql::statement::CREATE_HANDLED.sql())
        .await
        .context("creating bench_handled")?;
    let mut config = seq::SequencerConfig::default();
    config.acquire_interval = args.acquire_interval;
    let sequencing =
        Running::start(scratch, sequencer::Source::Logical, config, Bootstrap::Slot).await?;
    let limit = args.catch_up_limit + args.subscription_lease.get();
    sequencer::leading(&sequencing.watch, limit).await?;

    let case = Case {
        stop,
        shards,
        delivery,
    };
    let measured = measure_instances(scratch, &store, &sequencing.watch, case, args, limit).await;

    let sequencer_ended = sequencing.stop(Stop::Clean).await;
    writer_pool.close().await;
    let measured = measured?;
    sequencer_ended?;

    Ok(measured)
}

/// One subscription measurement: how the holder stops, the shards and the delivery.
#[derive(Debug, Clone, Copy)]
struct Case {
    stop: Stop,
    shards: subscription::Shards,
    delivery: Delivery,
}

async fn measure_instances(
    scratch: &database::Scratch,
    store: &store::Store,
    watch: &watch::Watch,
    case: Case,
    args: &Args,
    limit: Duration,
) -> Result<Measured> {
    let Case {
        stop,
        shards,
        delivery,
    } = case;
    let all = usize::from(shards.get());
    let holds_all = holds_all(shards);
    let first = Instance::start(scratch, store, watch, 0, shards, delivery, args).await?;
    wait_instance(&first, limit, holds_all).await?;
    let second = Instance::start(scratch, store, watch, 1, shards, delivery, args).await?;
    let first_status = first.status.clone();
    wait_instance(&second, limit, move |status| match all {
        1 => matches!(status.state, subscription::State::Standby),
        _ => !status.shards.is_empty() && first_status.borrow().shards.len() < all,
    })
    .await
    .context("waiting for the second instance to stand by or take its shards")?;

    let measured = measure_takeover(store, &first, &second, stop, args, limit, shards).await;

    let first_ended = first.stop(Stop::Clean).await;
    let second_ended = second.stop(Stop::Clean).await;
    let mut measured = measured?;
    first_ended?;
    second_ended?;
    measured.variant = json!({
        "shards": shards.get(),
        "delivery": name(delivery),
    });

    Ok(measured)
}

async fn measure_takeover(
    store: &store::Store,
    first: &Instance,
    second: &Instance,
    stop: Stop,
    args: &Args,
    limit: Duration,
    shards: subscription::Shards,
) -> Result<Measured> {
    let holds_all = holds_all(shards);
    let returned = Arc::new(Mutex::new(Vec::new()));
    let writers = spawn_writers(store, &returned, args);

    tokio::time::sleep(args.before).await;
    let takeover = {
        let mut status = second.status.clone();
        tokio::spawn(async move {
            let _ = status.wait_for(|status| holds_all(status)).await;
            Instant::now()
        })
    };
    // The shards that change hands: all of them without sharding, else those the first instance holds.
    let moving: HashSet<u16> = first
        .status
        .borrow()
        .shards
        .iter()
        .map(|shard| shard.get())
        .collect();
    let stopped_at = Instant::now();
    first.stop_now(stop).await?;
    let stopping = stopped_at.elapsed();

    let load = writers.await.context("the writers panicked")??;
    let returned = std::mem::take(&mut *returned.lock().unwrap_or_else(PoisonError::into_inner));
    let positions = sequencer::sustained_positions(store, &returned, limit).await?;
    let took_over_at = tokio::time::timeout(limit, takeover)
        .await
        .context("the second instance did not take over")?
        .context("the takeover watcher panicked")?;
    let newest = positions.iter().copied().max().unwrap_or(0);
    let target = pges::core::position::Position::new(newest).context("a position")?;
    wait_instance(second, limit, move |status| status.position >= target)
        .await
        .context("waiting for the second instance to handle every event")?;

    let rows = sql::statement::handled::Query::fixed()
        .bind(sql::statement::handled::Params {})
        .fetch_all(store.pool())
        .await
        .context("reading bench_handled")?;
    let committed: HashSet<(i16, i64)> = rows
        .iter()
        .map(|row| (row.instance, row.position))
        .collect();
    let handled: HashSet<i64> = rows.iter().map(|row| row.position).collect();
    let duplicates = u64::try_from(rows.len() - handled.len())?;
    let mut missing = 0;
    for position in &positions {
        if !handled.contains(&i64::try_from(*position)?) {
            missing += 1;
        }
    }

    // An instance's delivery counts only if its row committed, and then its last attempt is the one that
    // did: a run_pg attempt rolled back by a crash or a retry came earlier.
    let mut delivered: HashMap<Uuid, Instant> = HashMap::new();
    let mut deliveries = Vec::new();
    let mut first_new = None;
    for instance in [first, second] {
        let records = instance
            .delivered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut last: HashMap<i64, Received> = HashMap::new();
        for record in records.iter() {
            if committed.contains(&(instance.number, record.position)) {
                last.insert(record.position, *record);
            }
        }
        for record in last.values() {
            let moved = shards.get() == 1 || moving.contains(&shard_of(record.stream_id, shards));
            if moved {
                deliveries.push(record.at);
            }
            delivered
                .entry(record.commit_id)
                .and_modify(|at| *at = (*at).min(record.at))
                .or_insert(record.at);
            if moved && instance.number == second.number && record.at >= stopped_at {
                first_new = Some(first_new.map_or(record.at, |at: Instant| at.min(record.at)));
            }
        }
    }
    deliveries.sort();

    let mut lag = measure::Latency::new()?;
    let mut lag_after_stop = measure::Latency::new()?;
    for (commit_id, returned_at) in &returned {
        let Some(delivered_at) = delivered.get(commit_id) else {
            continue;
        };
        let event_lag = delivered_at.saturating_duration_since(*returned_at);
        lag.record(event_lag);
        if *returned_at >= stopped_at {
            lag_after_stop.record(event_lag);
        }
    }

    Ok(Measured {
        target: Target::Subscription,
        variant: serde_json::Value::Null,
        load,
        stopping,
        takeover: took_over_at.saturating_duration_since(stopped_at),
        first_new: first_new.map(|at| at.saturating_duration_since(stopped_at)),
        gap: Some(longest_gap(&deliveries)),
        lag,
        lag_after_stop,
        missing: Some(missing),
        duplicates: Some(duplicates),
        recovering: first.recovering() + second.recovering(),
    })
}

/// Whether an instance holds the whole subscription: the lease, or every shard.
fn holds_all(shards: subscription::Shards) -> impl Fn(&subscription::Status) -> bool + Copy + Send {
    let all = usize::from(shards.get());
    move |status| match all {
        1 => matches!(status.state, subscription::State::Running),
        _ => status.shards.len() == all,
    }
}

/// The writers' pool and store; the store has the outbox for the outbox source.
async fn open_writers(
    scratch: &database::Scratch,
    args: &Args,
    source: sequencer::Source,
) -> Result<(PgPool, store::Store)> {
    let outbox = match source {
        sequencer::Source::Logical => store::Outbox::Disabled,
        sequencer::Source::Outbox => store::Outbox::Enabled,
    };
    let pool = scratch
        .pool_with(
            append_bench::connections(args.concurrency).max(4),
            args.synchronous_commit,
        )
        .await?;
    let store =
        database::open_store(pool.clone(), pges::core::store_name!("bench"), outbox).await?;

    Ok((pool, store))
}

/// Starts the writers for `--before` plus `--after`; each append's commit id and return go to `returned`.
fn spawn_writers(
    store: &store::Store,
    returned: &Arc<Mutex<Vec<(Uuid, Instant)>>>,
    args: &Args,
) -> JoinHandle<Result<measure::Load>> {
    let streams: Arc<[stream::StreamId]> = (0..args.streams.max(1))
        .map(|_| stream::StreamId::new_v7())
        .collect();
    let mut rng = event::Rng::new(11);
    let operation = sequencer::TimedAppend {
        store: store.clone(),
        streams,
        events: event::BenchEvent::batch(64, args.payload, &mut rng).into(),
        returned: returned.clone(),
    };
    let pacing = measure::Pacing::Every(Duration::from_secs_f64(
        args.concurrency.max(1) as f64 / args.rate.max(1) as f64,
    ));
    let duration = args.before + args.after;
    let concurrency = args.concurrency;

    tokio::spawn(measure::drive(operation, concurrency, duration, pacing, 13))
}

/// Whether a sequencer creates the logical source's slot before it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bootstrap {
    Slot,
    Existing,
}

/// A sequencer's run, on its own task.
type SequencerTask = JoinHandle<Result<(), Arc<seq::RunError>>>;

/// A sequencer on its own task and pool, as in a process of its own.
struct Running {
    watch: watch::Watch,
    task: Mutex<Option<SequencerTask>>,
    shutdown: Mutex<Option<oneshot::Sender<()>>>,
    pool: PgPool,
}

impl Running {
    async fn start(
        scratch: &database::Scratch,
        source: sequencer::Source,
        config: seq::SequencerConfig,
        bootstrap: Bootstrap,
    ) -> Result<Self> {
        let pool = scratch.pool(SEQUENCER_CONNECTIONS).await?;
        let source: Box<dyn source::DynSource> = match source {
            sequencer::Source::Logical => {
                let mut logical = logical::LogicalSource::new(
                    pool.clone(),
                    config::Config::from_url(scratch.url())?,
                    logical::LogicalConfig::default(),
                );
                if bootstrap == Bootstrap::Slot {
                    logical.bootstrap().await.context("creating the slot")?;
                }
                Box::new(logical)
            }
            sequencer::Source::Outbox => Box::new(outbox::OutboxSource::new(
                pool.clone(),
                outbox::OutboxConfig::default(),
            )),
        };
        let sequencer = seq::Sequencer::new(pool.clone(), source, config);
        let watch = sequencer.watch();
        let (shutdown, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(sequencer.run(async {
            let _ = stopped.await;
        }));

        Ok(Self {
            watch,
            task: Mutex::new(Some(task)),
            shutdown: Mutex::new(Some(shutdown)),
            pool,
        })
    }

    /// Stops the sequencer now, the way `stop` says; a sequencer already stopped is left as it is.
    async fn stop_now(&self, stop: Stop) -> Result<()> {
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(task) = task else {
            return Ok(());
        };

        match stop {
            Stop::Clean => {
                let shutdown = self
                    .shutdown
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if let Some(shutdown) = shutdown {
                    let _ = shutdown.send(());
                }
                let ended = task.await.context("a sequencer panicked")?;
                ended.map_err(|error| anyhow::anyhow!("a sequencer failed: {error}"))
            }
            Stop::Crash => {
                task.abort();
                let _ = task.await;
                self.pool.close().await;
                Ok(())
            }
        }
    }

    /// Stops the sequencer if it still runs, and closes its pool.
    async fn stop(self, stop: Stop) -> Result<()> {
        let stopped = self.stop_now(stop).await;
        self.pool.close().await;
        stopped
    }
}

/// Connections of each sequencer's pool: its batches, lease and source.
const SEQUENCER_CONNECTIONS: u32 = 8;

/// Connections of each subscription instance's pool: a batch, a lease renewal, and a `run` handler's
/// insert.
const INSTANCE_CONNECTIONS: u32 = 4;

/// An instance of the subscription on its own task and pool.
struct Instance {
    number: i16,
    status: channel::Receiver<subscription::Status>,
    delivered: Delivered,
    recovering: Arc<AtomicU64>,
    task: Mutex<Option<JoinHandle<Result<(), subscription::SubscribeError>>>>,
    shutdown: Mutex<Option<oneshot::Sender<()>>>,
    pool: PgPool,
}

/// What an instance's handler received, in memory, with when.
type Delivered = Arc<Mutex<Vec<Received>>>;

/// One event a handler received.
#[derive(Debug, Clone, Copy)]
struct Received {
    commit_id: Uuid,
    stream_id: Uuid,
    position: i64,
    at: Instant,
}

impl Instance {
    async fn start(
        scratch: &database::Scratch,
        store: &store::Store,
        watch: &watch::Watch,
        number: i16,
        shards: subscription::Shards,
        delivery: Delivery,
        args: &Args,
    ) -> Result<Self> {
        let pool = scratch.pool(INSTANCE_CONNECTIONS).await?;
        let instance_store = store::Store::open(
            pool.clone(),
            store::StoreConfig::new(pges::core::store_name!("bench")),
        )
        .await
        .context("opening an instance's store")?;
        let name = subscription::SubscriptionName::parse("bench.failover")
            .context("the subscription name")?;
        let builder = instance_store
            .subscription(name)
            .start(subscription::Start::Beginning)
            .category::<event::BenchEvent>()
            .sharded(shards)
            .lease(args.subscription_lease)
            .acquire_interval(args.acquire_interval)
            .waker(waker::inproc::InprocWaker::new(
                watch.high_water(store.store_id()),
            ));
        let delivered: Delivered = Arc::new(Mutex::new(Vec::new()));
        let recorder = Recorder {
            number,
            delivered: delivered.clone(),
            record: sql::statement::record_handled::Query::fixed(),
        };
        let subscription = match delivery {
            Delivery::RunPg => builder.run_pg(recorder),
            Delivery::Run => builder.run(External {
                recorder,
                pool: pool.clone(),
            }),
        };
        let status = subscription.status();
        let recovering = Arc::new(AtomicU64::new(0));
        count_recovering(subscription.status(), recovering.clone());
        let (shutdown, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(subscription.run_until(async {
            let _ = stopped.await;
        }));

        Ok(Self {
            number,
            status,
            delivered,
            recovering,
            task: Mutex::new(Some(task)),
            shutdown: Mutex::new(Some(shutdown)),
            pool,
        })
    }

    fn recovering(&self) -> u64 {
        self.recovering.load(Ordering::Relaxed)
    }

    /// Stops the instance now, the way `stop` says; an instance already stopped is left as it is.
    async fn stop_now(&self, stop: Stop) -> Result<()> {
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(task) = task else {
            return Ok(());
        };

        match stop {
            Stop::Clean => {
                let shutdown = self
                    .shutdown
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if let Some(shutdown) = shutdown {
                    let _ = shutdown.send(());
                }
                task.await
                    .context("a subscription panicked")?
                    .context("a subscription failed")
            }
            Stop::Crash => {
                task.abort();
                let _ = task.await;
                self.pool.close().await;
                Ok(())
            }
        }
    }

    /// Stops the instance if it still runs, and closes its pool.
    async fn stop(self, stop: Stop) -> Result<()> {
        let stopped = self.stop_now(stop).await;
        self.pool.close().await;
        stopped
    }
}

/// Writes a row per event to `bench_handled` and keeps when it saw each.
struct Recorder {
    number: i16,
    delivered: Delivered,
    record: pges::postgres::sql::typed::Rendered<sql::statement::record_handled::Query>,
}

impl Recorder {
    async fn record<'c>(
        &self,
        executor: impl sqlx::PgExecutor<'c>,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        let mut positions = Vec::new();
        let mut seen = Vec::new();
        for recorded in batch.iter() {
            let batch::RawRecorded::Event(event) = recorded else {
                continue;
            };
            let position = event.position.to_i64();
            positions.push(position);
            seen.push((
                event.commit_id.as_uuid(),
                event.stream_id.as_uuid(),
                position,
            ));
        }
        self.record
            .bind(sql::statement::record_handled::Params {
                positions: &positions,
                instance: self.number,
            })
            .execute(executor)
            .await?;
        // After the row is written: a run_pg batch still commits after this, a run batch already has.
        let at = Instant::now();
        self.delivered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(
                seen.into_iter()
                    .map(|(commit_id, stream_id, position)| Received {
                        commit_id,
                        stream_id,
                        position,
                        at,
                    }),
            );

        Ok(())
    }
}

impl handler::PgHandler for Recorder {
    async fn handle(
        &mut self,
        tx: &mut sqlx::PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        self.record(&mut *tx, batch).await
    }
}

/// A `run` handler: its rows commit on their own, before the checkpoint.
struct External {
    recorder: Recorder,
    pool: PgPool,
}

impl handler::Handler for External {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        self.recorder.record(&self.pool, batch).await
    }
}

/// Counts `Recovering` states of one instance in the background.
fn count_recovering(mut status: channel::Receiver<subscription::Status>, count: Arc<AtomicU64>) {
    tokio::spawn(async move {
        while status.changed().await.is_ok() {
            let recovering = matches!(
                status.borrow_and_update().state,
                subscription::State::Recovering(_)
            );
            if recovering {
                count.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
}

/// Waits until `instance`'s status satisfies `ready`; fails if it stops first or after `limit`.
async fn wait_instance(
    instance: &Instance,
    limit: Duration,
    ready: impl Fn(&subscription::Status) -> bool,
) -> Result<()> {
    let mut status = instance.status.clone();
    let waited = tokio::time::timeout(
        limit,
        status.wait_for(|status| {
            ready(status) || matches!(status.state, subscription::State::Stopped)
        }),
    )
    .await;
    // `wait_for` hands out a read lock on the channel; it is released here, before the next await.
    let state = match waited {
        Ok(Ok(status)) => status.state.clone(),
        Ok(Err(_)) => bail!("instance {} is gone", instance.number),
        Err(_) => bail!(
            "instance {} was not ready within {limit:?}",
            instance.number
        ),
    };

    match state {
        subscription::State::Stopped => bail!("instance {} stopped", instance.number),
        _ => Ok(()),
    }
}

/// Waits until a sequencer's status satisfies `ready`; fails after `limit`.
async fn wait_status(
    watch: &watch::Watch,
    limit: Duration,
    ready: impl Fn(&seq::Status) -> bool,
) -> Result<()> {
    let mut status = watch.status();
    let waited = tokio::time::timeout(limit, status.wait_for(|status| ready(status)))
        .await
        // `wait_for` hands out a read lock on the channel; release it before the next await.
        .map(|waited| waited.map(|_| ()));

    match waited {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => bail!("the sequencer is gone"),
        Err(_) => bail!("the sequencer was not ready within {limit:?}"),
    }
}

/// The store's newest log position.
async fn newest_position(store: &store::Store) -> Result<u64> {
    let newest = sql::statement::newest_position::Query::render(
        &template::Values::new().store(pges::postgres::sql::store_name(store)),
    )
    .bind(sql::statement::newest_position::Params {})
    .fetch_one(store.pool())
    .await
    .context("reading the newest log position")?
    .last_position;

    u64::try_from(newest).context("a negative log position")
}

/// When `timeline` first reached `position`, if it did.
fn first_at(timeline: &[(Instant, u64)], position: u64) -> Option<Instant> {
    let index = timeline.partition_point(|(_, high_water)| *high_water < position);

    timeline.get(index).map(|(at, _)| *at)
}

/// The shard of a stream, as pges-subscribe assigns it: the first 8 bytes of the SHA-256 of the id's 16
/// bytes, big-endian, without the sign bit, modulo the number of shards.
fn shard_of(stream_id: Uuid, shards: subscription::Shards) -> u16 {
    use sha2::Digest as _;

    let digest = sha2::Sha256::digest(stream_id.as_bytes());
    let mut first = [0_u8; 8];
    first.copy_from_slice(&digest[..8]);
    let hash = u64::from_be_bytes(first) & (i64::MAX as u64);

    u16::try_from(hash % u64::from(shards.get())).unwrap_or(0)
}

/// The longest time between two consecutive instants of `sorted`.
fn longest_gap(sorted: &[Instant]) -> Duration {
    sorted
        .windows(2)
        .map(|pair| pair[1].saturating_duration_since(pair[0]))
        .max()
        .unwrap_or_default()
}

fn name<T: ValueEnum>(value: T) -> String {
    value
        .to_possible_value()
        .map_or_else(String::new, |value| value.get_name().to_owned())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{first_at, longest_gap};

    #[test]
    fn first_at_finds_the_first_mark_at_or_past_a_position() {
        let start = Instant::now();
        let timeline = [
            (start, 3),
            (start + Duration::from_millis(5), 7),
            (start + Duration::from_millis(9), 12),
        ];

        assert_eq!(first_at(&timeline, 1), Some(start));
        assert_eq!(
            first_at(&timeline, 7),
            Some(start + Duration::from_millis(5))
        );
        assert_eq!(
            first_at(&timeline, 8),
            Some(start + Duration::from_millis(9))
        );
        assert_eq!(first_at(&timeline, 13), None);
    }

    #[test]
    fn the_longest_gap_is_between_neighbours() {
        let start = Instant::now();
        let sorted = [
            start,
            start + Duration::from_millis(2),
            start + Duration::from_millis(30),
            start + Duration::from_millis(31),
        ];

        assert_eq!(longest_gap(&sorted), Duration::from_millis(28));
        assert_eq!(longest_gap(&sorted[..1]), Duration::ZERO);
    }
}

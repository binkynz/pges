//! Exactly-once projections: how fast a `run_pg` subscription drains a backlog, and how long after an
//! append returns its event is in the read model, committed with the subscription's checkpoint.
//!
//! In one scratch database, a sequencer with the logical source runs throughout. `--events` single-event
//! commits to `--streams` streams are appended and sequenced first. The handler upserts the event's stream
//! row of a read-model table, one statement per event, in the batch's transaction.
//!
//! - Drain: for each `--batch-sizes`, a new subscription reads the backlog from the beginning into an empty
//!   read model; its rate is events over the time from when it starts reading, its lease taken, until its
//!   checkpoint reaches the backlog's last position.
//!   With `--shards` above 1, a sharded subscription with that many shards and as many instances drains it
//!   again, the instances trying to take shards every 50 ms; it is done when the read model holds every
//!   event, and its time includes the instances sharing out the shards.
//! - Lag: a subscription of batch size `--lag-batch-size` starts at the log's end. After `--warmup`, writers
//!   append single events at `--rate` events per second together, open loop, for `--duration`. An event's
//!   lag is from its append returning to the subscription reporting a checkpoint at or past its position,
//!   which it does once the batch's transaction committed. An event committed before its append returned
//!   counts as zero lag.
//!
//! Each run checks the read model holds every event it delivered exactly once.

use std::{
    collections::HashSet,
    num::NonZeroU32,
    sync::{
        Arc, Mutex, PoisonError, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use sqlx::{Executor as _, PgConnection, PgPool};
use tokio::{sync::oneshot, time::Instant};
use uuid::Uuid;

use pges::core::{interval, position, stream, version};
use pges::postgres::{append, sql::typed, sql::typed::Query as _, store};
use pges::replication::config;
use pges::sequencer::{logical, sequencer, watch};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    waker,
};

use crate::{database, event, measure, report, sql, wake};

/// Options of `pges-bench run-pg`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// Events in the backlog the drains read; 0 skips the drains.
    #[arg(long, default_value_t = 100_000)]
    pub events: u64,
    /// Batch sizes of the drains, comma-separated: one drain per size.
    #[arg(long, value_delimiter = ',', default_value = "16,256,1024")]
    pub batch_sizes: Vec<u32>,
    /// Shards of a second, sharded drain at each batch size, run by as many instances; 1 skips it.
    #[arg(long, default_value_t = 1)]
    pub shards: u16,
    /// Batch size of the lag subscription.
    #[arg(long, default_value_t = 256)]
    pub lag_batch_size: u32,
    /// Events per second all writers aim for together in the lag run; 0 skips it.
    #[arg(long, default_value_t = 1000)]
    pub rate: u64,
    /// Concurrent writers in the lag run.
    #[arg(long, default_value_t = 16)]
    pub concurrency: usize,
    /// How long the writers append in the lag run.
    #[arg(long, default_value = "10s", value_parser = crate::parse_duration)]
    pub duration: Duration,
    /// How long the writers append unmeasured first, once the lag subscription runs.
    #[arg(long, default_value = "2s", value_parser = crate::parse_duration)]
    pub warmup: Duration,
    /// Streams the appends spread over.
    #[arg(long, default_value_t = 10_000)]
    pub streams: usize,
    /// Bytes of payload per event.
    #[arg(long, default_value_t = 100)]
    pub payload: usize,
    /// How long to wait for sequencing, a drain or the lag subscription before giving up.
    #[arg(long, default_value = "300s", value_parser = crate::parse_duration)]
    pub limit: Duration,
}

/// Runs the drains, then the lag run.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    ensure!(args.streams > 0, "--streams must be at least 1");
    subscription::Shards::new(args.shards).context("--shards must be between 1 and 1024")?;

    let mut report = report::Report::new(
        "run-pg",
        &[
            "what",
            "batch",
            "events",
            "events/s",
            "lag p50 ms",
            "lag p99 ms",
            "lag p99.9 ms",
            "lag max ms",
            "recovering",
        ],
    );
    let scratch = server.scratch().await?;
    let result = measure_all(&scratch, args, &mut report).await;
    scratch.cleanup().await?;
    result?;

    Ok(report)
}

/// The pools, the store and the running sequencer every measurement shares.
struct Setup {
    store: store::Store,
    subscriber_store: store::Store,
    watch: watch::Watch,
}

async fn measure_all(
    scratch: &database::Scratch,
    args: &Args,
    report: &mut report::Report,
) -> Result<()> {
    let writer_pool = scratch
        .pool(u32::try_from(args.concurrency)?.max(8) + 1)
        .await?;
    let store = database::open_store(
        writer_pool.clone(),
        pges::core::store_name!("bench"),
        store::Outbox::Disabled,
    )
    .await?;
    writer_pool
        .execute(sql::statement::CREATE_PROJECTION.sql())
        .await?;
    // Each instance's batch holds a connection for its transaction; the spare ones serve leases and reads.
    let subscriber_pool = scratch
        .pool(u32::from(args.shards) + SPARE_CONNECTIONS)
        .await?;
    let subscriber_store = store::Store::open(
        subscriber_pool.clone(),
        store::StoreConfig::new(pges::core::store_name!("bench")),
    )
    .await
    .context("opening the subscribers' store")?;

    let sequencer_pool = scratch.pool(SEQUENCER_CONNECTIONS).await?;
    let mut source = logical::LogicalSource::new(
        sequencer_pool.clone(),
        config::Config::from_url(scratch.url())?,
        logical::LogicalConfig::default(),
    );
    source.bootstrap().await.context("creating the slot")?;
    let sequencer = sequencer::Sequencer::new(
        sequencer_pool.clone(),
        source,
        sequencer::SequencerConfig::default(),
    );
    let watch = sequencer.watch();
    let (stop, stopped) = oneshot::channel::<()>();
    let sequencing = tokio::spawn(sequencer.run(async { stopped.await.unwrap_or_default() }));

    let setup = Setup {
        store,
        subscriber_store,
        watch,
    };
    let measured = measure_with(&setup, args, report).await;

    let _ = stop.send(());
    let ended = sequencing.await;
    subscriber_pool.close().await;
    sequencer_pool.close().await;
    writer_pool.close().await;
    measured?;
    ended.context("the sequencer panicked")??;

    Ok(())
}

async fn measure_with(setup: &Setup, args: &Args, report: &mut report::Report) -> Result<()> {
    let streams: Arc<[stream::StreamId]> = (0..args.streams)
        .map(|_| stream::StreamId::new_v7())
        .collect();
    let events: Arc<[event::BenchEvent]> =
        event::BenchEvent::batch(64, args.payload, &mut event::Rng::new(15)).into();

    if args.events > 0 {
        append_backlog(&setup.store, &streams, &events, args.events).await?;
        let mut high_water = setup.watch.high_water(setup.store.store_id());
        tokio::time::timeout(
            args.limit,
            high_water.wait_for(|high_water| high_water.store().get() >= args.events),
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "the log did not reach {} within {:?}",
                args.events,
                args.limit
            )
        })?
        .context("the sequencer is gone")?;
        // As autovacuum would, so no analyze of the backlog starts during a drain.
        setup
            .store
            .pool()
            .execute(sql::statement::VACUUM_ANALYZE.sql())
            .await?;

        for batch_size in &args.batch_sizes {
            let drained = drain(setup, *batch_size, args).await?;
            push_drain(report, "drain", *batch_size, 1, &drained, args);
            if args.shards > 1 {
                let drained = drain_sharded(setup, *batch_size, args).await?;
                push_drain(
                    report,
                    "drain sharded",
                    *batch_size,
                    args.shards,
                    &drained,
                    args,
                );
            }
        }
    }

    if args.rate > 0 {
        let measured = lag(setup, &streams, &events, args).await?;
        let lag = measured.lag.summary();
        report.push(
            json!({
                "bench": "run-pg",
                "what": "lag",
                "batch_size": args.lag_batch_size,
                "target_rate": args.rate,
                "concurrency": args.concurrency,
                "streams": args.streams,
                "payload_bytes": args.payload,
                "seconds": measured.load.elapsed.as_secs_f64(),
                "events": measured.load.events,
                "appended_events_per_s": measured.load.events_per_second(),
                "append_latency": measured.load.latency.summary().json(),
                "lag": lag.json(),
                "committed_before_return": measured.early,
                "projected": measured.projected,
                "recovering": measured.recovering,
                "errors": measured.load.errors,
                "first_error": measured.load.first_error,
            }),
            vec![
                "lag".into(),
                args.lag_batch_size.to_string(),
                measured.load.events.to_string(),
                report::rate(measured.load.events_per_second()),
                report::ms(lag.p50),
                report::ms(lag.p99),
                report::ms(lag.p999),
                report::ms(lag.max),
                measured.recovering.to_string(),
            ],
        );
    }

    Ok(())
}

/// Connections the subscriber pool keeps beyond one per instance, for leases, reads and the read-model
/// checks.
const SPARE_CONNECTIONS: u32 = 4;

/// The sequencer's pool, as in the other benchmarks that run one.
const SEQUENCER_CONNECTIONS: u32 = 8;

/// How often a sharded drain checks the read model once the handlers have seen every event. Short, so the
/// check adds little to the drain's time; it runs only for the last commits.
const PROJECTED_POLL: Duration = Duration::from_millis(5);

/// How often a sharded drain's instances try to take shards. The default, a second, would leave most shards
/// with the first instance for the first seconds of a drain, so it would measure the rebalancing.
const SHARD_ACQUIRE_INTERVAL: interval::Interval = pges::core::interval!(50 ms);

/// What one drain measured.
struct Drained {
    events: u64,
    elapsed: Duration,
    recovering: u64,
}

fn push_drain(
    report: &mut report::Report,
    what: &str,
    batch_size: u32,
    shards: u16,
    drained: &Drained,
    args: &Args,
) {
    let rate = measure::per_second(drained.events, drained.elapsed);
    report.push(
        json!({
            "bench": "run-pg",
            "what": what,
            "batch_size": batch_size,
            "shards": shards,
            "events": drained.events,
            "payload_bytes": args.payload,
            "seconds": drained.elapsed.as_secs_f64(),
            "events_per_s": rate,
            "recovering": drained.recovering,
        }),
        vec![
            what.to_owned(),
            batch_size.to_string(),
            drained.events.to_string(),
            report::rate(rate),
            "-".into(),
            "-".into(),
            "-".into(),
            "-".into(),
            drained.recovering.to_string(),
        ],
    );
}

/// Drains the backlog with one subscription into an empty read model.
async fn drain(setup: &Setup, batch_size: u32, args: &Args) -> Result<Drained> {
    let pool = setup.subscriber_store.pool();
    pool.execute(sql::statement::TRUNCATE_PROJECTION.sql())
        .await?;
    let name = subscription::SubscriptionName::parse(format!("bench.drain-{batch_size}"))
        .context("a subscription name")?;
    let recovering = Arc::new(AtomicU64::new(0));

    let handle = setup
        .subscriber_store
        .subscription(name)
        .start(subscription::Start::Beginning)
        .batch_size(batch_size_of(batch_size)?)
        .category::<event::BenchEvent>()
        .waker(waker::inproc::InprocWaker::new(
            setup.watch.high_water(setup.store.store_id()),
        ))
        .run_pg(Projection::new(None))
        .spawn();
    wake::count_recovering(handle.status_changes(), recovering.clone());
    // The clock starts once the subscription holds its lease and is about to read its first batch.
    let reached = match wait_running(&handle, args.limit).await {
        Ok(()) => {
            let started = Instant::now();
            wake::every_subscription_reaches(std::slice::from_ref(&handle), args.events, args.limit)
                .await
                .map(|()| started.elapsed())
        }
        Err(error) => Err(error),
    };
    handle.shutdown().await?;
    let elapsed = reached?;

    let projected = projected(pool).await?;
    ensure!(
        projected == args.events,
        "the read model holds {projected} events, not {}",
        args.events
    );
    Ok(Drained {
        events: projected,
        elapsed,
        recovering: recovering.load(Ordering::Relaxed),
    })
}

/// Drains the backlog with `--shards` instances of one sharded subscription into an empty read model.
async fn drain_sharded(setup: &Setup, batch_size: u32, args: &Args) -> Result<Drained> {
    let pool = setup.subscriber_store.pool();
    pool.execute(sql::statement::TRUNCATE_PROJECTION.sql())
        .await?;
    let name = subscription::SubscriptionName::parse(format!("bench.drain-sharded-{batch_size}"))
        .context("a subscription name")?;
    let shards = subscription::Shards::new(args.shards).context("--shards")?;
    let handled = Arc::new(AtomicU64::new(0));
    let recovering = Arc::new(AtomicU64::new(0));

    let started = Instant::now();
    let mut handles = Vec::with_capacity(usize::from(args.shards));
    for _ in 0..args.shards {
        let handle = setup
            .subscriber_store
            .subscription(name.clone())
            .start(subscription::Start::Beginning)
            .batch_size(batch_size_of(batch_size)?)
            .sharded(shards)
            .acquire_interval(SHARD_ACQUIRE_INTERVAL)
            .category::<event::BenchEvent>()
            .waker(waker::inproc::InprocWaker::new(
                setup.watch.high_water(setup.store.store_id()),
            ))
            .run_pg(Projection::new(Some(handled.clone())))
            .spawn();
        wake::count_recovering(handle.status_changes(), recovering.clone());
        handles.push(handle);
    }
    let done = every_event_projected(pool, &handled, args.events, args.limit).await;
    let elapsed = started.elapsed();
    for handle in handles {
        handle.shutdown().await?;
    }
    done?;

    let projected = projected(pool).await?;
    ensure!(
        projected == args.events,
        "the read model holds {projected} events, not {}",
        args.events
    );
    Ok(Drained {
        events: projected,
        elapsed,
        recovering: recovering.load(Ordering::Relaxed),
    })
}

/// Waits until the handlers have seen `events` events, then until the read model holds them all.
async fn every_event_projected(
    pool: &PgPool,
    handled: &AtomicU64,
    events: u64,
    limit: Duration,
) -> Result<()> {
    let deadline = Instant::now() + limit;
    while handled.load(Ordering::Relaxed) < events {
        if Instant::now() >= deadline {
            bail!("the handlers saw fewer than {events} events within {limit:?}");
        }
        tokio::time::sleep(PROJECTED_POLL).await;
    }
    while projected(pool).await? < events {
        if Instant::now() >= deadline {
            bail!("the read model did not reach {events} events within {limit:?}");
        }
        tokio::time::sleep(PROJECTED_POLL).await;
    }

    Ok(())
}

/// What the lag run measured.
struct Lagged {
    load: measure::Load,
    lag: measure::Latency,
    early: u64,
    projected: u64,
    recovering: u64,
}

async fn lag(
    setup: &Setup,
    streams: &Arc<[stream::StreamId]>,
    events: &Arc<[event::BenchEvent]>,
    args: &Args,
) -> Result<Lagged> {
    let pool = setup.subscriber_store.pool();
    pool.execute(sql::statement::TRUNCATE_PROJECTION.sql())
        .await?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let checkpoints = Arc::new(Mutex::new(Vec::new()));
    let recovering = Arc::new(AtomicU64::new(0));
    let handle = setup
        .subscriber_store
        .subscription(pges::subscribe::subscription_name!("bench.lag"))
        .start(subscription::Start::Now)
        .batch_size(batch_size_of(args.lag_batch_size)?)
        .category::<event::BenchEvent>()
        .waker(waker::inproc::InprocWaker::new(
            setup.watch.high_water(setup.store.store_id()),
        ))
        .run_pg(Projection {
            upsert: sql::statement::upsert_projection::Query::fixed(),
            handled: None,
            seen: Some(seen.clone()),
        })
        .spawn();
    let recorder = record_checkpoints(
        handle.status_changes(),
        checkpoints.clone(),
        recovering.clone(),
    );
    let running = wait_running(&handle, args.limit).await;
    let measured = match running {
        Ok(()) => drive_writers(setup, &handle, streams, events, args).await,
        Err(error) => Err(error),
    };
    handle.shutdown().await?;
    // The recorder ends once the status sender is dropped, after storing the last checkpoint.
    recorder.await.context("the checkpoint recorder panicked")?;
    let (load, warmed, returned) = measured?;

    let (lag, early) = commit_lag(&seen, &checkpoints, &returned)?;

    let projected = projected(pool).await?;
    let appended = warmed + load.events;
    ensure!(
        projected == appended,
        "the read model holds {projected} events, not the {appended} appended"
    );
    ensure!(
        lag.count() == load.events,
        "{} of {} measured events were seen committed",
        lag.count(),
        load.events
    );
    Ok(Lagged {
        load,
        lag,
        early,
        projected,
        recovering: recovering.load(Ordering::Relaxed),
    })
}

/// The lag of every measured event the handler saw: from its append returning to the first checkpoint at or
/// past its position. Also how many were committed before their append returned.
fn commit_lag(
    seen: &Seen,
    checkpoints: &Checkpoints,
    returned: &wake::Returned,
) -> Result<(measure::Latency, u64)> {
    let mut lag = measure::Latency::new()?;
    let mut early = 0;
    let returned = returned.read().unwrap_or_else(PoisonError::into_inner);
    let checkpoints = checkpoints.lock().unwrap_or_else(PoisonError::into_inner);
    // A batch the handler saw again, after a retry or a recovery, lists its events twice.
    let mut counted = HashSet::new();
    for (position, commit_id) in seen.lock().unwrap_or_else(PoisonError::into_inner).iter() {
        let Some(appended) = returned.get(commit_id) else {
            continue;
        };
        if !counted.insert(*commit_id) {
            continue;
        }
        let index = checkpoints.partition_point(|(checkpoint, _)| checkpoint < position);
        let Some((_, committed)) = checkpoints.get(index) else {
            bail!("no checkpoint reached position {position}");
        };
        if committed < appended {
            early += 1;
        }
        lag.record(committed.saturating_duration_since(*appended));
    }

    Ok((lag, early))
}

/// Each event the lag subscription's handler saw: its position and commit id.
type Seen = Arc<Mutex<Vec<(position::Position, Uuid)>>>;

/// When the lag subscription reported each checkpoint, in position order.
type Checkpoints = Arc<Mutex<Vec<(position::Position, Instant)>>>;

/// Runs the writers unmeasured for `--warmup`, then measured for `--duration`, and waits until the
/// subscription has checkpointed every measured event. Returns the measured load, the events the warm-up
/// appended, and when each measured append returned.
async fn drive_writers(
    setup: &Setup,
    handle: &subscription::SubscriptionHandle,
    streams: &Arc<[stream::StreamId]>,
    events: &Arc<[event::BenchEvent]>,
    args: &Args,
) -> Result<(measure::Load, u64, wake::Returned)> {
    let returned: wake::Returned = Arc::new(RwLock::new(Default::default()));
    let measuring = Arc::new(AtomicBool::new(false));
    let operation = wake::TimedAppend {
        store: setup.store.clone(),
        streams: streams.clone(),
        events: events.clone(),
        returned: returned.clone(),
        measuring: measuring.clone(),
    };
    let pacing = measure::Pacing::Every(Duration::from_secs_f64(
        args.concurrency.max(1) as f64 / args.rate as f64,
    ));

    let mut warmed = 0;
    if !args.warmup.is_zero() {
        let warm =
            measure::drive(operation.clone(), args.concurrency, args.warmup, pacing, 16).await?;
        warmed = warm.events;
    }
    measuring.store(true, Ordering::Relaxed);
    let load = measure::drive(operation, args.concurrency, args.duration, pacing, 17).await?;
    measuring.store(false, Ordering::Relaxed);

    let head = wake::head_after(setup.store.pool(), &returned, args.limit).await?;
    wake::every_subscription_reaches(std::slice::from_ref(handle), head, args.limit).await?;

    Ok((load, warmed, returned))
}

/// Waits until the subscription reads, so the warm-up does not include its start.
pub(crate) async fn wait_running(
    handle: &subscription::SubscriptionHandle,
    limit: Duration,
) -> Result<()> {
    let mut status = handle.status_changes();
    let waited = tokio::time::timeout(
        limit,
        status.wait_for(|status| {
            matches!(
                status.state,
                subscription::State::Running | subscription::State::Stopped
            )
        }),
    )
    .await;
    // `wait_for` hands out a read lock on the channel; it is released here, before the next await.
    let state = match waited {
        Ok(Ok(status)) => status.state.clone(),
        Ok(Err(_)) => bail!("the subscription is gone"),
        Err(_) => bail!("the subscription did not start within {limit:?}"),
    };
    if matches!(state, subscription::State::Stopped) {
        bail!("the subscription stopped");
    }

    Ok(())
}

/// Records, in the background, when the subscription reports each checkpoint: its status moves on only once
/// the batch's transaction committed. Also counts `Recovering` states.
fn record_checkpoints(
    mut status: tokio::sync::watch::Receiver<subscription::Status>,
    checkpoints: Checkpoints,
    recovering: Arc<AtomicU64>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last = status.borrow_and_update().position;
        while status.changed().await.is_ok() {
            let now = Instant::now();
            let (position, is_recovering) = {
                let status = status.borrow_and_update();
                (
                    status.position,
                    matches!(status.state, subscription::State::Recovering { .. }),
                )
            };
            if is_recovering {
                recovering.fetch_add(1, Ordering::Relaxed);
            }
            if position > last {
                last = position;
                checkpoints
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((position, now));
            }
        }
    })
}

/// Upserts each event's stream row of the read model, in the batch's transaction.
struct Projection {
    upsert: typed::Rendered<sql::statement::upsert_projection::Query>,
    /// Events handled, for a sharded drain to tell when it may be done; a batch that rolls back counts too.
    handled: Option<Arc<AtomicU64>>,
    /// Each event's position and commit id, for the lag run.
    seen: Option<Seen>,
}

impl Projection {
    fn new(handled: Option<Arc<AtomicU64>>) -> Self {
        Self {
            upsert: sql::statement::upsert_projection::Query::fixed(),
            handled,
            seen: None,
        }
    }
}

impl handler::PgHandler for Projection {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        let mut applied = Vec::new();
        for recorded in batch.iter() {
            let batch::RawRecorded::Event(event) = recorded else {
                continue;
            };
            self.upsert
                .bind(sql::statement::upsert_projection::Params {
                    stream_id: event.stream_id.as_uuid(),
                    last_position: event.position.to_i64(),
                })
                .execute(&mut *tx)
                .await?;
            applied.push((event.position, event.commit_id.as_uuid()));
        }

        if let Some(handled) = &self.handled {
            handled.fetch_add(applied.len() as u64, Ordering::Relaxed);
        }
        if let Some(seen) = &self.seen {
            seen.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(applied);
        }
        Ok(())
    }
}

/// Appends `events` single-event commits to `streams`, 100 per `append_many`, from 8 writers.
async fn append_backlog(
    store: &store::Store,
    streams: &Arc<[stream::StreamId]>,
    payloads: &Arc<[event::BenchEvent]>,
    events: u64,
) -> Result<()> {
    /// Commits per `append_many`: large enough that the backlog is written in seconds.
    const PER_CALL: u64 = 100;
    /// Concurrent backlog writers.
    const WRITERS: u64 = 8;

    // Consecutive commits go to distinct streams, so a call names no stream twice.
    let per_call = PER_CALL.min(streams.len() as u64);
    let calls = events.div_ceil(per_call);
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let store = store.clone();
        let streams = streams.clone();
        let payloads = payloads.clone();
        tasks.spawn(async move {
            for call in (writer..calls).step_by(WRITERS as usize) {
                let first = call * per_call;
                let entries = (first..(first + per_call).min(events)).map(|n| {
                    let n = n as usize;
                    append::AppendEntry::new(
                        streams[n % streams.len()],
                        version::ExpectedVersion::Any,
                        std::slice::from_ref(&payloads[n % payloads.len()]),
                    )
                });
                store.append_many(entries).await?;
            }
            anyhow::Ok(())
        });
    }
    while let Some(written) = tasks.join_next().await {
        written??;
    }

    Ok(())
}

async fn projected(pool: &PgPool) -> Result<u64> {
    let events = sql::statement::projected::Query::fixed()
        .bind(sql::statement::projected::Params {})
        .fetch_one(pool)
        .await?
        .events;

    u64::try_from(events).context("a negative event count")
}

fn batch_size_of(batch_size: u32) -> Result<NonZeroU32> {
    NonZeroU32::new(batch_size).context("a batch size must not be 0")
}

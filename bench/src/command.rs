//! Commands: what `Store::handle` (load the aggregate, decide, append expecting the loaded version, and run
//! again on a version conflict) costs over a plain `append`, at each concurrency.
//!
//! For each concurrency and mode, in a scratch database of its own: `--streams` streams (one for `hot`) are
//! written with `--length` events each, in one commit per stream, so a load has events to replay. After
//! `--warmup`, workers run closed loop for `--duration`, each call one event:
//!
//! - `append`: `Store::append` to a random stream with `ExpectedVersion::Any`, the baseline;
//! - `distinct`: `Store::handle` on a random stream, which replays the stream to load it;
//! - `hot`: `Store::handle` with snapshots on one stream, so commands conflict and run again;
//! - `snapshots`: `Store::handle` with snapshots on a random stream, the aggregate saving one every
//!   [`SNAPSHOT_EVERY`] events.
//!
//! In the `hot` and `snapshots` modes every stream gets a snapshot before the warm-up, so no measured command
//! replays a whole stream. `hot` loads from snapshots so the stream it grows does not make each load slower as the run goes on; its
//! difference from `snapshots` at the same concurrency is the cost of the conflicts. An attempt is one call
//! of `decide`: a command that conflicts runs again, up to `--max-attempts` times, and fails when every
//! attempt conflicted (`exhausted`). Latency counts only the commands that succeeded, over every attempt.

use std::{
    convert::Infallible,
    num::{NonZeroU16, NonZeroU32},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::Executor as _;

use pges::core::{aggregate, stream, version};
use pges::postgres::{append, command, store};

use crate::{append as bench_append, database, event, measure, report, sql};

/// Options of `pges-bench command`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// Modes to run, comma-separated.
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "append,distinct,hot,snapshots"
    )]
    pub modes: Vec<Mode>,
    /// Concurrent workers, comma-separated: one measurement per level and mode.
    #[arg(long, value_delimiter = ',', default_value = "1,4,16,64")]
    pub concurrency: Vec<usize>,
    /// Streams the modes other than `hot` spread their calls over.
    #[arg(long, default_value_t = 1_000)]
    pub streams: usize,
    /// Events each stream holds before the run.
    #[arg(long, default_value_t = 200)]
    pub length: usize,
    /// Attempts per command, the first included.
    #[arg(long, default_value_t = 5)]
    pub max_attempts: u32,
    /// How long each (mode, concurrency) pair runs.
    #[arg(long, default_value = "5s", value_parser = crate::parse_duration)]
    pub duration: Duration,
    /// How long each pair runs unmeasured first.
    #[arg(long, default_value = "1s", value_parser = crate::parse_duration)]
    pub warmup: Duration,
    /// Bytes of payload per event.
    #[arg(long, default_value_t = 100)]
    pub payload: usize,
}

/// How each call writes its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Mode {
    /// `Store::append` with `ExpectedVersion::Any` to a random stream: the baseline.
    Append,
    /// `Store::handle` on a random stream, loading it by replay.
    Distinct,
    /// `Store::handle` with snapshots, all on one stream: commands conflict and run again.
    Hot,
    /// `Store::handle` with snapshots on a random stream.
    Snapshots,
}

/// Events an aggregate replays before the command's append also saves a snapshot of it. Half the default
/// `--length`: the first command on a stream saves one, and later loads replay at most 100 events.
pub const SNAPSHOT_EVERY: NonZeroU32 = match NonZeroU32::new(100) {
    Some(every) => every,
    None => NonZeroU32::MIN,
};

/// Runs every mode at every concurrency level.
pub async fn run(server: &database::Server, args: &Args) -> Result<report::Report> {
    ensure!(
        args.streams > 0 && args.length > 0,
        "--streams and --length must be at least 1"
    );
    let max_attempts =
        NonZeroU32::new(args.max_attempts).context("--max-attempts must not be 0")?;

    let mut report = report::Report::new(
        "command",
        &[
            "mode",
            "conc",
            "cmds/s",
            "vs append",
            "p50 ms",
            "p99 ms",
            "p99.9 ms",
            "attempts/cmd",
            "conflicts",
            "exhausted",
            "errors",
        ],
    );
    // `append` first at each level, so the other modes can be compared with it.
    let mut modes = args.modes.clone();
    modes.sort_by_key(|mode| *mode != Mode::Append);
    for concurrency in &args.concurrency {
        let mut append_rate = None;
        for mode in &modes {
            let scratch = server.scratch().await?;
            let result = measure_mode(&scratch, *mode, *concurrency, max_attempts, args).await;
            scratch.cleanup().await?;
            let measured = result?;

            let load = &measured.load;
            let rate = load.calls_per_second();
            if *mode == Mode::Append {
                append_rate = Some(rate);
            }
            let vs_append = append_rate
                .filter(|append| *append > 0.0)
                .map(|append| rate / append);
            let summary = load.latency.summary();
            let other_errors = load.errors.saturating_sub(measured.exhausted);
            let conflicts = measured.conflicts;
            let attempts_per_command = if measured.commands > 0 {
                measured.attempts as f64 / measured.commands as f64
            } else {
                0.0
            };
            let name = label(*mode);
            report.push(
                json!({
                    "bench": "command",
                    "mode": name,
                    "concurrency": concurrency,
                    "streams": streams_for(*mode, args),
                    "length": args.length,
                    "max_attempts": args.max_attempts,
                    "snapshot_every": SNAPSHOT_EVERY.get(),
                    "payload_bytes": args.payload,
                    "seconds": load.elapsed.as_secs_f64(),
                    "commands": load.calls,
                    "commands_per_s": rate,
                    "vs_append": vs_append,
                    "latency": summary.json(),
                    "attempts": measured.attempts,
                    "attempts_per_command": attempts_per_command,
                    "conflicts": conflicts,
                    "exhausted": measured.exhausted,
                    "errors": other_errors,
                    "first_error": load.first_error,
                }),
                {
                    let [p50, p99, p999] = report::latency_cells(&summary);
                    vec![
                        name,
                        concurrency.to_string(),
                        report::rate(rate),
                        vs_append.map_or_else(|| "-".into(), |ratio| format!("{ratio:.2}")),
                        p50,
                        p99,
                        p999,
                        format!("{attempts_per_command:.2}"),
                        conflicts.to_string(),
                        measured.exhausted.to_string(),
                        other_errors.to_string(),
                    ]
                },
            );
        }
    }

    Ok(report)
}

/// A stream's state: how many events it holds. Snapshots of it are a few bytes, so the snapshot modes
/// measure the store's snapshot path, not serialisation.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Tally {
    /// Events applied.
    pub events: u64,
}

impl aggregate::Aggregate for Tally {
    type Event = event::BenchEvent;

    fn apply(&mut self, _event: &event::BenchEvent) {
        self.events += 1;
    }
}

impl aggregate::Snapshotted for Tally {
    const SNAPSHOT_VERSION: NonZeroU16 = NonZeroU16::MIN;

    fn policy() -> aggregate::SnapshotPolicy {
        aggregate::SnapshotPolicy::EveryN(SNAPSHOT_EVERY)
    }
}

/// What one (mode, concurrency) pair measured.
struct Measured {
    load: measure::Load,
    /// Calls of `decide` over every command, or appends in the `append` mode.
    attempts: u64,
    /// Attempts that ended in a version conflict.
    conflicts: u64,
    /// Commands whose every attempt conflicted.
    exhausted: u64,
    /// Commands run, whatever their outcome.
    commands: u64,
}

/// What the commands did, counted across workers.
#[derive(Default)]
struct Counts {
    attempts: AtomicU64,
    conflicts: AtomicU64,
    exhausted: AtomicU64,
    commands: AtomicU64,
}

/// One call of a mode, run by every worker.
#[derive(Clone)]
struct CommandOperation {
    store: store::Store,
    mode: Mode,
    streams: Arc<[stream::StreamId]>,
    events: Arc<[event::BenchEvent]>,
    retry: command::RetryPolicy,
    counts: Arc<Counts>,
}

impl measure::Operation for CommandOperation {
    async fn call(&self, rng: &mut event::Rng) -> Result<u64> {
        let stream = match self.mode {
            Mode::Hot => self.streams[0],
            Mode::Append | Mode::Distinct | Mode::Snapshots => {
                self.streams[rng.below(self.streams.len())]
            }
        };
        let event = &self.events[rng.below(self.events.len())];

        self.counts.commands.fetch_add(1, Ordering::Relaxed);
        if self.mode == Mode::Append {
            self.counts.attempts.fetch_add(1, Ordering::Relaxed);
            self.store
                .append(
                    stream,
                    version::ExpectedVersion::Any,
                    std::slice::from_ref(event),
                )
                .await?;
            return Ok(1);
        }

        let mut attempts = 0_u64;
        let decide = |_: &Tally| {
            attempts += 1;
            Ok::<_, Infallible>(vec![event.clone()])
        };
        let command = self.store.handle(stream, decide).retry(self.retry);
        let handled = match self.mode {
            Mode::Distinct => command.await,
            Mode::Append | Mode::Hot | Mode::Snapshots => command.snapshots().await,
        };
        self.counts.attempts.fetch_add(attempts, Ordering::Relaxed);

        // Every attempt but the last conflicted; the last conflicted too when the command was exhausted.
        // A command that failed otherwise, in its load or its append, ended without a conflict.
        let conflicts = match handled {
            Err(command::HandleError::Conflict { .. }) => attempts,
            _ => attempts.saturating_sub(1),
        };
        self.counts
            .conflicts
            .fetch_add(conflicts, Ordering::Relaxed);
        match handled {
            Ok(_) => Ok(1),
            Err(command::HandleError::Conflict { attempts, .. }) => {
                self.counts.exhausted.fetch_add(1, Ordering::Relaxed);
                bail!("every one of {attempts} attempts conflicted")
            }
            Err(error) => Err(error.into()),
        }
    }
}

async fn measure_mode(
    scratch: &database::Scratch,
    mode: Mode,
    concurrency: usize,
    max_attempts: NonZeroU32,
    args: &Args,
) -> Result<Measured> {
    let pool = scratch.pool(bench_append::connections(concurrency)).await?;
    let measured = measure_on(&pool, mode, concurrency, max_attempts, args).await;
    pool.close().await;

    measured
}

async fn measure_on(
    pool: &sqlx::PgPool,
    mode: Mode,
    concurrency: usize,
    max_attempts: NonZeroU32,
    args: &Args,
) -> Result<Measured> {
    let store = database::open_store(
        pool.clone(),
        pges::core::store_name!("bench"),
        store::Outbox::Disabled,
    )
    .await?;
    let streams: Arc<[stream::StreamId]> = (0..streams_for(mode, args))
        .map(|_| stream::StreamId::new_v7())
        .collect();
    prefill(&store, &streams, args).await?;
    if matches!(mode, Mode::Hot | Mode::Snapshots) {
        snapshot(&store, &streams).await?;
    }
    // As autovacuum would, so no analyze of the prefill starts during the measurement.
    pool.execute(sql::statement::ANALYZE.sql()).await?;

    let events: Arc<[event::BenchEvent]> =
        event::BenchEvent::batch(64, args.payload, &mut event::Rng::new(13)).into();
    let operation = |counts: Arc<Counts>| CommandOperation {
        store: store.clone(),
        mode,
        streams: streams.clone(),
        events: events.clone(),
        retry: command::RetryPolicy::new(max_attempts),
        counts,
    };
    // Commands on the hot stream are exhausted in the warm-up too; only failures of other kinds stop it.
    if !args.warmup.is_zero() {
        let counts = Arc::new(Counts::default());
        let warm = measure::drive(
            operation(counts.clone()),
            concurrency,
            args.warmup,
            measure::Pacing::Closed,
            u64::MAX / 2,
        )
        .await?;
        if warm.errors > counts.exhausted.load(Ordering::Relaxed) {
            bail!(
                "warming up: {}",
                warm.first_error.unwrap_or_else(|| "an error".into())
            );
        }
    }

    let counts = Arc::new(Counts::default());
    let load = measure::drive(
        operation(counts.clone()),
        concurrency,
        args.duration,
        measure::Pacing::Closed,
        12,
    )
    .await?;

    Ok(Measured {
        load,
        attempts: counts.attempts.load(Ordering::Relaxed),
        conflicts: counts.conflicts.load(Ordering::Relaxed),
        exhausted: counts.exhausted.load(Ordering::Relaxed),
        commands: counts.commands.load(Ordering::Relaxed),
    })
}

/// Writes `--length` events to each stream, one commit per stream, from a few writers.
async fn prefill(
    store: &store::Store,
    streams: &Arc<[stream::StreamId]>,
    args: &Args,
) -> Result<()> {
    /// Streams per `append_many`: with the default `--length` of 200, 10,000 events per call.
    const STREAMS_PER_CALL: usize = 50;
    /// Concurrent prefill writers, enough to keep the server busy without queueing on the pool.
    const WRITERS: usize = 4;

    let events: Arc<[event::BenchEvent]> =
        event::BenchEvent::batch(args.length, args.payload, &mut event::Rng::new(14)).into();
    let calls = streams.len().div_ceil(STREAMS_PER_CALL);
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let store = store.clone();
        let streams = streams.clone();
        let events = events.clone();
        tasks.spawn(async move {
            for call in (writer..calls).step_by(WRITERS) {
                let ids = &streams
                    [call * STREAMS_PER_CALL..((call + 1) * STREAMS_PER_CALL).min(streams.len())];
                let entries = ids.iter().map(|id| {
                    append::AppendEntry::new(*id, version::ExpectedVersion::NoStream, &events[..])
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

/// Saves a snapshot of every stream, so the measured commands load from one as they would in a store that
/// runs, not by replaying the whole prefill on their first command. Runs one command per stream, which
/// appends one event and saves the snapshot as `SNAPSHOT_EVERY` asks.
async fn snapshot(store: &store::Store, streams: &Arc<[stream::StreamId]>) -> Result<()> {
    let event = event::BenchEvent::sized(1, &mut event::Rng::new(15));
    for stream in streams.iter() {
        store
            .handle(*stream, |_: &Tally| {
                Ok::<_, Infallible>(vec![event.clone()])
            })
            .snapshots()
            .await?;
    }

    Ok(())
}

fn streams_for(mode: Mode, args: &Args) -> usize {
    match mode {
        Mode::Hot => 1,
        Mode::Append | Mode::Distinct | Mode::Snapshots => args.streams,
    }
}

fn label(mode: Mode) -> String {
    mode.to_possible_value()
        .map_or_else(|| format!("{mode:?}"), |value| value.get_name().to_owned())
}

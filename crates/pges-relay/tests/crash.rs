//! Crashes and retries do not break a stream's order: with a sink that fails part-way through batches and
//! a subscription killed twice, a consumer that dedupes still applies every stream's events once, in order.
//!
//! A seed fixes the failure schedule and the crash points. The test prints it; replay a run with
//! `PGES_RELAY_CRASH_SEED=<seed>`.

#![cfg(feature = "nats")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    collections::BTreeMap,
    num::NonZeroU32,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context as _, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use common::nats;
use pges_core::{event, interval, stream, version};
use pges_postgres::{admin, store};
use pges_relay::{consume, dedupe, map, message, relay, sink};
use pges_sequencer::{outbox, sequencer};
use pges_subscribe::{
    subscription::{self, StoreExt as _},
    subscription_name,
    waker::recheck,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.noted")]
    Noted { n: u32 },
}

const STORE: pges_core::store::StoreName = pges_core::store_name!("es");
const STREAMS: usize = 20;
const EVENTS: u32 = 50;
const TOTAL: usize = STREAMS * EVENTS as usize;
/// How many times the relay crashes, part-way through a batch.
const KILLS: usize = 2;
/// How long the consumer may take to apply every event.
const DEADLINE: Duration = Duration::from_secs(60);
/// Commits per batch: small, so the run has many batches to fail and crash in.
const BATCH_SIZE: NonZeroU32 = NonZeroU32::new(16).unwrap();
/// Above the duplicate window, so the server stores a retried batch's repeats.
const RETRY_BACKOFF: interval::Interval = pges_core::interval!(200 ms);
/// The seed of the failure schedule when `PGES_RELAY_CRASH_SEED` does not give one: the prefix lengths a
/// failing publish lets through, and the acknowledged-message counts the relay crashes at.
const DEFAULT_SEED: u64 = 0x5eed_0007;
/// JetStream's shortest duplicate window.
const DUPLICATE_WINDOW: Duration = Duration::from_millis(100);
/// A short lease, so a restart takes over from a killed instance quickly.
const LEASE: interval::Interval = pges_core::interval!(2 s);

/// SplitMix64: a small seeded generator, so the failure schedule repeats from run to run.
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// The failure schedule, shared by every instance of the relay so it carries on across restarts.
struct Schedule {
    publishes: u64,
    rng: SplitMix,
    failures: u64,
    /// Messages acknowledged so far, repeats included.
    acked: usize,
    /// The `acked` counts still to crash at, in order.
    kills: Vec<usize>,
    /// Told when an instance crashed: the test then aborts its task.
    crashed: mpsc::UnboundedSender<()>,
}

/// What a publish does.
enum Plan {
    /// Publish everything.
    All,
    /// Publish this many, then fail Transient.
    Fail(usize),
    /// Publish this many, then hang until the task is aborted: a crash part-way through the batch.
    Crash(usize),
}

/// Wraps a sink: every third publish passes a random prefix of its batch to the inner sink, then fails
/// Transient. When the acknowledged messages reach the next kill count, it stops part-way through the
/// batch and hangs until the test aborts the instance. Like any sink it stays gapless: what it lets through
/// is a prefix, never a message after a skipped one.
struct Flaky<S> {
    inner: S,
    schedule: Arc<Mutex<Schedule>>,
}

impl<S: sink::Sink> sink::Sink for Flaky<S> {
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::SinkError> {
        let plan = {
            let mut schedule = self.schedule.lock().unwrap();
            schedule.publishes += 1;
            let kill = schedule.kills.first().copied();
            match kill {
                Some(at) if schedule.acked + messages.len() >= at => {
                    schedule.kills.remove(0);
                    // Never the whole batch: the crash lands part-way through it.
                    let n = at.saturating_sub(schedule.acked);
                    Plan::Crash(n.min(messages.len().saturating_sub(1)))
                }
                _ if schedule.publishes.is_multiple_of(3) => {
                    schedule.failures += 1;
                    // 0..=len: nothing, part of the batch, or all of it acknowledged and still failed.
                    Plan::Fail((schedule.rng.next() % (messages.len() as u64 + 1)) as usize)
                }
                _ => Plan::All,
            }
        };
        let sent = match plan {
            Plan::All => messages.len(),
            Plan::Fail(n) | Plan::Crash(n) => n,
        };
        if sent > 0 {
            self.inner.publish(&messages[..sent]).await?;
            self.schedule.lock().unwrap().acked += sent;
        }
        match plan {
            Plan::All => Ok(()),
            Plan::Fail(_) => Err(sink::SinkError::Transient("injected failure".into())),
            Plan::Crash(_) => {
                let _ = self.schedule.lock().unwrap().crashed.send(());
                std::future::pending().await
            }
        }
    }
}

/// A relay instance on a task and a pool of its own. Aborting the task is a crash: the run is dropped
/// wherever it is and the lease stays until it lapses; closing the pool then drops its connections, as a
/// dead process's would.
struct Instance {
    task: JoinHandle<Result<(), subscription::SubscribeError>>,
    pool: PgPool,
    errors: Arc<Mutex<Vec<String>>>,
}

impl Instance {
    async fn start(
        db: &pges_testing::TestDb,
        target: &nats::TestStream,
        schedule: &Arc<Mutex<Schedule>>,
    ) -> Result<Self> {
        let pool = db.pool().await?;
        let store = store::Store::open(pool.clone(), store::StoreConfig::new(STORE)).await?;
        let sink = Flaky {
            inner: pges_relay::nats::NatsSink::new(target.js.clone(), target.prefix.clone()),
            schedule: schedule.clone(),
        };
        let subscription = store
            .subscription(subscription_name!("relay"))
            .all_categories()
            .batch_size(BATCH_SIZE)
            .lease(LEASE)
            .acquire_interval(pges_core::interval!(100 ms))
            .on_error(subscription::RetryPolicy::new(
                RETRY_BACKOFF,
                NonZeroU32::new(10).unwrap(),
            ))
            .waker(recheck::Recheck::every(pges_core::interval!(50 ms)))
            .run(relay::Relay::new(sink, map::Raw::new()));
        let errors = track(subscription.status(), |status| match &status.state {
            subscription::State::Recovering(error) => Some(report(&**error)),
            _ => None,
        });

        Ok(Self {
            task: tokio::spawn(subscription.run_until(std::future::pending())),
            pool,
            errors,
        })
    }

    /// Fails if the instance stopped by itself, which it does only on a fatal error.
    async fn check_running(&mut self) -> Result<()> {
        if self.task.is_finished() {
            let result = (&mut self.task).await.context("the relay task panicked")?;
            bail!("the relay stopped: {result:?}");
        }

        Ok(())
    }

    /// Aborts the task and closes the pool. Returns the errors the instance recovered from.
    async fn crash(self) -> Vec<String> {
        self.task.abort();
        let _ = self.task.await;
        self.pool.close().await;

        self.errors.lock().unwrap().clone()
    }
}

/// Records what `recovering` finds in each status `status` takes.
fn track<T: Send + Sync + 'static>(
    mut status: watch::Receiver<T>,
    recovering: impl Fn(&T) -> Option<String> + Send + 'static,
) -> Arc<Mutex<Vec<String>>> {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = errors.clone();
    tokio::spawn(async move {
        loop {
            if let Some(error) = recovering(&status.borrow_and_update()) {
                seen.lock().unwrap().push(error);
            }
            if status.changed().await.is_err() {
                return;
            }
        }
    });

    errors
}

/// An error and its sources, `: `-separated.
fn report(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }

    text
}

/// What the consumer has read: the messages of the JetStream stream after `next`, decoded and applied once
/// through [`dedupe::Dedupe`].
struct Consumer {
    next: u64,
    dedupe: dedupe::Dedupe,
    /// Each stream's highest version received so far, repeats included.
    highest: BTreeMap<stream::StreamId, u64>,
    applied: BTreeMap<stream::StreamId, Vec<u64>>,
    received: usize,
    repeats: usize,
}

impl Consumer {
    fn new() -> Self {
        Self {
            next: 1,
            dedupe: dedupe::Dedupe::new(),
            highest: BTreeMap::new(),
            applied: BTreeMap::new(),
            received: 0,
            repeats: 0,
        }
    }

    fn applied_count(&self) -> usize {
        self.applied.values().map(Vec::len).sum()
    }

    /// Reads the messages stored since the last call.
    async fn poll(&mut self, target: &nats::TestStream) -> Result<()> {
        let mut stream = target.js.get_stream(&target.name).await?;
        let last = stream.info().await?.state.last_sequence;
        while self.next <= last {
            let message = stream.get_raw_message(self.next).await?;
            self.next += 1;
            self.receive(&message)?;
        }

        Ok(())
    }

    fn receive(&mut self, message: &async_nats::jetstream::message::StreamMessage) -> Result<()> {
        let envelope = consume::decode::<JobEvent>(&message.headers, &message.payload)?;
        let version = envelope.version.context("an event without a version")?;
        let consume::Body::Event(JobEvent::Noted { n }) = envelope.body else {
            bail!("not a job.noted event: {:?}", envelope.body);
        };
        ensure!(
            u64::from(n) + 1 == version.get(),
            "payload n={n} at version {version}"
        );
        self.received += 1;

        // On the broker a stream may repeat a run of versions, but never skips one.
        let highest = self.highest.entry(envelope.stream_id).or_default();
        ensure!(
            version.get() <= *highest + 1,
            "stream {}: version {version} after {highest}: a gap",
            envelope.stream_id
        );
        *highest = (*highest).max(version.get());

        if self.dedupe.should_apply(&envelope.stream_id, version) {
            self.applied
                .entry(envelope.stream_id)
                .or_default()
                .push(version.get());
            self.dedupe.applied(envelope.stream_id, version);
        } else {
            self.repeats += 1;
        }

        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_survives_kill_and_retry() -> Result<()> {
    let seed = match std::env::var("PGES_RELAY_CRASH_SEED") {
        Ok(value) => value
            .trim()
            .parse()
            .context("PGES_RELAY_CRASH_SEED is a number")?,
        Err(_) => DEFAULT_SEED,
    };
    println!("seed {seed}");

    survive_kill_and_retry(seed)
        .await
        .with_context(|| format!("seed {seed}: replay with PGES_RELAY_CRASH_SEED={seed}"))
}

/// Joins the writers that finished, so a failed one stops the test with its own error.
async fn reap(
    writers: &mut Vec<JoinHandle<Result<stream::StreamId>>>,
    ids: &mut Vec<stream::StreamId>,
) -> Result<()> {
    let (done, running): (Vec<_>, Vec<_>) = writers.drain(..).partition(JoinHandle::is_finished);
    *writers = running;
    for writer in done {
        ids.push(
            writer
                .await
                .context("a writer panicked")?
                .context("a writer failed")?,
        );
    }

    Ok(())
}

/// The [`KILLS`] acknowledged-message counts to crash at: the first in 200..450, each next one 150..350
/// after the one before, so two fall well inside the run's 1000 messages.
fn kill_points(rng: &mut SplitMix) -> Vec<usize> {
    let mut at = 200 + (rng.next() % 250) as usize;
    let mut points = vec![at];
    while points.len() < KILLS {
        at += 150 + (rng.next() % 200) as usize;
        points.push(at);
    }

    points
}

async fn survive_kill_and_retry(seed: u64) -> Result<()> {
    let db = pges_testing::TestDb::new().await?;
    let mut conn = db.connect().await?;
    pges_testing::create_store(
        &mut conn,
        &STORE,
        &pges_testing::definition(store::Outbox::Enabled),
    )
    .await?;
    let pool = db.pool().await?;
    let admin = admin::Admin::new(pool.clone(), STORE);
    admin
        .register_category(
            <JobEvent as event::Event>::CATEGORY,
            admin::CategoryConfig::default(),
        )
        .await?;
    admin.maintain().await?;
    let writer = store::Store::open(pool.clone(), store::StoreConfig::new(STORE)).await?;
    writer.register::<JobEvent>().await?;

    let sequencer_pool = db.pool().await?;
    let mut config = sequencer::SequencerConfig::default();
    config.token_interval = sequencer::TokenInterval::Every(pges_core::interval!(50 ms));
    let sequencer = sequencer::Sequencer::new(
        sequencer_pool.clone(),
        outbox::OutboxSource::new(sequencer_pool.clone(), outbox::OutboxConfig::default()),
        config,
    );
    let sequencer_errors = track(sequencer.watch().status(), |status| match status {
        sequencer::Status::Recovering(error) => Some(report(&**error)),
        _ => None,
    });
    let (stop_sequencer, sequencer_stopped) = oneshot::channel::<()>();
    let sequencer = tokio::spawn(sequencer.run(async {
        let _ = sequencer_stopped.await;
    }));

    // The shortest duplicate window the server takes, shorter than the retry backoff and the lease: the
    // server lets the republished messages through, so the consumer's `Dedupe` is what drops them.
    let target = nats::TestStream::new(DUPLICATE_WINDOW).await?;
    let (crashed, mut crashes) = mpsc::unbounded_channel();
    let mut rng = SplitMix(seed);
    let crash_points = kill_points(&mut rng);
    println!("crashing at {crash_points:?} acknowledged messages");
    let schedule = Arc::new(Mutex::new(Schedule {
        publishes: 0,
        rng,
        failures: 0,
        acked: 0,
        kills: crash_points,
        crashed,
    }));
    let mut running = Instance::start(&db, &target, &schedule).await?;
    let mut relay_errors = Vec::new();

    let mut writers: Vec<_> = (0..STREAMS)
        .map(|_| {
            let store = writer.clone();
            let id = stream::StreamId::new_v7();
            tokio::spawn(async move {
                for n in 0..EVENTS {
                    store
                        .append(id, version::ExpectedVersion::Any, &[JobEvent::Noted { n }])
                        .await?;
                }
                anyhow::Ok(id)
            })
        })
        .collect();

    let mut ids = Vec::new();
    let mut consumer = Consumer::new();
    let mut kills = 0;
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while consumer.applied_count() < TOTAL {
        if tokio::time::Instant::now() > deadline {
            bail!(
                "applied {} of {TOTAL} events in {DEADLINE:?} ({} received, {kills} kills)",
                consumer.applied_count(),
                consumer.received,
            );
        }
        running.check_running().await?;
        reap(&mut writers, &mut ids).await?;
        if crashes.try_recv().is_ok() {
            // The instance hangs part-way through a batch; abort it as a crash or a lost process would,
            // and start a fresh one, which takes over once the lease lapses and resumes from the checkpoint.
            relay_errors.extend(running.crash().await);
            kills += 1;
            running = Instance::start(&db, &target, &schedule).await?;
        }
        consumer.poll(&target).await?;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    for writer in writers {
        ids.push(writer.await??);
    }
    let expected: Vec<u64> = (1..=u64::from(EVENTS)).collect();
    ensure!(
        consumer.applied.len() == STREAMS,
        "streams applied: {}",
        consumer.applied.len()
    );
    for id in &ids {
        let applied = consumer.applied.get(id).context("a stream never applied")?;
        ensure!(*applied == expected, "stream {id} applied {applied:?}");
    }
    ensure!(kills == KILLS, "{kills} kills of {KILLS}");
    let failures = schedule.lock().unwrap().failures;
    ensure!(failures > 0, "no publish failed");
    // Each failure or crash repeats at most one batch: a restart resumes from the checkpoint, not from the
    // start of the log.
    let most = TOTAL + (failures as usize + kills) * BATCH_SIZE.get() as usize;
    ensure!(
        consumer.received <= most,
        "{} messages received, more than {most}: a restart did not resume from the checkpoint",
        consumer.received
    );
    ensure!(consumer.repeats > 0, "the broker never repeated a message");
    println!(
        "{} messages received, {} repeats dropped, {failures} injected failures",
        consumer.received, consumer.repeats
    );

    relay_errors.extend(running.crash().await);
    ensure!(
        relay_errors.is_empty(),
        "the relay recovered from errors: {relay_errors:?}"
    );
    let _ = stop_sequencer.send(());
    tokio::time::timeout(Duration::from_secs(10), sequencer)
        .await
        .context("the sequencer did not stop")???;
    let sequencer_errors = sequencer_errors.lock().unwrap().clone();
    ensure!(
        sequencer_errors.is_empty(),
        "the sequencer recovered from errors: {sequencer_errors:?}"
    );
    target.delete().await?;
    writer.pool().close().await;
    pool.close().await;
    sequencer_pool.close().await;
    db.cleanup().await
}

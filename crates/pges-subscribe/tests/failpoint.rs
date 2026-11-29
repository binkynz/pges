//! Crashes at the subscription's fail points (feature `failpoints`). The point panics the subscription's task
//! once, as a process dying there would, and its pool closes; a standby takes the lapsed lease over.
//!
//! - `subscribe-handled`: the handler applied a batch; the checkpoint has not moved. `run_pg` rolls the
//!   handler's writes back with the batch and delivers every event once; `run` delivers the batch again.
//! - `subscribe-renew`: an idle subscription is about to renew its lease on the side.
//!
//! Fail points are global to the process, so the tests in this file run one at a time.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    collections::BTreeSet,
    num::NonZeroU32,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use tokio::sync::Mutex as AsyncMutex;

use pges_core::{category, interval, non_empty, stream};
use pges_postgres::store;
use pges_subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    subscription_name,
    waker::recheck,
};

use common::{Cat, Fixture, Recorder};

/// Fail points are process-wide: one test configures them at a time.
static SERIAL: AsyncMutex<()> = AsyncMutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_pg_crashed_before_its_checkpoint_delivers_every_event_once() -> Result<()> {
    run_pg_case("subscribe-handled").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_pg_crashed_while_renewing_delivers_every_event_once() -> Result<()> {
    run_pg_case("subscribe-renew").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_crashed_before_its_checkpoint_delivers_the_batch_again() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new(store::Outbox::Disabled).await?;
    let id = jobs(&f, 4).await?;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let build = |store: &store::Store| {
        subscription(store, subscription_name!("external")).run(Collect { seen: seen.clone() })
    };
    let delivered_first = crash_first(&f, "subscribe-handled", build).await?;
    let standby = common::Running::spawn(build(&f.store));
    for _ in 0..3 {
        f.append(Cat::Jobs, id, 1).await?;
    }
    f.sequence_all().await?;
    standby.wait_position(common::head(&f.pool).await?).await?;
    standby.stop().await?;

    let seen = seen.lock().unwrap().clone();
    let expected: Vec<i64> = f
        .expected(&[f.id(Cat::Jobs)])
        .await?
        .into_iter()
        .map(|(position, _)| position)
        .collect();
    let mut once = Vec::new();
    let mut distinct = BTreeSet::new();
    for position in &seen {
        if distinct.insert(*position) {
            once.push(*position);
        }
    }
    ensure!(
        once == expected,
        "delivered {seen:?}, expected each of {expected:?}"
    );
    // The crashed instance handled a batch it never checkpointed: the standby delivers it again.
    ensure!(
        seen.len() > expected.len(),
        "nothing was delivered again after the crash: {seen:?} (the first instance delivered \
         {delivered_first})"
    );

    f.finish().await
}

/// A `run_pg` subscription crashes at `point`; a standby started after it delivers what is left.
async fn run_pg_case(point: &'static str) -> Result<()> {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new(store::Outbox::Disabled).await?;
    let id = jobs(&f, 4).await?;

    let build = |store: &store::Store| {
        subscription(store, subscription_name!("exact")).run_pg(Recorder::new("exact"))
    };
    crash_first(&f, point, build).await?;
    let standby = common::Running::spawn(build(&f.store));
    for _ in 0..3 {
        f.append(Cat::Jobs, id, 2).await?;
    }
    f.sequence_all().await?;
    standby.wait_position(common::head(&f.pool).await?).await?;
    standby.stop().await?;

    common::check_delivery(
        &f.delivered("exact").await?,
        &f.expected(&[f.id(Cat::Jobs)]).await?,
    )?;

    f.finish().await
}

/// Runs the subscription `build` makes on a pool of its own until it crashes at `point`, then closes that
/// pool. Returns how many events it had seen delivered, by its reported position.
async fn crash_first(
    f: &Fixture,
    point: &'static str,
    build: impl FnOnce(&store::Store) -> subscription::Subscription,
) -> Result<u64> {
    fail::cfg(point, "1*panic->off").map_err(anyhow::Error::msg)?;
    let doomed = common::Crashable::spawn(f, build).await?;
    let crashed = tokio::time::timeout(Duration::from_secs(20), async {
        while !doomed.task.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .with_context(|| format!("the subscription never reached {point}"));
    fail::remove(point);
    crashed?;

    let position = doomed.status.borrow().position.get();
    let errors = doomed.panicked().await?;
    ensure!(
        errors.is_empty(),
        "the crashed instance recovered from {errors:?}"
    );
    Ok(position)
}

/// A lease short enough for a standby to take over within the test, and for an idle subscription to renew
/// it every second.
fn subscription(
    store: &store::Store,
    name: subscription::SubscriptionName,
) -> subscription::Builder<subscription::Listed> {
    store
        .subscription(name)
        .categories(non_empty![category!("jobs")])
        .batch_size(NonZeroU32::new(2).unwrap())
        .lease(interval!(2 s))
        .acquire_interval(interval!(20 ms))
        .waker(recheck::Recheck::every(interval!(5 ms)))
}

/// Appends `commits` one-event commits to a new jobs stream and sequences them.
async fn jobs(f: &Fixture, commits: usize) -> Result<stream::StreamId> {
    let id = stream::StreamId::new_v7();
    for _ in 0..commits {
        f.append(Cat::Jobs, id, 1).await?;
    }
    f.sequence_all().await?;
    Ok(id)
}

/// Records the positions of the events it handles, outside any transaction.
struct Collect {
    seen: Arc<Mutex<Vec<i64>>>,
}

impl handler::Handler for Collect {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let mut seen = self.seen.lock().unwrap();
        for record in batch.iter() {
            if let batch::RawRecorded::Event(raw) = record {
                seen.push(raw.position.get() as i64);
            }
        }
        Ok(())
    }
}

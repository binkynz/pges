//! Crashes at the sequencer's fail points (feature `failpoints`), under concurrent appends, with the outbox
//! and the logical source. The point panics the sequencer's task once, as a process dying there would; the
//! server then ends its sessions. After a restart, or a standby taking over, every commit is in the log once,
//! positions are gap-free, and the log keeps commit order.
//!
//! - `sequencer-batch-read`: the source gave a batch; nothing is written yet.
//! - `sequencer-batch-written`: the log rows are written; the batch transaction has not committed.
//! - `sequencer-batch-committed`: the batch committed; the token may not be stored, the source not acked.
//! - `sequencer-release`: a leader that is shutting down is about to release its lease.
//!
//! Fail points are global to the process, so the tests in this file run one at a time.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use tokio::sync::Mutex;

use pges_core::interval;
use pges_sequencer::sequencer;

use common::{Fixture, Kind, Load, Running};

const WRITERS: usize = 4;

/// Fail points are process-wide: one test configures them at a time.
static SERIAL: Mutex<()> = Mutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_crash_after_reading_a_batch() -> Result<()> {
    crash_at(
        Kind::Outbox,
        "sequencer-batch-read",
        Takeover::Restart,
        fast(),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_crash_after_writing_the_log_rows() -> Result<()> {
    crash_at(
        Kind::Outbox,
        "sequencer-batch-written",
        Takeover::Standby,
        fast(),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_crash_after_the_batch_commit() -> Result<()> {
    crash_at(
        Kind::Outbox,
        "sequencer-batch-committed",
        Takeover::Restart,
        fast(),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_crash_before_releasing_the_lease() -> Result<()> {
    crash_at(Kind::Outbox, "sequencer-release", Takeover::Standby, fast()).await
}

#[cfg(feature = "source-logical")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logical_crash_after_reading_a_batch() -> Result<()> {
    crash_at(
        Kind::Logical,
        "sequencer-batch-read",
        Takeover::Standby,
        fast(),
    )
    .await
}

#[cfg(feature = "source-logical")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logical_crash_after_writing_the_log_rows() -> Result<()> {
    crash_at(
        Kind::Logical,
        "sequencer-batch-written",
        Takeover::Restart,
        fast(),
    )
    .await
}

/// No token is stored for an hour, so the next leader replays every commit since the first batch from the
/// slot, the committed batch among them, and must drop the ones already in the log.
#[cfg(feature = "source-logical")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logical_crash_after_the_batch_commit_replays_from_an_old_token() -> Result<()> {
    let mut config = fast();
    config.token_interval = sequencer::TokenInterval::Every(interval!(1 h));
    crash_at(
        Kind::Logical,
        "sequencer-batch-committed",
        Takeover::Restart,
        config,
    )
    .await
}

/// The token is stored with every batch, so it is ahead of the slot's confirmed position at the crash.
#[cfg(feature = "source-logical")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logical_crash_after_the_batch_commit_with_the_token() -> Result<()> {
    let mut config = fast();
    config.token_interval = sequencer::TokenInterval::EveryBatch;
    crash_at(
        Kind::Logical,
        "sequencer-batch-committed",
        Takeover::Standby,
        config,
    )
    .await
}

#[cfg(feature = "source-logical")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logical_crash_before_releasing_the_lease() -> Result<()> {
    crash_at(
        Kind::Logical,
        "sequencer-release",
        Takeover::Restart,
        fast(),
    )
    .await
}

/// Who sequences after the crash.
#[derive(Debug, Clone, Copy)]
enum Takeover {
    /// A new sequencer, started after the crash.
    Restart,
    /// A standby, started before the crash, that takes over once the lease expires.
    Standby,
}

fn fast() -> sequencer::SequencerConfig {
    common::fast()
}

async fn crash_at(
    kind: Kind,
    point: &'static str,
    takeover: Takeover,
    config: sequencer::SequencerConfig,
) -> Result<()> {
    let _serial = SERIAL.lock().await;
    let f = Arc::new(Fixture::with(kind).await?);

    let first = format!("t_fail_first_{}", f.db.name());
    let pool = f.named_pool(&first).await?;
    let mut leader = Running::start(pool.clone(), f.source(pool)?, config.clone())?;
    // The logical source only sees commits once its slot exists.
    leader.wait_leading().await?;
    let load = Load::start(&f, WRITERS);
    let standby = match takeover {
        Takeover::Standby => Some(f.start(config.clone()).await?),
        Takeover::Restart => None,
    };
    // Let a few batches through first, so the crash lands mid-stream.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // The point panics once; the next leader passes it.
    fail::cfg(point, "1*panic->off").map_err(anyhow::Error::msg)?;
    if point == "sequencer-release" {
        leader.request_stop();
    }
    let crashed = leader.wait_abandoned().await;
    fail::remove(point);
    crashed?;
    let errors = leader.errors();
    ensure!(
        errors.is_empty(),
        "the first sequencer recovered from {errors:?}"
    );
    leader.crash(&f.pool, &first).await?;

    let next = match standby {
        Some(standby) => standby,
        None => f.start(config).await?,
    };
    next.wait_leading().await?;
    // Writers keep appending under the new leader.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let appended = load.stop().await?;

    let commits = common::commit_count(&f.pool).await?;
    ensure!(
        commits == appended.len(),
        "{commits} commits, {} appends",
        appended.len()
    );
    common::wait_sequenced(&f.pool, commits).await?;
    let log = common::check_log(&f.pool).await?;
    common::check_every_commit_once(&f.pool).await?;
    common::check_commit_order(&log, &appended)?;
    next.stop().await?;

    Arc::into_inner(f).unwrap().finish().await
}

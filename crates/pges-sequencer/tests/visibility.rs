//! The logical source sequences a commit only once it is visible on the primary. On a pair with a
//! synchronous standby (`replica::Pair::start_synchronous`) and replay paused, a writer with
//! `synchronous_commit = remote_apply` has its commit flushed on both servers, so decoding sends it, but
//! the writer still waits for the standby to apply it and its rows stay invisible on the primary.

#![cfg(feature = "source-logical")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    str::FromStr,
    sync::{Mutex, OnceLock},
    time::Duration,
};

use anyhow::{Result, bail};
use sqlx::{PgPool, postgres::PgConnectOptions};

use pges_core::{stream, version};
use pges_postgres::store;
use pges_testing::replica;

use common::{Fixture, JobEvent, Kind, Target};

#[tokio::test]
async fn a_commit_waiting_for_its_standby_is_sequenced_once_visible() -> Result<()> {
    capture();
    let pair = replica::Pair::start_synchronous().await?;
    let result = held_commit(&pair).await;
    pair.stop().await?;

    result
}

async fn held_commit(pair: &replica::Pair) -> Result<()> {
    let name = format!(
        "t_visible_{}",
        &uuid::Uuid::now_v7().simple().to_string()[20..]
    );
    let f = Fixture::on(pair.create_database(&name).await?, Kind::Logical).await?;
    let running = f.start(common::fast()).await?;
    running.wait_leading().await?;
    let job = stream::StreamId::new_v7();
    let first = f.append(Target::Job(job), 1).await?.commit_id;
    common::wait_sequenced(&f.pool, 1).await?;

    // The held writer's single connection waits for the standby to apply its commit.
    pair.pause_replay().await?;
    let held_pool = remote_apply_pool(f.db.url()).await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&held_pool)
        .await?;
    let held_store =
        store::Store::open(held_pool, store::StoreConfig::new(common::STORE_NAME)).await?;
    let held = tokio::spawn(async move {
        held_store
            .append(
                job,
                version::ExpectedVersion::Any,
                &[JobEvent::Noted { n: 1 }],
            )
            .await
    });
    let xid = wait_for_standby(&f.pool, pid).await?;
    let after = f
        .append(Target::Order(stream::StreamId::new_v7()), 1)
        .await?
        .commit_id;

    // The source either waits for the held transaction or sequences it while it is invisible.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if waited_for(xid) {
            break;
        }
        let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM es.log")
            .fetch_one(&f.pool)
            .await?;
        if logged > 1 {
            bail!("a commit was sequenced while the held commit was invisible on the primary");
        }
        if tokio::time::Instant::now() > deadline {
            bail!("the source neither waited for the held commit nor sequenced it");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM es.log")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(logged, 1, "the commit after the held one waits behind it");

    pair.resume_replay().await?;
    let held = held.await??.commit_id;
    common::wait_sequenced(&f.pool, 3).await?;
    let log = common::check_log(&f.pool).await?;
    assert_eq!(common::commit_order(&log), vec![first, held, after]);

    let errors = running.errors();
    running.stop().await?;
    assert!(errors.is_empty(), "the sequencer recovered from {errors:?}");
    f.finish().await
}

/// One connection whose commits wait until the standby has applied them.
async fn remote_apply_pool(url: &str) -> Result<PgPool> {
    let options =
        PgConnectOptions::from_str(url)?.options([("synchronous_commit", "remote_apply")]);
    Ok(sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?)
}

/// Waits until the backend `pid` waits for its standby (`SyncRep`), after its commit record is flushed, and
/// returns its transaction id's low 32 bits, as decoding reports it.
async fn wait_for_standby(pool: &PgPool, pid: i32) -> Result<u64> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let xid: Option<i64> = sqlx::query_scalar(
            "SELECT backend_xid::text::int8 FROM pg_stat_activity
             WHERE pid = $1 AND wait_event = 'SyncRep'",
        )
        .bind(pid)
        .fetch_optional(pool)
        .await?
        .flatten();
        if let Some(xid) = xid {
            return Ok(u64::try_from(xid)?);
        }
        if tokio::time::Instant::now() > deadline {
            bail!("the writer did not wait for its standby");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The `xid` of every event that has one, from every thread: the sequencer runs on the runtime's workers.
static XIDS: Mutex<Vec<u64>> = Mutex::new(Vec::new());

fn waited_for(xid: u64) -> bool {
    XIDS.lock().unwrap().contains(&xid)
}

fn capture() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        use tracing_subscriber::layer::SubscriberExt as _;
        let subscriber = tracing_subscriber::registry().with(Capture);
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
}

struct Capture;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Xid(Option<u64>);
        impl tracing::field::Visit for Xid {
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == "xid" {
                    self.0 = Some(value);
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut xid = Xid(None);
        event.record(&mut xid);
        if let Some(xid) = xid.0 {
            XIDS.lock().unwrap().push(xid);
        }
    }
}

//! Appends over a real network fault, through `pges_testing::toxiproxy`: the connection is cut as the server
//! answers the append's commit, so the writer cannot know whether it committed. A retry with the same commit
//! id finds the commit and returns it as deduplicated; the stream holds it once.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use anyhow::{Result, bail, ensure};
use sqlx::PgPool;

use pges_core::{commit, stream, version};
use pges_postgres::{append, store};
use pges_testing::toxiproxy;

use common::{Fixture, JobEvent};

#[tokio::test]
async fn an_append_cut_off_at_its_commit_is_retried_once() -> Result<()> {
    let f = Fixture::new().await?;
    let proxy = toxiproxy::ToxicProxy::start(pges_testing::server().await?).await?;
    let (pool, s) = warm_store(&f, &proxy).await?;
    let id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    let events = [JobEvent::created("cut")];

    // The append's statement reaches the server and commits; the answer, and every new connection's first
    // answer, is cut.
    let cut = proxy
        .add(toxiproxy::Toxic::LimitData {
            stream: toxiproxy::Stream::Downstream,
            bytes: 0,
        })
        .await?;
    let lost = s
        .append(id, version::ExpectedVersion::NoStream, &events)
        .commit_id(commit_id)
        .await;
    ensure!(lost.is_err(), "the append returned {lost:?} through a cut");
    ensure!(
        commits_of(&f.pool, id).await? == 1,
        "the cut append did not commit"
    );
    proxy.remove(&cut).await?;

    let retried = s
        .append(id, version::ExpectedVersion::NoStream, &events)
        .commit_id(commit_id)
        .await?;
    ensure!(retried.outcome == append::Outcome::Deduplicated);
    ensure!(retried.commit_id == commit_id);
    ensure!(commits_of(&f.pool, id).await? == 1);

    pool.close().await;
    drop(proxy);
    f.finish().await
}

/// A store on a one-connection pool through the proxy, with `JobEvent` registered and the append statement
/// of every `streams` partition prepared on that connection, so the cut append sends its statement at once
/// (preparing one waits for the server's answer).
async fn warm_store(f: &Fixture, proxy: &toxiproxy::ToxicProxy) -> Result<(PgPool, store::Store)> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .test_before_acquire(false)
        .connect(&proxy.url(&f.db)?)
        .await?;
    let s = store::Store::open(pool.clone(), store::StoreConfig::new(common::STORE_NAME)).await?;
    s.register::<JobEvent>().await?;
    let partitions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_inherits WHERE inhparent = 'es.streams'::regclass",
    )
    .fetch_one(&f.pool)
    .await?;
    loop {
        let written: i64 = sqlx::query_scalar("SELECT count(DISTINCT tableoid) FROM es.streams")
            .fetch_one(&f.pool)
            .await?;
        if written == partitions {
            break;
        }
        s.append(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            &[JobEvent::created("warm-up")],
        )
        .await?;
    }
    // sqlx pings a connection as it returns to the pool; that answer must not be cut.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while pool.num_idle() == 0 {
        if tokio::time::Instant::now() > deadline {
            bail!("the warm-up connection never returned to the pool");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    Ok((pool, s))
}

async fn commits_of(pool: &PgPool, id: stream::StreamId) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM es.commits WHERE stream_id = $1")
            .bind(id.as_uuid())
            .fetch_one(pool)
            .await?,
    )
}

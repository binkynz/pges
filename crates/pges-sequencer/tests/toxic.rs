//! The logical source over a real network fault, through `pges_testing::toxiproxy`: the replication
//! connection is cut in the middle of a decoded transaction. The source reconnects from its stored token,
//! and every commit is in the log once.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![cfg(feature = "source-logical")]

mod common;

use std::time::Duration;

use anyhow::{Context, Result, ensure};

use pges_core::{stream, version};
use pges_postgres::append;
use pges_sequencer::logical;
use pges_testing::toxiproxy;

use common::{Fixture, JobEvent, Running};

/// Commits of the large transaction: enough decoded bytes that the cut lands inside it.
const STREAMS: usize = 40;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replication_connection_cut_mid_transaction_loses_nothing() -> Result<()> {
    let f = Fixture::logical().await?;
    let proxy = toxiproxy::ToxicProxy::start(pges_testing::server().await?).await?;
    let replication = pges_replication::config::Config::from_url(&proxy.url(&f.db)?)?;
    let pool = f.db.pool().await?;
    let source = logical::LogicalSource::new(pool.clone(), replication, common::logical_config());
    let sequencer = Running::start(pool, source, common::fast())?;
    sequencer.wait_leading().await?;
    for n in 0..3 {
        f.append(common::Target::Job(stream::StreamId::new_v7()), n + 1)
            .await?;
    }
    common::wait_sequenced(&f.pool, 3).await?;

    // Each connection now ends after a little more than a kilobyte from the server: inside the next large
    // transaction's changes, on the first connection and on every reconnection until it is removed.
    let cut = proxy
        .add(toxiproxy::Toxic::LimitData {
            stream: toxiproxy::Stream::Downstream,
            bytes: 1200,
        })
        .await?;
    let events: Vec<JobEvent> = (0..4).map(|n| JobEvent::Noted { n }).collect();
    let ids: Vec<stream::StreamId> = (0..STREAMS).map(|_| stream::StreamId::new_v7()).collect();
    f.store
        .append_many(
            ids.iter().map(|id| {
                append::AppendEntry::new(*id, version::ExpectedVersion::NoStream, &events)
            }),
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(20), async {
        while sequencer.errors().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("the cut connection was never noticed")?;
    // The transaction is sequenced whole or not at all: the cut came before its end.
    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM es.log")
        .fetch_one(&f.pool)
        .await?;
    ensure!(logged == 3, "{logged} commits sequenced before the cut");
    proxy.remove(&cut).await?;

    f.append(common::Target::Job(stream::StreamId::new_v7()), 1)
        .await?;
    let commits = common::commit_count(&f.pool).await?;
    ensure!(commits == 3 + STREAMS + 1, "{commits} commits");
    common::wait_sequenced(&f.pool, commits).await?;
    common::check_log(&f.pool).await?;
    common::check_every_commit_once(&f.pool).await?;
    // The test expects these: the cut connection, and reconnections cut again while the toxic stayed.
    let errors = sequencer.stop_after_errors().await?;
    ensure!(!errors.is_empty());

    drop(proxy);
    f.finish().await
}

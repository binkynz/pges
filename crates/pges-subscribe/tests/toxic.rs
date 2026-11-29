//! Subscriptions over a slow network, through `pges_testing::toxiproxy`: every statement of the subscription
//! waits tens of milliseconds each way. `run_pg` still delivers every event once, in order, without
//! recovering from an error.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{num::NonZeroU32, time::Duration};

use anyhow::Result;

use pges_core::{category, interval, non_empty, stream};
use pges_postgres::store;
use pges_subscribe::{subscription::StoreExt, subscription_name, waker::recheck};
use pges_testing::toxiproxy;

use common::{Cat, Fixture, Recorder};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn latency_on_the_subscriber_connection_delivers_every_event_once() -> Result<()> {
    let f = Fixture::new(store::Outbox::Disabled).await?;
    let proxy = toxiproxy::ToxicProxy::start(pges_testing::server().await?).await?;
    for stream in [toxiproxy::Stream::Upstream, toxiproxy::Stream::Downstream] {
        proxy
            .add(toxiproxy::Toxic::Latency {
                stream,
                latency: Duration::from_millis(20),
                jitter: Duration::from_millis(15),
            })
            .await?;
    }
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&proxy.url(&f.db)?)
        .await?;
    let slow =
        store::Store::open(pool.clone(), store::StoreConfig::new(common::STORE_NAME)).await?;

    let running = common::Running::spawn(
        slow.subscription(subscription_name!("slow"))
            .categories(non_empty![category!("jobs"), category!("orders")])
            .batch_size(NonZeroU32::new(3).unwrap())
            .lease(interval!(2 s))
            .waker(recheck::Recheck::every(interval!(10 ms)))
            .run_pg(Recorder::new("slow")),
    );
    let (jobs, orders) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    for round in 0..8 {
        f.append(Cat::Jobs, jobs, 1).await?;
        f.append(Cat::Orders, orders, 2).await?;
        if round % 2 == 1 {
            f.sequence_all().await?;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    f.sequence_all().await?;
    running.wait_position(common::head(&f.pool).await?).await?;
    // The lease is renewed over the slow connection too.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    running.stop().await?;

    common::check_delivery(
        &f.delivered("slow").await?,
        &f.expected(&[f.id(Cat::Jobs), f.id(Cat::Orders)]).await?,
    )?;

    slow.pool().close().await;
    drop(proxy);
    f.finish().await
}

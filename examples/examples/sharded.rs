//! A sharded subscription: one store-wide subscription split into four shards by stream, run by two
//! instances, as two processes would run it. The instances share the shards between them. Each stream's
//! events arrive in order; streams of different shards interleave freely.
//!
//! Run it with `cargo run -p pges-examples --example sharded`.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};

use anyhow::{Result, ensure};

use pges::core::{stream, version};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
};
use pges_examples::{harness, shop, wait};

/// The subscription's shards, shared by the instances.
const SHARDS: subscription::Shards = pges::subscribe::shards!(4);

/// Each stream's versions, in the order they were first handled by either instance.
type Arrivals = Arc<Mutex<BTreeMap<stream::StreamId, Vec<u64>>>>;

/// Records each event once. `run` delivers at least once, so a batch can come again, from either instance
/// while a shard moves: an event already recorded is skipped.
struct Record(Arrivals);

impl handler::Handler for Record {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let mut arrivals = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for record in batch.iter() {
            let batch::RawRecorded::Event(event) = record else {
                continue;
            };
            let versions = arrivals.entry(event.stream_id).or_default();
            if !versions.contains(&event.version.get()) {
                versions.push(event.version.get());
            }
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database.
pub async fn run() -> Result<()> {
    harness::run(sharded).await
}

async fn sharded(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    let arrivals = Arrivals::default();
    let instances: Vec<_> = (0..2)
        .map(|_| {
            store
                .subscription(pges::subscribe::subscription_name!("warehouse-feed.v1"))
                .all_categories()
                .sharded(SHARDS)
                .acquire_interval(pges::core::interval!(100 ms))
                .waker(env.waker())
                .run(Record(arrivals.clone()))
                .spawn()
        })
        .collect();

    let customer = stream::StreamId::new_v7();
    let placed = shop::OrderEvent::placed(customer, "brake-pad", 1);
    let mut appended = 0;
    for _ in 0..20 {
        let order = stream::StreamId::new_v7();
        let created = store
            .append(order, version::ExpectedVersion::NoStream, std::slice::from_ref(&placed))
            .await?;
        store.append(order, created.expected(), &[shop::OrderEvent::Shipped]).await?;
        appended += 2;
    }

    // Each instance settles on two shards; together they handle every event.
    let holds_two =
        |instance: &subscription::SubscriptionHandle| instance.status().shards.len() == 2;
    wait::until("an even split of the shards", || instances.iter().all(holds_two)).await?;
    let delivered = || {
        let arrivals = arrivals.lock().unwrap_or_else(PoisonError::into_inner);
        arrivals.values().map(Vec::len).sum::<usize>()
    };
    wait::until("delivery of every event", || delivered() == appended).await?;

    for instance in &instances {
        println!("an instance holds shards {:?}", instance.status().shards);
    }
    let arrivals = arrivals.lock().unwrap_or_else(PoisonError::into_inner).clone();
    for (stream_id, versions) in &arrivals {
        ensure!(*versions == [1, 2], "stream {stream_id} arrived as {versions:?}");
    }
    println!("{appended} events of {} streams, each stream in order", arrivals.len());

    for instance in instances {
        instance.shutdown().await?;
    }
    Ok(())
}

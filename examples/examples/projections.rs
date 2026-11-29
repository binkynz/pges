//! Projections. `run_pg` writes a read model in the transaction that moves its cursor, so it applies each
//! event exactly once. `run` delivers at least once, for a sink outside the database, so the sink must be
//! idempotent: here an index that keeps each stream's newest version and skips older or repeated events. It
//! reads two categories, merged in log order.
//!
//! Run it with `cargo run -p pges-examples --example projections`.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};

use anyhow::{Result, ensure};
use sqlx::{Executor as _, PgConnection};

use pges::core::{stream, version};
use pges::subscribe::{batch, handler, subscription::StoreExt};
use pges_examples::{harness, shop, wait};

/// Counts each customer's orders, in the transaction that moves the subscription's cursor.
struct OrdersPerCustomer;

impl handler::PgHandler for OrdersPerCustomer {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<shop::OrderEvent>() {
            if let shop::OrderEvent::Placed { customer, .. } = event?.event {
                sqlx::query(
                    "INSERT INTO orders_per_customer VALUES ($1, 1)
                     ON CONFLICT (customer_id) DO UPDATE SET orders = orders_per_customer.orders + 1",
                )
                .bind(customer.as_uuid())
                .execute(&mut *tx)
                .await?;
            }
        }
        Ok(())
    }
}

/// Each stream's newest version and event type, as a search index outside the database would hold them.
type Index = Arc<Mutex<BTreeMap<stream::StreamId, (u64, String)>>>;

/// The idempotency rule: an event at or below the version the index holds was applied already.
struct Indexer(Index);

impl handler::Handler for Indexer {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        let mut index = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for record in batch.iter() {
            let batch::RawRecorded::Event(event) = record else {
                continue;
            };
            let version = event.version.get();
            if index.get(&event.stream_id).is_none_or(|(held, _)| *held < version) {
                index.insert(event.stream_id, (version, event.type_name.to_string()));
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
    harness::run(projections).await
}

async fn projections(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    env.pool
        .execute("CREATE TABLE orders_per_customer (customer_id uuid PRIMARY KEY, orders int8)")
        .await?;
    let counts = store
        .subscription(pges::subscribe::subscription_name!("orders-per-customer.v1"))
        .category::<shop::OrderEvent>()
        .waker(env.waker())
        .run_pg(OrdersPerCustomer)
        .spawn();
    let index = Index::default();
    let indexer = store
        .subscription(pges::subscribe::subscription_name!("search-index.v1"))
        .categories_of::<(shop::OrderEvent, shop::StockEvent)>()
        .waker(env.waker())
        .run(Indexer(index.clone()))
        .spawn();

    let (ann, sku) = (stream::StreamId::new_v7(), shop::sku("brake-pad"));
    let received = [shop::StockEvent::Received { quantity: 10 }];
    store.append(sku.clone(), version::ExpectedVersion::Any, &received).await?;
    let (first, second) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    for order in [first, second] {
        let events = [shop::OrderEvent::placed(ann, "brake-pad", 1), shop::OrderEvent::Shipped];
        store.append(order, version::ExpectedVersion::NoStream, &events).await?;
    }

    // Five events: positions 1 to 5.
    let end = wait::position(5)?;
    wait::handled(&counts, end).await?;
    wait::handled(&indexer, end).await?;
    let orders: i64 =
        sqlx::query_scalar("SELECT orders FROM orders_per_customer WHERE customer_id = $1")
            .bind(ann.as_uuid())
            .fetch_one(&env.pool)
            .await?;
    ensure!(orders == 2, "expected 2 orders, counted {orders}");

    let index = index.lock().unwrap_or_else(PoisonError::into_inner).clone();
    println!("{index:?}");
    let expected =
        [(sku.id, 1, "stock.received"), (first, 2, "order.shipped"), (second, 2, "order.shipped")];
    let expected = expected.map(|(id, version, name)| (id, (version, name.to_owned())));
    ensure!(index == BTreeMap::from(expected), "unexpected index {index:?}");

    counts.shutdown().await?;
    indexer.shutdown().await?;
    Ok(())
}

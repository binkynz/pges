//! Quickstart: the README's quick start. One aggregate, one command through `Store::handle`, and one
//! projection through `run_pg`, with the sequencer in the same process. `examples/src/shop.rs` holds the same
//! types for the other examples.
//!
//! Run it with `cargo run -p pges-examples --example quickstart`. Every example runs on a scratch database;
//! `examples/src/database.rs` says where it is created.

use std::fmt;

use anyhow::{Result, ensure};
use sqlx::PgConnection;

use pges::core::{aggregate, event::Event as _, stream, version};
use pges::postgres::command;
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
};
use pges_examples::{harness, wait};

// One enum per category. Each variant is one event type; `name` is what is stored.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "stock")]
enum StockEvent {
    #[event(name = "stock.received")]
    Received { quantity: u32 },
    #[event(name = "stock.reserved")]
    Reserved { quantity: u32 },
}

// The aggregate: state folded from one SKU's events.
#[derive(Default)]
struct Stock {
    available: u32,
}

impl aggregate::Aggregate for Stock {
    type Event = StockEvent;

    fn apply(&mut self, event: &StockEvent) {
        match event {
            StockEvent::Received { quantity } => self.available += quantity,
            StockEvent::Reserved { quantity } => self.available -= quantity,
        }
    }
}

#[derive(Debug)]
struct OutOfStock {
    available: u32,
}

impl fmt::Display for OutOfStock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "only {} in stock", self.available)
    }
}

impl std::error::Error for OutOfStock {}

// The command's decision.
fn reserve(stock: &Stock, quantity: u32) -> Result<Vec<StockEvent>, OutOfStock> {
    if stock.available < quantity {
        return Err(OutOfStock { available: stock.available });
    }

    Ok(vec![StockEvent::Reserved { quantity }])
}

// The projection. It writes through `tx`, the transaction that also moves its cursor.
struct StockLevels;

impl handler::PgHandler for StockLevels {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<StockEvent>() {
            let event = event?;
            let change = match &event.event {
                StockEvent::Received { quantity } => i64::from(*quantity),
                StockEvent::Reserved { quantity } => -i64::from(*quantity),
            };
            sqlx::query(
                "INSERT INTO stock_levels (sku_id, available) VALUES ($1, $2)
                 ON CONFLICT (sku_id) DO UPDATE SET available = stock_levels.available + $2",
            )
            .bind(event.stream_id.as_uuid())
            .bind(change)
            .execute(&mut *tx)
            .await?;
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
    harness::run(quickstart).await
}

async fn quickstart(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    sqlx::query("CREATE TABLE stock_levels (sku_id uuid PRIMARY KEY, available int8 NOT NULL)")
        .execute(&env.pool)
        .await?;
    let levels = store
        .subscription(pges::subscribe::subscription_name!("stock-levels.v1"))
        .category::<StockEvent>()
        .start(subscription::Start::Beginning)
        .waker(env.waker())
        .run_pg(StockLevels)
        .spawn();

    // One stream per SKU: its id derives from the SKU. Receiving stock needs no expected version.
    let sku = stream::StreamRef::from_key(StockEvent::CATEGORY, "brake-pad");
    let received = [StockEvent::Received { quantity: 10 }];
    store.append(sku.clone(), version::ExpectedVersion::Any, &received).await?;
    store.handle(sku.id, |stock: &Stock| reserve(stock, 3)).await?;

    // A rejected command appends nothing.
    let rejected = store.handle(sku.id, |stock: &Stock| reserve(stock, 20)).await;
    ensure!(
        matches!(rejected, Err(command::HandleError::Rejected(OutOfStock { available: 7 }))),
        "expected a rejection, got {rejected:?}"
    );

    wait::handled(&levels, wait::position(2)?).await?;
    let available: i64 = sqlx::query_scalar("SELECT available FROM stock_levels WHERE sku_id = $1")
        .bind(sku.id.as_uuid())
        .fetch_one(&env.pool)
        .await?;
    println!("brake-pad: {available} available");
    ensure!(available == 7, "expected 7 available, read {available}");

    levels.shutdown().await?;
    Ok(())
}

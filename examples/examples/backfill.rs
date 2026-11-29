//! A new read-model column for events written long ago. The live projection starts at `Start::Now` and writes
//! the column from then on; a backfill replays the history up to the live projection's cursor. Both write
//! through one statement guarded by the event's position, so an old event never overwrites a newer one.
//!
//! Run it with `cargo run -p pges-examples --example backfill`.

use anyhow::{Result, ensure};
use sqlx::{Executor as _, PgConnection};

use pges::core::{stream, version};
use pges::subscribe::{
    backfill, batch, handler,
    subscription::{self, StoreExt},
};
use pges_examples::{harness, shop, wait};

/// Writes each order's status, stamped with the event's position. The live projection and the backfill
/// both run it; the stamp keeps an older event from overwriting a newer one.
#[derive(Clone)]
struct OrderStatus;

impl handler::PgHandler for OrderStatus {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<shop::OrderEvent>() {
            let event = event?;
            let status = match &event.event {
                shop::OrderEvent::Placed { .. } => "placed",
                shop::OrderEvent::Shipped => "shipped",
            };
            sqlx::query(
                "INSERT INTO order_status (order_id, status, status_pos) VALUES ($1, $2, $3)
                 ON CONFLICT (order_id) DO UPDATE
                 SET status = excluded.status, status_pos = excluded.status_pos
                 WHERE order_status.status_pos < excluded.status_pos",
            )
            .bind(event.stream_id.as_uuid())
            .bind(status)
            .bind(event.position.to_i64())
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
    harness::run(backfill).await
}

async fn backfill(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    // History: ten orders, placed before the read model had a status.
    let orders: Vec<_> = (0..10).map(|_| stream::StreamId::new_v7()).collect();
    let customer = stream::StreamId::new_v7();
    for order in &orders {
        let placed = [shop::OrderEvent::placed(customer, "brake-pad", 1)];
        store.append(*order, version::ExpectedVersion::NoStream, &placed).await?;
    }
    let history = wait::position(10)?;
    wait::high_water(&mut env.high_water(), history).await?;

    // Deploy: the table and the live projection. It starts after the history, as a projection whose
    // previous version had handled it would.
    env.pool
        .execute(
            "CREATE TABLE order_status (order_id uuid PRIMARY KEY, status_pos int8, status text)",
        )
        .await?;
    let live = store
        .subscription(pges::subscribe::subscription_name!("order-status.v1"))
        .category::<shop::OrderEvent>()
        .start(subscription::Start::Now)
        .waker(env.waker())
        .run_pg(OrderStatus)
        .spawn();
    for order in &orders[..4] {
        store.append(*order, version::ExpectedVersion::Any, &[shop::OrderEvent::Shipped]).await?;
    }
    wait::handled(&live, wait::position(14)?).await?;

    // The backfill replays the history up to the live projection's cursor, in four lanes by stream.
    let finished = store
        .backfill(
            pges::subscribe::subscription_name!("order-status.v1.history"),
            backfill::Until::Subscription(pges::subscribe::subscription_name!("order-status.v1")),
        )
        .category::<shop::OrderEvent>()
        .parallelism(pges::subscribe::lanes!(4))
        .run_pg(OrderStatus)
        .await?;
    println!("backfilled {} events up to position {}", finished.events, finished.until);

    let statuses: Vec<String> =
        sqlx::query_scalar("SELECT status FROM order_status WHERE order_id = ANY($1)")
            .bind(orders.iter().map(|order| order.as_uuid()).collect::<Vec<_>>())
            .fetch_all(&env.pool)
            .await?;
    let shipped = statuses.iter().filter(|status| *status == "shipped").count();
    ensure!(statuses.len() == 10 && shipped == 4, "unexpected statuses {statuses:?}");
    println!("every order has its newest status");

    live.shutdown().await?;
    Ok(())
}

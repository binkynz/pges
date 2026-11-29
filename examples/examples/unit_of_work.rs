//! A unit of work: appends to several streams and writes to your own tables, in one transaction. An order
//! reserves its stock and is placed together, or neither happens. Erasing a customer deletes its stream and its
//! email reservation together, with `UnitOfWork::delete_stream`.
//!
//! Run it with `cargo run -p pges-examples --example unit_of_work`.

use anyhow::{Result, ensure};
use sqlx::Executor as _;

use pges::core::{event::Event as _, stream, version};
use pges::postgres::{append, command, delete, load, read, store};
use pges_examples::{harness, shop};

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database.
pub async fn run() -> Result<()> {
    harness::run(unit_of_work).await
}

async fn unit_of_work(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    env.pool
        .execute("CREATE TABLE customer_emails (email text PRIMARY KEY, customer_id uuid NOT NULL)")
        .await?;
    let ann = stream::StreamRef::from_key(shop::CustomerEvent::CATEGORY, "C-1001").id;
    let mut work = store.begin().await?;
    sqlx::query("INSERT INTO customer_emails (email, customer_id) VALUES ('ann@example.com', $1)")
        .bind(ann.as_uuid())
        .execute(work.conn())
        .await?;
    let registered =
        [shop::CustomerEvent::Registered { name: "Ann".into(), email: "ann@example.com".into() }];
    work.append(ann, version::ExpectedVersion::NoStream, &registered).await?;
    work.commit().await?;

    let sku = shop::sku("brake-pad");
    let received = [shop::StockEvent::Received { quantity: 10 }];
    store.append(sku.clone(), version::ExpectedVersion::Any, &received).await?;

    let order = stream::StreamId::new_v7();
    let placed = place_order(store, order, ann, 3).await?;
    ensure!(placed == Ok(()), "the order was refused: {placed:?}");
    // Placing the same order again reserves stock, then finds the order placed: the reservation rolls back.
    let again = place_order(store, order, ann, 3).await?;
    ensure!(again == Err(Refused::AlreadyPlaced), "{again:?}");
    let too_many = place_order(store, stream::StreamId::new_v7(), ann, 20).await?;
    ensure!(too_many == Err(Refused::OutOfStock), "{too_many:?}");
    let available = store.load::<shop::Stock>(sku.id).await?.state().available;
    ensure!(available == 7, "expected 7 available, read {available}");

    // Erasing the customer: the stream and the row that names it go together, or neither does.
    let mut work = store.begin().await?;
    sqlx::query("DELETE FROM customer_emails WHERE customer_id = $1")
        .bind(ann.as_uuid())
        .execute(work.conn())
        .await?;
    work.delete_stream::<shop::CustomerEvent>(ann, delete::DeleteExpected::Any).await?;
    work.commit().await?;

    let reserved: i64 =
        sqlx::query_scalar("SELECT count(*) FROM customer_emails").fetch_one(&env.pool).await?;
    let loaded = store.load::<shop::Customer>(ann).await;
    ensure!(reserved == 0, "the reservation is still there");
    ensure!(
        matches!(loaded, Err(load::LoadError::Read(read::ReadError::StreamDeleted(_)))),
        "the customer's stream was not deleted: {loaded:?}"
    );
    println!("customer {ann} erased");
    Ok(())
}

/// Why an order is refused.
#[derive(Debug, PartialEq)]
enum Refused {
    OutOfStock,
    AlreadyPlaced,
}

/// Reserves stock and places the order in one unit of work, or does neither.
async fn place_order(
    store: &store::Store,
    order: stream::StreamId,
    customer: stream::StreamId,
    quantity: u32,
) -> Result<Result<(), Refused>> {
    // A refusal returns early, and dropping the unit of work rolls it back.
    let mut work = store.begin().await?;
    let reserve = |stock: &shop::Stock| shop::reserve(stock, quantity);
    match work.handle(shop::sku("brake-pad"), reserve).await {
        Err(command::HandleError::Rejected(_)) => return Ok(Err(Refused::OutOfStock)),
        reserved => reserved?,
    };
    let placed = [shop::OrderEvent::placed(customer, "brake-pad", quantity)];
    match work.append(order, version::ExpectedVersion::NoStream, &placed).await {
        Err(append::AppendError::Conflict { .. }) => return Ok(Err(Refused::AlreadyPlaced)),
        appended => appended?,
    };
    work.commit().await?;
    Ok(Ok(()))
}

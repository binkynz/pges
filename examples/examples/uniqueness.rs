//! Uniqueness across streams. A customer's stream is keyed by its customer number, so each number registers
//! once. An email address can change, so a table of your own reserves it, written in the unit of work that
//! appends the customer's events: a taken address is a clean domain error, and a change moves the row.
//!
//! Run it with `cargo run -p pges-examples --example uniqueness`.

use anyhow::{Result, bail, ensure};
use sqlx::{Executor as _, PgConnection};
use uuid::Uuid;

use pges::core::{event::Event as _, stream, version};
use pges::postgres::{append, store};
use pges_examples::{harness, shop};

/// Why a registration or a change is refused.
#[derive(Debug, PartialEq)]
enum Refused {
    NumberTaken,
    EmailTaken,
}

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database.
pub async fn run() -> Result<()> {
    harness::run(uniqueness).await
}

async fn uniqueness(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    env.pool
        .execute("CREATE TABLE customer_emails (email text PRIMARY KEY, customer_id uuid NOT NULL)")
        .await?;

    let Ok(ann) = register(store, "C-1001", "Ann", "Ann@Example.com").await? else {
        bail!("Ann's registration was refused");
    };
    let taken = register(store, "C-1002", "Bob", "ann@example.com").await?;
    ensure!(taken == Err(Refused::EmailTaken), "{taken:?}");
    let taken = register(store, "C-1001", "Ann", "ann@elsewhere.example").await?;
    ensure!(taken == Err(Refused::NumberTaken), "{taken:?}");

    // Ann moves to a new address, which frees the old one for Bob.
    let changed = change_email(store, ann, "ann@elsewhere.example").await?;
    ensure!(changed == Ok(()), "{changed:?}");
    let Ok(bob) = register(store, "C-1002", "Bob", "ann@example.com").await? else {
        bail!("Bob's registration was refused");
    };

    let rows: Vec<(String, Uuid)> =
        sqlx::query_as("SELECT email, customer_id FROM customer_emails ORDER BY email")
            .fetch_all(&env.pool)
            .await?;
    println!("{rows:?}");
    let expected = [("ann@elsewhere.example", ann), ("ann@example.com", bob)]
        .map(|(email, id)| (email.to_owned(), id.as_uuid()));
    ensure!(rows == expected, "unexpected reservations {rows:?}");
    Ok(())
}

async fn register(
    store: &store::Store,
    number: &str,
    name: &str,
    email: &str,
) -> Result<Result<stream::StreamId, Refused>> {
    let customer = stream::StreamRef::from_key(shop::CustomerEvent::CATEGORY, number);
    let id = customer.id;
    let email = email.to_lowercase();

    // A refusal returns early, and dropping the unit of work rolls it back.
    let mut work = store.begin().await?;
    if !reserve(work.conn(), &email, id).await? {
        return Ok(Err(Refused::EmailTaken));
    }
    let registered = [shop::CustomerEvent::Registered { name: name.into(), email }];
    let appended = work.append(customer, version::ExpectedVersion::NoStream, &registered).await;
    if let Err(append::AppendError::Conflict { .. }) = appended {
        return Ok(Err(Refused::NumberTaken));
    }
    appended?;
    work.commit().await?;
    Ok(Ok(id))
}

/// Reserves the new address, releases the old one and records the change, in one unit of work.
async fn change_email(
    store: &store::Store,
    id: stream::StreamId,
    email: &str,
) -> Result<Result<(), Refused>> {
    let email = email.to_lowercase();
    let mut work = store.begin().await?;
    let customer = work.load::<shop::Customer>(id).await?;
    if !reserve(work.conn(), &email, id).await? {
        return Ok(Err(Refused::EmailTaken));
    }
    sqlx::query("DELETE FROM customer_emails WHERE email = $1 AND customer_id = $2")
        .bind(&customer.state().email)
        .bind(id.as_uuid())
        .execute(work.conn())
        .await?;
    let changed = [shop::CustomerEvent::EmailChanged { email }];
    work.append(id, customer.expected(), &changed).await?;
    work.commit().await?;
    Ok(Ok(()))
}

/// Reserves `email` for `customer`; false when it is taken. A failed `INSERT` would abort the transaction,
/// and its commit would fail with `TransactionError::Aborted`, so a conflict inserts nothing instead.
async fn reserve(conn: &mut PgConnection, email: &str, customer: stream::StreamId) -> Result<bool> {
    let reserved: Option<String> = sqlx::query_scalar(
        "INSERT INTO customer_emails (email, customer_id) VALUES ($1, $2)
         ON CONFLICT DO NOTHING RETURNING email",
    )
    .bind(email)
    .bind(customer.as_uuid())
    .fetch_optional(conn)
    .await?;
    Ok(reserved.is_some())
}

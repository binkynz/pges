//! Commands: `Store::handle` loads an aggregate, asks a `decide` closure what the command does to it, and
//! appends the result at the version it loaded. Commands racing on one stream load and decide again after a
//! version conflict; a rejected command appends nothing; a command run again with its commit id returns the
//! commit it already made.
//!
//! Run it with `cargo run -p pges-examples --example commands`.

use anyhow::{Result, bail, ensure};

use pges::core::{commit, version};
use pges::postgres::{append, command};
use pges_examples::{harness, shop};

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database.
pub async fn run() -> Result<()> {
    harness::run(commands).await
}

async fn commands(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    let sku = shop::sku("brake-pad");
    let received = [shop::StockEvent::Received { quantity: 100 }];
    store.append(sku.clone(), version::ExpectedVersion::Any, &received).await?;

    // Three reservations race on one SKU. Each that loses a race loads the stock again and decides again,
    // so all three apply, one after the other.
    let id = sku.id;
    let racing: Vec<_> = (0..3)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                store.handle(id, |stock: &shop::Stock| shop::reserve(stock, 30)).await
            })
        })
        .collect();
    for reservation in racing {
        let handled = reservation.await??;
        println!("reserved 30, the stock now at {:?}", handled.version().map(|v| v.get()));
    }

    // 10 are left: the command is rejected and appends nothing.
    match store.handle(sku.id, |stock: &shop::Stock| shop::reserve(stock, 30)).await {
        Err(command::HandleError::Rejected(refused)) => println!("rejected: {refused}"),
        other => bail!("expected a rejection, got {other:?}"),
    }

    // A command with a commit id can run again, for example after a lost connection left its outcome
    // unknown: the second run returns the first run's commit and appends nothing.
    let commit_id = commit::CommitId::generate();
    for expected in [append::Outcome::Appended, append::Outcome::Deduplicated] {
        let handled = store
            .handle(sku.id, |stock: &shop::Stock| shop::reserve(stock, 5))
            .commit_id(commit_id)
            .await?;
        let command::Handled::Committed { result, .. } = handled else {
            bail!("the reservation appended nothing");
        };
        println!("reserved 5 in commit {}: {:?}", result.commit_id, result.outcome);
        ensure!(result.outcome == expected, "expected {expected:?}");
    }

    let stock = store.load::<shop::Stock>(sku.id).await?;
    println!("{} available", stock.state().available);
    ensure!(stock.state().available == 5, "expected 5 available");
    Ok(())
}

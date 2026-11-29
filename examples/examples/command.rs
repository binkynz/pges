//! Commands: `Store::handle` loads an aggregate, asks a `decide` closure what the command does to it, and
//! appends the result at the version it loaded. Commands racing on one stream are loaded and decided again
//! after a version conflict; a rejected command appends nothing; a command run again with its commit id
//! returns the commit it already made.
//!
//! Run it with `cargo run -p pges-examples --example command`. It creates a scratch database and drops it at
//! the end: on the server named by `PGES_TEST_DATABASE_URL` or `DATABASE_URL`, or else on PostgreSQL 18 from
//! `pges-testing` (the local `pg-up` cluster, or Docker).

use std::fmt;

use anyhow::{Result, bail, ensure};

use pges::core::{aggregate, commit, event::Event as _, stream};
use pges::postgres::{admin, append, command, store};
use pges_examples::database;

#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "accounts")]
enum AccountEvent {
    #[event(name = "account.deposited")]
    Deposited { amount: u64 },
    #[event(name = "account.withdrawn")]
    Withdrawn { amount: u64 },
}

#[derive(Debug, Default)]
struct Account {
    balance: u64,
}

impl aggregate::Aggregate for Account {
    type Event = AccountEvent;

    fn apply(&mut self, event: &AccountEvent) {
        match event {
            AccountEvent::Deposited { amount } => self.balance += amount,
            AccountEvent::Withdrawn { amount } => self.balance -= amount,
        }
    }
}

/// Why a withdrawal is refused.
#[derive(Debug)]
struct InsufficientFunds {
    balance: u64,
}

impl fmt::Display for InsufficientFunds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the balance is only {}", self.balance)
    }
}

impl std::error::Error for InsufficientFunds {}

/// The command's decision: what withdrawing `amount` does to the account.
fn withdraw(account: &Account, amount: u64) -> Result<Vec<AccountEvent>, InsufficientFunds> {
    if account.balance < amount {
        return Err(InsufficientFunds {
            balance: account.balance,
        });
    }

    Ok(vec![AccountEvent::Withdrawn { amount }])
}

#[tokio::main]
async fn main() -> Result<()> {
    pges_examples::init_logging();
    run().await
}

/// Runs the example in a scratch database.
pub async fn run() -> Result<()> {
    let db = database::Database::create().await?;
    let result = commands(&db).await;
    db.cleanup().await?;
    result
}

async fn commands(db: &database::Database) -> Result<()> {
    let pool = db.pool().await?;
    let mut config = store::StoreConfig::new(pges::core::store_name!("bank"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(store::StoreDefinition::default());
    let store = store::Store::open(pool.clone(), config).await?;
    store
        .admin()
        .register_category(AccountEvent::CATEGORY, admin::CategoryConfig::default())
        .await?;

    let account = stream::StreamId::new_v7();
    store
        .handle(account, |_: &Account| {
            Ok::<_, InsufficientFunds>(vec![AccountEvent::Deposited { amount: 100 }])
        })
        .await?;

    // Three withdrawals race on one account. Each one that loses a race loads the account again and decides
    // again, so all three apply, one after the other.
    let withdrawals: Vec<_> = (0..3)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .handle(account, |account: &Account| withdraw(account, 30))
                    .await
            })
        })
        .collect();
    for withdrawal in withdrawals {
        let handled = withdrawal.await??;
        println!(
            "withdrew 30; the account is at version {:?}",
            handled.version()
        );
    }

    // The balance is 10 now: the command is rejected and appends nothing.
    match store
        .handle(account, |account: &Account| withdraw(account, 30))
        .await
    {
        Err(command::HandleError::Rejected(refused)) => println!("rejected: {refused}"),
        other => bail!("expected a rejection, got {other:?}"),
    }

    // A command with a commit id can be run again, for example after a lost connection left its outcome
    // unknown: the second run returns the first run's commit and appends nothing.
    let commit_id = commit::CommitId::generate();
    for expected in [append::Outcome::Appended, append::Outcome::Deduplicated] {
        let handled = store
            .handle(account, |account: &Account| withdraw(account, 5))
            .commit_id(commit_id)
            .await?;
        let command::Handled::Committed { result, .. } = handled else {
            bail!("the withdrawal appended nothing");
        };
        println!(
            "withdrew 5 in commit {}: {:?}",
            result.commit_id, result.outcome
        );
        ensure!(result.outcome == expected, "expected {expected:?}");
    }

    let loaded = store.load::<Account>(account).await?;
    println!("balance: {}", loaded.state().balance);
    ensure!(loaded.state().balance == 5, "expected a balance of 5");

    pool.close().await;
    Ok(())
}

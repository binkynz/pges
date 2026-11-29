//! Quickstart: the README's quick start, with the sequencer in the same process. One aggregate, one command
//! through `Store::handle`, and one projection through `run_pg`.
//!
//! Run it with `cargo run -p pges-examples --example quickstart`. Like every example, it creates a scratch
//! database and drops it, with its replication slot, at the end: on the server named by
//! `PGES_TEST_DATABASE_URL` or `DATABASE_URL`, or else on PostgreSQL 18 from `pges-testing` (the local `pg-up`
//! cluster, or Docker). The logical source needs `wal_level = logical` and a role with `REPLICATION`.

use std::fmt;

use anyhow::{Result, ensure};
use sqlx::PgConnection;
use tokio::sync::oneshot;

use pges::core::{aggregate, event::Event as _, stream};
use pges::postgres::{admin, command, store};
use pges::replication::config;
use pges::sequencer::{logical, sequencer};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    waker,
};
use pges_examples::{database, wait};

/// One enum per category. Each variant is one event type; `name` is what is stored.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "accounts")]
enum AccountEvent {
    #[event(name = "account.opened")]
    Opened { owner: String },
    #[event(name = "account.deposited")]
    Deposited { amount: u32 },
}

/// The aggregate: state folded from one account's events.
#[derive(Debug, Default)]
struct Account {
    open: bool,
}

impl aggregate::Aggregate for Account {
    type Event = AccountEvent;

    fn apply(&mut self, event: &AccountEvent) {
        if let AccountEvent::Opened { .. } = event {
            self.open = true;
        }
    }
}

#[derive(Debug)]
struct ZeroDeposit;

impl fmt::Display for ZeroDeposit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a deposit must be more than zero")
    }
}

impl std::error::Error for ZeroDeposit {}

/// The command's decision. The first deposit also opens the account.
fn deposit(account: &Account, owner: &str, amount: u32) -> Result<Vec<AccountEvent>, ZeroDeposit> {
    if amount == 0 {
        return Err(ZeroDeposit);
    }

    let mut events = Vec::new();
    if !account.open {
        events.push(AccountEvent::Opened {
            owner: owner.into(),
        });
    }
    events.push(AccountEvent::Deposited { amount });
    Ok(events)
}

/// The projection. It writes through `tx`, the transaction that also moves its cursor.
struct Balances;

impl handler::PgHandler for Balances {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<AccountEvent>() {
            let event = event?;
            if let AccountEvent::Deposited { amount } = &event.event {
                sqlx::query(
                    "INSERT INTO balances (account_id, balance) VALUES ($1, $2)
                     ON CONFLICT (account_id) DO UPDATE SET balance = balances.balance + $2",
                )
                .bind(event.stream_id.as_uuid())
                .bind(i64::from(*amount))
                .execute(&mut *tx)
                .await?;
            }
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    pges_examples::init_logging();
    run().await
}

/// Runs the example in a scratch database.
pub async fn run() -> Result<()> {
    let db = database::Database::create().await?;
    let result = quickstart(&db).await;
    db.cleanup().await?;
    result
}

async fn quickstart(db: &database::Database) -> Result<()> {
    let pool = db.pool().await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS balances (account_id uuid PRIMARY KEY, balance int8 NOT NULL)",
    )
    .execute(&pool)
    .await?;

    let mut config = store::StoreConfig::new(pges::core::store_name!("bank"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(store::StoreDefinition::default());
    let store = store::Store::open(pool.clone(), config).await?;
    let admin = store.admin();
    admin
        .register_category(AccountEvent::CATEGORY, admin::CategoryConfig::default())
        .await?;
    admin.maintain().await?;

    // The README runs `pges-sequencer bootstrap` and `pges-sequencer` instead. The slot must exist before the
    // first append, or it would never deliver that append.
    let sequencer_pool = db.pool().await?;
    let replication = config::Config::from_url(db.url())?;
    let mut source = logical::LogicalSource::new(
        sequencer_pool.clone(),
        replication,
        logical::LogicalConfig::default(),
    );
    source.bootstrap().await?;
    let sequencer = sequencer::Sequencer::new(
        sequencer_pool.clone(),
        source,
        sequencer::SequencerConfig::default(),
    );
    let watch = sequencer.watch();
    let (stop_sequencer, sequencer_stopped) = oneshot::channel::<()>();
    let sequencing = tokio::spawn(sequencer.run(async {
        let _ = sequencer_stopped.await;
    }));

    let balances = store
        .subscription(pges::subscribe::subscription_name!("balances.v1"))
        .category::<AccountEvent>()
        .start(subscription::Start::Beginning)
        .waker(waker::inproc::InprocWaker::new(
            watch.high_water(store.store_id()),
        ))
        .run_pg(Balances)
        .spawn();

    let account = stream::StreamId::new_v7();
    store
        .handle(account, |state: &Account| deposit(state, "ana", 100))
        .await?;

    // A rejected command appends nothing.
    let rejected = store
        .handle(account, |state: &Account| deposit(state, "ana", 0))
        .await;
    ensure!(
        matches!(rejected, Err(command::HandleError::Rejected(ZeroDeposit))),
        "expected a rejection, got {rejected:?}"
    );

    // The first deposit appended two events, at positions 1 and 2.
    let status = wait::handled(&balances, wait::position(2)?).await?;
    println!("the projection is at position {}", status.position);

    let (balance,): (i64,) = sqlx::query_as("SELECT balance FROM balances WHERE account_id = $1")
        .bind(account.as_uuid())
        .fetch_one(&pool)
        .await?;
    println!("balance: {balance}");
    ensure!(balance == 100, "expected a balance of 100, read {balance}");

    balances.shutdown().await?;
    let _ = stop_sequencer.send(());
    sequencing.await??;

    sequencer_pool.close().await;
    pool.close().await;
    Ok(())
}

//! Builds a database with the pges release this crate pins, for the upgrade job in CI: a store with the
//! outbox, a category, two commits on one stream, sequenced, and a `run_pg` subscription that handled both.
//! `crates/pges/tests/upgrade.rs` then runs the code in this repository on the same database.
//!
//! Run it with `DATABASE_URL` set to an empty database.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use sqlx::{Executor, PgConnection, PgPool};
use tokio::sync::oneshot;

use pges::core::{event::Event as _, stream, version};
use pges::postgres::{admin, store};
use pges::sequencer::{outbox, sequencer};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    waker,
};

/// The same type as in `crates/pges/tests/upgrade.rs`.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.opened")]
    Opened { title: String },
    #[event(name = "job.done")]
    Done,
}

/// The stream both sides append to.
const STREAM: sqlx::types::Uuid =
    sqlx::types::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001);

const LIMIT: Duration = Duration::from_secs(30);

/// Records each handled position in `upgrade_seen`, in the batch's transaction.
struct Seen;

impl handler::PgHandler for Seen {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<JobEvent>() {
            let event = event?;
            sqlx::query("INSERT INTO upgrade_seen (position) VALUES ($1)")
                .bind(event.position.to_i64())
                .execute(&mut *tx)
                .await?;
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let url = std::env::var("DATABASE_URL").context("set DATABASE_URL")?;
    let pool = PgPool::connect(&url).await?;

    let mut config = store::StoreConfig::new(pges::core::store_name!("upgrade"));
    let mut definition = store::StoreDefinition::default();
    definition.outbox = store::Outbox::Enabled;
    config.migrate = store::AutoMigrate::CreateOrMigrate(definition);
    let store = store::Store::open(pool.clone(), config).await?;
    store
        .admin()
        .register_category(JobEvent::CATEGORY, admin::CategoryConfig::default())
        .await?;
    store.admin().maintain().await?;
    pool.execute("CREATE TABLE upgrade_seen (position int8 PRIMARY KEY)")
        .await?;

    let stream_id = stream::StreamId::from_uuid(STREAM);
    store
        .append(
            stream_id,
            version::ExpectedVersion::NoStream,
            &[JobEvent::Opened {
                title: "first".into(),
            }],
        )
        .await?;
    store
        .append(
            stream_id,
            version::ExpectedVersion::Exact(pges::core::version!(1)),
            &[JobEvent::Done],
        )
        .await?;

    let source = outbox::OutboxSource::new(pool.clone(), outbox::OutboxConfig::default());
    let sequencer =
        sequencer::Sequencer::new(pool.clone(), source, sequencer::SequencerConfig::default());
    let watch = sequencer.watch();
    let (stop, stopped) = oneshot::channel::<()>();
    let sequencing = tokio::spawn(sequencer.run(async {
        let _ = stopped.await;
    }));

    let seen = store
        .subscription(pges::subscribe::subscription_name!("upgrade-seen"))
        .category::<JobEvent>()
        .start(subscription::Start::Beginning)
        .waker(waker::inproc::InprocWaker::new(
            watch.high_water(store.store_id()),
        ))
        .run_pg(Seen)
        .spawn();
    let mut status = seen.status_changes();
    let handled = tokio::time::timeout(
        LIMIT,
        status.wait_for(|status| {
            status.position >= pges::core::position!(2)
                || matches!(status.state, subscription::State::Stopped)
        }),
    )
    .await
    .context("the subscription did not handle both commits")?
    .context("the subscription is gone")?
    .position;
    drop(status);
    if handled < pges::core::position!(2) {
        bail!("the subscription stopped at position {handled}");
    }

    seen.shutdown().await?;
    let _ = stop.send(());
    sequencing.await??;
    pool.close().await;
    Ok(())
}

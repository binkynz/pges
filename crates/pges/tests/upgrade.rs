//! Runs this code on a database the previous release built (`ci/upgrade`): migrate, read, append, sequence
//! and subscribe. Ignored by `cargo test`; the upgrade job in CI runs it with `--ignored` and
//! `PGES_UPGRADE_DATABASE_URL` set to that database.

#![cfg(all(
    feature = "derive",
    feature = "wake-inproc",
    feature = "sequencer-outbox"
))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt as _;
use sqlx::{PgConnection, PgPool};
use tokio::sync::oneshot;

use pges::core::{stream, version};
use pges::postgres::{migrate, store};
use pges::sequencer::{outbox, sequencer};
use pges::subscribe::{
    batch, handler,
    subscription::{self, StoreExt},
    waker,
};

/// The same type as in `ci/upgrade/src/main.rs`.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.opened")]
    Opened { title: String },
    #[event(name = "job.done")]
    Done,
}

const STREAM: sqlx::types::Uuid =
    sqlx::types::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001);

const LIMIT: Duration = Duration::from_secs(30);

/// Records each handled position in `upgrade_seen`, as the previous release's handler did.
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

#[tokio::test]
#[ignore = "needs a database the previous release built; the upgrade job in CI runs it"]
async fn this_release_runs_on_a_database_of_the_previous_one() -> Result<()> {
    let url = std::env::var("PGES_UPGRADE_DATABASE_URL")
        .context("set PGES_UPGRADE_DATABASE_URL to a database ci/upgrade built")?;
    let pool = PgPool::connect(&url).await?;

    let mut config = store::StoreConfig::new(pges::core::store_name!("upgrade"));
    let mut definition = store::StoreDefinition::default();
    definition.outbox = store::Outbox::Enabled;
    config.migrate = store::AutoMigrate::CreateOrMigrate(definition);
    let store = store::Store::open(pool.clone(), config).await?;
    let mut conn = pool.acquire().await?;
    assert_eq!(
        migrate::schema_behind(&mut conn, migrate::Scopes::AllStores).await?,
        None
    );
    assert_eq!(
        migrate::crate_too_old(&mut conn, migrate::Scopes::AllStores).await?,
        None
    );
    drop(conn);

    let stream_id = stream::StreamId::from_uuid(STREAM);
    let events: Vec<JobEvent> = store
        .read_stream::<JobEvent>(stream_id, version::Version::FIRST)
        .map_ok(|event| event.event)
        .try_collect()
        .await?;
    assert_eq!(
        events,
        [
            JobEvent::Opened {
                title: "first".into()
            },
            JobEvent::Done
        ]
    );
    store
        .append(
            stream_id,
            version::ExpectedVersion::Exact(pges::core::version!(2)),
            &[JobEvent::Opened {
                title: "second".into(),
            }],
        )
        .await?;

    // The sequencer resumes from the previous release's token, the subscription from its cursor.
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
            status.position >= pges::core::position!(3)
                || matches!(status.state, subscription::State::Stopped)
        }),
    )
    .await
    .context("the subscription did not handle the new commit")??
    .position;
    drop(status);
    ensure!(
        handled == pges::core::position!(3),
        "the subscription stopped at position {handled}"
    );

    seen.shutdown().await?;
    let _ = stop.send(());
    sequencing.await??;
    let seen: Vec<i64> = sqlx::query_scalar("SELECT position FROM upgrade_seen ORDER BY position")
        .fetch_all(&pool)
        .await?;
    assert_eq!(seen, [1, 2, 3], "each position handled once");
    pool.close().await;
    Ok(())
}

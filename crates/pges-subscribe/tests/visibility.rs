//! A log row whose commit is not visible yet. A source can sequence a commit while its writer still waits
//! for a synchronous standby, so the commit is flushed but not visible on the primary. Here the commit is
//! held in an open transaction and its log row written by hand. A listed `run_pg` subscription must not
//! skip it, and a store-wide one must not fail `Corrupt`: both read the page again until it is visible.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    num::NonZeroU32,
    sync::{Mutex, OnceLock},
    time::Duration,
};

use anyhow::{Result, bail};
use sqlx::Connection;

use pges_core::{category, interval, non_empty, stream, version};
use pges_postgres::{store, unit_of_work};
use pges_subscribe::{subscription::StoreExt, subscription_name, waker::recheck};

use common::{Cat, Fixture, JobEvent, Recorder};

#[tokio::test]
async fn a_log_row_whose_commit_is_not_visible_yet_is_read_again() -> Result<()> {
    capture();
    let f = Fixture::new(store::Outbox::Disabled).await?;
    let job = stream::StreamId::new_v7();
    f.append(Cat::Jobs, job, 1).await?;
    f.sequence_all().await?;

    let listed = common::Running::spawn(
        f.store
            .subscription(subscription_name!("listed"))
            .categories(non_empty![category!("jobs")])
            .lease(interval!(400 ms))
            .retry_interval(interval!(20 ms))
            .waker(recheck::Recheck::every(interval!(5 ms)))
            .run_pg(Recorder::new("listed")),
    );
    let all = common::Running::spawn(
        f.store
            .subscription(subscription_name!("all"))
            .all_categories()
            .batch_size(NonZeroU32::new(10).unwrap())
            .lease(interval!(400 ms))
            .retry_interval(interval!(20 ms))
            .waker(recheck::Recheck::every(interval!(5 ms)))
            .run_pg(Recorder::new("all")),
    );
    listed.wait_position(1).await?;
    all.wait_position(1).await?;

    // The held commit, then one after it that is visible at once, both sequenced.
    let mut held = f.pool.acquire().await?.detach();
    let mut tx = held.begin().await?;
    let mut work = unit_of_work::UnitOfWork::wrap(&f.store, &mut tx);
    let invisible = work
        .append(
            job,
            version::ExpectedVersion::Any,
            &[JobEvent::Noted { n: 1 }],
        )
        .await?
        .commit_id;
    work.finish().await?;
    // Another stream: the held transaction keeps its stream's row locked.
    let after = f
        .append(Cat::Jobs, stream::StreamId::new_v7(), 1)
        .await?
        .commit_id;
    let jobs = f.id(Cat::Jobs).get();
    sqlx::query(
        "INSERT INTO es.log (last_position, commit_id, category_id, event_count)
         VALUES (2, $1, $3, 1), (3, $2, $3, 1)",
    )
    .bind(invisible.as_uuid())
    .bind(after.as_uuid())
    .bind(jobs)
    .execute(&f.pool)
    .await?;

    // Each subscription either waits at position 2, or skips it (listed) or stops (store-wide).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if read_again("Listed", 2) && read_again("All", 2) {
            break;
        }
        if f.delivered("listed").await?.iter().any(|(p, _)| *p == 3) {
            bail!("the listed subscription skipped the commit that was not visible yet");
        }
        if all.handle.is_finished() {
            bail!(
                "the store-wide subscription stopped: {:?}",
                all.handle.join().await
            );
        }
        if tokio::time::Instant::now() > deadline {
            bail!("the subscriptions neither waited nor skipped");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Longer than the lease: the waits renew it.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(f.cursor("listed").await?, Some(1));
    assert_eq!(f.cursor("all").await?, Some(1));

    tx.commit().await?;
    held.close().await?;
    listed.wait_position(3).await?;
    all.wait_position(3).await?;
    let expected = vec![(1, jobs), (2, jobs), (3, jobs)];
    assert_eq!(f.delivered("listed").await?, expected);
    assert_eq!(f.delivered("all").await?, expected);

    listed.stop().await?;
    all.stop().await?;
    f.finish().await
}

/// Whether a reader of `scope` reported that it reads the page at `position` again.
fn read_again(scope: &str, position: u64) -> bool {
    EVENTS
        .lock()
        .unwrap()
        .iter()
        .any(|(s, p)| s == scope && *p == position)
}

/// The `scope` and `position` of every event that has both, from every thread.
static EVENTS: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

fn capture() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        use tracing_subscriber::layer::SubscriberExt as _;
        let subscriber = tracing_subscriber::registry().with(Capture);
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
}

struct Capture;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        #[derive(Default)]
        struct Fields {
            scope: Option<String>,
            position: Option<u64>,
        }
        impl tracing::field::Visit for Fields {
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == "position" {
                    self.position = Some(value);
                }
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "scope" {
                    self.scope = Some(format!("{value:?}"));
                }
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        if let (Some(scope), Some(position)) = (fields.scope, fields.position) {
            EVENTS.lock().unwrap().push((scope, position));
        }
    }
}

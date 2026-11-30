//! The relay handler: mapped batches reach the sink, sink errors keep their class, and a real
//! subscription delivers every stream's events in version order.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sqlx::Executor;
use uuid::Uuid;

use common::recovery;
use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_postgres::{admin, store};
use pges_relay::{map, message, sink, wire};
use pges_subscribe::{
    batch,
    handler::{self, Handler as _},
    subscription::{self, StoreExt as _},
    subscription_name,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.noted")]
    Noted { n: u32 },
}

const JOBS: category::CategoryName = pges_core::category!("jobs");

fn record(position: u64, stream_id: stream::StreamId, version: u64) -> batch::RawRecorded {
    batch::RawRecorded::Event(batch::RawEvent::for_tests(
        position::Position::new(position).unwrap(),
        stream_id,
        JOBS,
        category::CategoryId::new(1),
        version::Version::new(version).unwrap(),
        commit::CommitId::generate(),
        metadata::Metadata::default(),
        "job.noted",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(br#"{"n":1}"#),
    ))
}

fn batch_of(records: Vec<batch::RawRecorded>) -> batch::Batch {
    batch::Batch::for_tests(records, event::OnUnknown::Fail)
}

fn error() -> handler::BoxError {
    "broker down".into()
}

#[tokio::test]
async fn relay_publishes_mapped_batch() {
    let (a, b) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    let batch = batch_of(vec![record(1, a, 1), record(2, b, 1), record(3, a, 2)]);
    let memory = sink::Memory::new();
    let mut relay = pges_relay::Relay::new(map::Raw::new(), memory.clone());

    relay.handle(&batch).await.unwrap();

    let published = memory.published();
    let ids: Vec<wire::MessageId> = published.iter().map(message::OutboundMessage::id).collect();
    let v = |n| version::Version::new(n).unwrap();
    assert_eq!(
        ids,
        [
            wire::MessageId::event(JOBS, a, v(1)),
            wire::MessageId::event(JOBS, b, v(1)),
            wire::MessageId::event(JOBS, a, v(2)),
        ]
    );
    assert_eq!(relay.sink().published().len(), 3);
    let (_, sink) = relay.into_parts();
    assert_eq!(sink.published(), published);
}

#[tokio::test]
async fn empty_batch_skips_sink() {
    /// A sink that must not be called.
    struct Never;
    impl sink::Sink for Never {
        async fn publish(
            &mut self,
            _: &[message::OutboundMessage],
        ) -> Result<(), sink::PublishError> {
            panic!("the sink was called for an empty message list");
        }
    }

    /// Maps every batch to no messages.
    struct Nothing;
    impl map::Mapper for Nothing {
        fn messages(
            &mut self,
            _: &batch::Batch,
        ) -> Result<Vec<message::OutboundMessage>, map::MapError> {
            Ok(Vec::new())
        }
    }

    let batch = batch_of(vec![record(1, stream::StreamId::new_v7(), 1)]);
    pges_relay::Relay::new(Nothing, Never)
        .handle(&batch)
        .await
        .unwrap();
}

#[tokio::test]
async fn transient_sink_error_is_transient() {
    let memory = sink::Memory::new();
    memory.fail_after(1, sink::PublishError::Transient(error()));
    let a = stream::StreamId::new_v7();
    let batch = batch_of(vec![record(1, a, 1), record(2, a, 2)]);

    let result = pges_relay::Relay::new(map::Raw::new(), memory.clone())
        .handle(&batch)
        .await;

    assert!(
        matches!(result, Err(handler::HandlerError::Transient(_))),
        "{result:?}"
    );
    assert_eq!(
        memory.published().len(),
        1,
        "gapless: nothing after the failure"
    );
}

#[tokio::test]
async fn fatal_sink_error_is_fatal() {
    let memory = sink::Memory::new();
    memory.fail_after(0, sink::PublishError::Fatal(error()));
    let batch = batch_of(vec![record(1, stream::StreamId::new_v7(), 1)]);

    let result = pges_relay::Relay::new(map::Raw::new(), memory.clone())
        .handle(&batch)
        .await;

    assert!(
        matches!(result, Err(handler::HandlerError::Fatal(_))),
        "{result:?}"
    );
    assert!(memory.published().is_empty());
}

/// Gives the next unsequenced commits positions, as the sequencer would.
async fn sequence_all(pool: &sqlx::PgPool) -> Result<()> {
    let mut tx = pool.begin().await?;
    tx.execute("LOCK TABLE es.log IN EXCLUSIVE MODE").await?;
    let rows: Vec<(Uuid, i32, i16)> = sqlx::query_as(
        "SELECT c.commit_id, c.category_id, c.event_count FROM es.commits c
         WHERE NOT EXISTS (SELECT 1 FROM es.log l WHERE l.commit_id = c.commit_id)
         ORDER BY c.commit_id",
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut last: i64 = sqlx::query_scalar("SELECT coalesce(max(last_position), 0) FROM es.log")
        .fetch_one(&mut *tx)
        .await?;
    let (mut positions, mut commits, mut categories, mut counts) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (commit_id, category_id, event_count) in &rows {
        last += i64::from(*event_count);
        positions.push(last);
        commits.push(*commit_id);
        categories.push(*category_id);
        counts.push(*event_count);
    }
    sqlx::query(
        "INSERT INTO es.log (last_position, commit_id, category_id, event_count)
         SELECT * FROM unnest($1::int8[], $2::uuid[], $3::int4[], $4::int2[])",
    )
    .bind(&positions)
    .bind(&commits)
    .bind(&categories)
    .bind(&counts)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_to_end_with_subscription() -> Result<()> {
    let name = pges_core::store_name!("es");
    let db = pges_testing::TestDb::new().await?;
    let mut conn = db.connect().await?;
    pges_testing::create_store(
        &mut conn,
        &name,
        &pges_testing::definition(store::Outbox::Disabled),
    )
    .await?;
    let pool = db.pool().await?;
    let admin = admin::Admin::new(pool.clone(), name.clone());
    admin
        .register_category(
            <JobEvent as event::Event>::CATEGORY,
            admin::CategoryConfig::default(),
        )
        .await?;
    admin.maintain().await?;
    let store = store::Store::open(pool.clone(), store::StoreConfig::new(name)).await?;
    store.register::<JobEvent>().await?;

    let streams: Vec<stream::StreamId> = (0..3).map(|_| stream::StreamId::new_v7()).collect();
    for n in 0..5 {
        for id in &streams {
            store
                .append(*id, version::ExpectedVersion::Any, &[JobEvent::Noted { n }])
                .await?;
        }
    }
    sequence_all(&pool).await?;

    let memory = sink::Memory::new();
    let subscription = store
        .subscription(subscription_name!("relay"))
        .all_categories()
        .batch_size(std::num::NonZeroU32::new(4).unwrap())
        .run(pges_relay::Relay::new(map::Raw::new(), memory.clone()));
    let errors = recovery::track(subscription.status(), |status| match &status.state {
        subscription::State::Recovering(error) => Some(recovery::report(&**error)),
        _ => None,
    });
    let running = subscription.spawn();

    tokio::time::timeout(Duration::from_secs(20), async {
        while memory.published().len() < 15 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("waiting for 15 messages")?;
    running.shutdown().await?;
    let errors = errors.lock().unwrap().clone();
    ensure!(
        errors.is_empty(),
        "the relay recovered from errors: {errors:?}"
    );

    let mut versions: BTreeMap<stream::StreamId, Vec<u64>> = BTreeMap::new();
    for message in memory.published() {
        let message::Body::Event { version, .. } = message.body else {
            anyhow::bail!("not an event: {message:?}");
        };
        versions
            .entry(message.stream_id)
            .or_default()
            .push(version.get());
    }
    ensure!(versions.len() == 3, "streams: {versions:?}");
    for (id, seen) in &versions {
        ensure!(*seen == [1, 2, 3, 4, 5], "versions of {id}: {seen:?}");
    }

    store.pool().close().await;
    pool.close().await;
    db.cleanup().await
}

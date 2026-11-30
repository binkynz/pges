//! Ordering under random inputs, without a broker. The relay, over arbitrary interleavings of streams cut into
//! arbitrary batches with sink failures part-way through, publishes each stream's versions without a gap,
//! and a consumer with `Dedupe` applies each exactly once. `Dedupe`, over arbitrary at-least-once delivery
//! sequences (repeated runs, late old versions, a deletion anywhere), applies a gap-free prefix of each
//! stream's versions and nothing after its deletion.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use serde::{Deserialize, Serialize};

use common::memory;
use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{dedupe, map, message, relay, sink, wire};
use pges_subscribe::{batch, handler::Handler as _};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.noted")]
    Noted { n: u64 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_jobs")]
enum PublicJob {
    #[event(name = "public.job_noted")]
    Noted { n: u64 },
}

const JOBS: category::CategoryName = pges_core::category!("jobs");

/// The most streams in a case.
const MAX_STREAMS: usize = 4;

/// The most events per stream in a case.
const MAX_EVENTS: u64 = 6;

/// One stream of the generated log: its event count, and whether it ends with its deletion.
#[derive(Debug, Clone)]
struct StreamPlan {
    events: u64,
    end: End,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Open,
    Deleted,
}

#[derive(Debug, Clone, Copy)]
enum Mapping {
    Raw,
    Typed,
}

/// How a batch is cut and whether its first publish fails after some of its messages.
#[derive(Debug, Clone)]
struct BatchPlan {
    size: usize,
    fail_after: Option<usize>,
}

fn stream_plan() -> impl Strategy<Value = StreamPlan> {
    (
        0..=MAX_EVENTS,
        prop_oneof![Just(End::Open), Just(End::Deleted)],
    )
        .prop_map(|(events, end)| StreamPlan { events, end })
}

fn batch_plan() -> impl Strategy<Value = BatchPlan> {
    (1..=5_usize, prop::option::of(0..=6_usize))
        .prop_map(|(size, fail_after)| BatchPlan { size, fail_after })
}

/// The log: each stream's records in version order, then its deletion, interleaved by `picks`.
fn log(streams: &[(stream::StreamId, StreamPlan)], picks: &[u8]) -> Vec<batch::RawRecorded> {
    let mut next: Vec<u64> = vec![1; streams.len()];
    let mut records = Vec::new();
    let mut pick = picks.iter().copied().cycle();
    loop {
        let open: Vec<usize> = (0..streams.len())
            .filter(|&i| remaining(&streams[i].1, next[i]))
            .collect();
        if open.is_empty() {
            return records;
        }
        let i = open[usize::from(pick.next().unwrap_or(0)) % open.len()];
        let (stream_id, plan) = &streams[i];
        let position = position::Position::new(records.len() as u64 + 1).unwrap();
        records.push(if next[i] <= plan.events {
            job(position, *stream_id, next[i])
        } else {
            batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
                position,
                stream_id: *stream_id,
                category: JOBS,
            })
        });
        next[i] += 1;
    }
}

/// Whether the stream has a record left after `next - 1` were written.
fn remaining(plan: &StreamPlan, next: u64) -> bool {
    next <= plan.events || (next == plan.events + 1 && plan.end == End::Deleted)
}

fn job(position: position::Position, stream_id: stream::StreamId, v: u64) -> batch::RawRecorded {
    batch::RawRecorded::Event(batch::RawEvent::for_tests(
        position,
        stream_id,
        JOBS,
        category::CategoryId::new(1),
        version::Version::new(v).unwrap(),
        commit::CommitId::generate(),
        metadata::Metadata::default(),
        "job.noted",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from(format!(r#"{{"n":{v}}}"#)),
    ))
}

/// What the broker received, in order, with each failing publish's accepted prefix and its retry.
fn relay_log(
    records: Vec<batch::RawRecorded>,
    batches: &[BatchPlan],
    mapping: Mapping,
) -> Vec<message::OutboundMessage> {
    let sink = memory::MemorySink::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut records = records.into_iter().peekable();
    let mut plans = batches.iter().cycle();

    runtime.block_on(async {
        match mapping {
            Mapping::Raw => {
                let mut relay = relay::Relay::new(sink.clone(), map::Raw::new());
                while records.peek().is_some() {
                    publish(&mut relay, &sink, &mut records, plans.next().unwrap()).await;
                }
            }
            Mapping::Typed => {
                let mapper = map::Typed::new().map::<JobEvent, PublicJob>(|e| {
                    let JobEvent::Noted { n } = e.event;
                    Some(PublicJob::Noted { n })
                });
                let mut relay = relay::Relay::new(sink.clone(), mapper);
                while records.peek().is_some() {
                    publish(&mut relay, &sink, &mut records, plans.next().unwrap()).await;
                }
            }
        }
    });

    sink.published()
}

/// Handles the next batch as a subscription does: retried from its start until the handler returns `Ok`.
async fn publish<M: map::Mapper>(
    relay: &mut relay::Relay<memory::MemorySink, M>,
    sink: &memory::MemorySink,
    records: &mut impl Iterator<Item = batch::RawRecorded>,
    plan: &BatchPlan,
) {
    let batch = batch::Batch::for_tests(records.take(plan.size).collect(), event::OnUnknown::Fail);
    if let Some(n) = plan.fail_after {
        sink.fail_after(n, sink::SinkError::Transient("injected".into()));
    }
    while relay.handle(&batch).await.is_err() {}
}

fn version_of(message: &message::OutboundMessage) -> u64 {
    let (_, value) = message
        .headers
        .iter()
        .find(|(name, _)| *name == wire::VERSION)
        .unwrap();
    value.parse().unwrap()
}

/// One message as a consumer sees it.
#[derive(Debug, Clone, Copy)]
enum Delivery {
    Event(u64),
    Deleted,
}

/// What a consumer applied of each stream, and the streams whose deletion it handled.
#[derive(Debug, Default)]
struct Consumer {
    dedupe: dedupe::Dedupe,
    applied: BTreeMap<stream::StreamId, Vec<u64>>,
    deleted: Vec<stream::StreamId>,
}

impl Consumer {
    fn receive(&mut self, stream_id: stream::StreamId, delivery: Delivery) {
        match delivery {
            Delivery::Deleted if self.dedupe.is_deleted(&stream_id) => {}
            Delivery::Deleted => {
                self.dedupe.deleted(stream_id);
                self.deleted.push(stream_id);
            }
            Delivery::Event(v) => {
                let version = version::Version::new(v).unwrap();
                if self.dedupe.should_apply(&stream_id, version) {
                    self.applied.entry(stream_id).or_default().push(v);
                    self.dedupe.applied(stream_id, version);
                }
            }
        }
    }
}

/// Each stream's deliveries at the broker: every version at most one above the highest before it, and a
/// deletion inserted at `deleted_at` when given. `choices` pick each version among the allowed ones.
fn deliveries(choices: &[u8], deleted_at: Option<usize>) -> Vec<Delivery> {
    let mut highest = 0_u64;
    let mut out = Vec::with_capacity(choices.len() + 1);
    for (i, choice) in choices.iter().enumerate() {
        if deleted_at == Some(i) {
            out.push(Delivery::Deleted);
        }
        let v = 1 + u64::from(*choice) % (highest + 1);
        highest = highest.max(v);
        out.push(Delivery::Event(v));
    }
    if deleted_at.is_some_and(|at| at >= choices.len()) {
        out.push(Delivery::Deleted);
    }

    out
}

proptest! {
    #[test]
    fn relay_publishes_each_stream_in_order_without_gaps(
        plans in prop::collection::vec(stream_plan(), 1..=MAX_STREAMS),
        picks in prop::collection::vec(any::<u8>(), 1..64),
        batches in prop::collection::vec(batch_plan(), 1..8),
        mapping in prop_oneof![Just(Mapping::Raw), Just(Mapping::Typed)],
    ) {
        let streams: Vec<_> = plans
            .into_iter()
            .map(|plan| (stream::StreamId::new_v7(), plan))
            .collect();
        let records = log(&streams, &picks);
        prop_assume!(!records.is_empty());

        let published = relay_log(records, &batches, mapping);

        let mut highest: BTreeMap<stream::StreamId, u64> = BTreeMap::new();
        let mut consumer = Consumer::default();
        for message in &published {
            let delivery = match message.kind {
                message::Kind::Deleted => Delivery::Deleted,
                _ => {
                    let v = version_of(message);
                    let last = highest.entry(message.key).or_default();
                    prop_assert!(v <= *last + 1, "stream {}: v{v} after v{last}", message.key);
                    *last = (*last).max(v);
                    Delivery::Event(v)
                }
            };
            consumer.receive(message.key, delivery);
        }
        for (stream_id, plan) in &streams {
            let applied = consumer.applied.get(stream_id).cloned().unwrap_or_default();
            prop_assert_eq!(applied, (1..=plan.events).collect::<Vec<_>>());
            prop_assert_eq!(
                consumer.deleted.contains(stream_id),
                plan.end == End::Deleted,
            );
        }
    }

    #[test]
    fn dedupe_applies_a_gap_free_prefix_and_nothing_after_deletion(
        streams in prop::collection::vec(
            (prop::collection::vec(any::<u8>(), 0..30), prop::option::of(0..32_usize)),
            1..=MAX_STREAMS,
        ),
        picks in prop::collection::vec(any::<u8>(), 1..64),
    ) {
        let streams: Vec<_> = streams
            .iter()
            .map(|(choices, deleted_at)| (stream::StreamId::new_v7(), deliveries(choices, *deleted_at)))
            .collect();

        let mut consumer = Consumer::default();
        let mut next = vec![0_usize; streams.len()];
        let mut pick = picks.iter().copied().cycle();
        loop {
            let open: Vec<usize> = (0..streams.len())
                .filter(|&i| next[i] < streams[i].1.len())
                .collect();
            if open.is_empty() {
                break;
            }
            let i = open[usize::from(pick.next().unwrap_or(0)) % open.len()];
            consumer.receive(streams[i].0, streams[i].1[next[i]]);
            next[i] += 1;
        }

        for (stream_id, delivered) in &streams {
            let before_deletion = delivered
                .iter()
                .take_while(|d| !matches!(d, Delivery::Deleted))
                .filter_map(|d| match d {
                    Delivery::Event(v) => Some(*v),
                    Delivery::Deleted => None,
                })
                .max()
                .unwrap_or(0);
            let applied = consumer.applied.get(stream_id).cloned().unwrap_or_default();
            prop_assert_eq!(applied, (1..=before_deletion).collect::<Vec<_>>());

            let deleted = delivered.iter().any(|d| matches!(d, Delivery::Deleted));
            prop_assert_eq!(consumer.dedupe.is_deleted(stream_id), deleted);
            if deleted {
                for v in 1..=MAX_EVENTS * 8 {
                    prop_assert!(!consumer.dedupe.should_apply(stream_id, version::Version::new(v).unwrap()));
                }
            }
        }
    }
}

//! Consumer decode and dedupe, against messages the real mappers produce.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{collections::HashMap, time::Duration, time::SystemTime};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{
    consume, dedupe,
    map::{self, Mapper as _},
    message,
};
use pges_subscribe::batch;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "orders")]
enum OrderEvent {
    #[event(name = "order.placed")]
    Placed { total: u32 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_orders")]
enum PublicOrder {
    #[event(name = "public.order_placed")]
    Placed { total: u32 },
}

/// The public type after its payload changed shape: version 2 has a `currency`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_orders")]
enum PublicOrderV2 {
    #[event(name = "public.order_placed", version = 2, upcast(1 => add_currency))]
    Placed { total: u32, currency: String },
}

fn add_currency(mut value: serde_json::Value) -> Result<serde_json::Value, event::BoxError> {
    value
        .as_object_mut()
        .ok_or("not an object")?
        .insert("currency".into(), "EUR".into());
    Ok(value)
}

const ORDERS: category::CategoryName = pges_core::category!("orders");

fn placed_batch(
    stream_id: stream::StreamId,
    commit_id: commit::CommitId,
    meta: metadata::Metadata,
) -> batch::Batch {
    let raw = batch::RawEvent::for_tests(
        position::Position::new(42).unwrap(),
        stream_id,
        ORDERS,
        category::CategoryId::new(1),
        version::Version::new(3).unwrap(),
        commit_id,
        meta,
        "order.placed",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(br#"{"total":9}"#),
    );
    batch::Batch::for_tests(vec![batch::RawRecorded::Event(raw)], event::OnUnknown::Fail)
}

fn headers_of(message: &message::OutboundMessage) -> HashMap<String, String> {
    message
        .headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn typed_message(
    meta: metadata::Metadata,
) -> (message::OutboundMessage, stream::StreamId, commit::CommitId) {
    let stream_id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    let mut mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(|e| {
        let OrderEvent::Placed { total } = e.event;
        Some(PublicOrder::Placed { total })
    });
    let mut messages = mapper
        .messages(&placed_batch(stream_id, commit_id, meta))
        .unwrap();
    (messages.remove(0), stream_id, commit_id)
}

#[test]
fn decode_round_trips_a_typed_message() {
    let mut meta = metadata::Metadata::default();
    meta.correlation_id = Some(metadata::CorrelationId::new_v7());
    meta.causation_id = Some(metadata::CausationId::from_uuid(uuid::Uuid::now_v7()));
    let (message, stream_id, commit_id) = typed_message(meta.clone());

    let envelope = consume::decode::<PublicOrder>(&headers_of(&message), &message.payload).unwrap();

    assert_eq!(envelope.stream_id, stream_id);
    assert_eq!(envelope.category, ORDERS);
    assert_eq!(envelope.version, version::Version::new(3));
    assert_eq!(envelope.position.get(), 42);
    assert_eq!(envelope.commit_id, Some(commit_id));
    assert_eq!(envelope.recorded_at, Some(commit_id.recorded_at()));
    assert_eq!(envelope.correlation_id, meta.correlation_id);
    assert_eq!(envelope.causation_id, meta.causation_id);
    assert_eq!(
        envelope.body,
        consume::Body::Event(PublicOrder::Placed { total: 9 })
    );
}

#[test]
fn decode_reads_deletion() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![batch::RawRecorded::System(
            batch::SystemEvent::StreamDeleted {
                position: position::Position::new(7).unwrap(),
                stream_id,
                category: ORDERS,
            },
        )],
        event::OnUnknown::Fail,
    );
    let message = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(|_| None)
        .messages(&batch)
        .unwrap()
        .remove(0);

    let envelope = consume::decode::<PublicOrder>(&headers_of(&message), &message.payload).unwrap();

    assert_eq!(envelope.body, consume::Body::Deleted);
    assert_eq!(envelope.stream_id, stream_id);
    assert_eq!(envelope.category, ORDERS);
    assert_eq!(envelope.position.get(), 7);
    assert_eq!(envelope.version, None);
    assert_eq!(envelope.commit_id, None);
    assert_eq!(envelope.recorded_at, None);
}

#[test]
fn decode_upcasts_old_schema_version() {
    let (message, _, _) = typed_message(metadata::Metadata::default());

    // The message says schema version 1; the consumer's type is at version 2.
    let envelope =
        consume::decode::<PublicOrderV2>(&headers_of(&message), &message.payload).unwrap();

    assert_eq!(
        envelope.body,
        consume::Body::Event(PublicOrderV2::Placed {
            total: 9,
            currency: "EUR".into()
        })
    );
}

#[test]
fn decode_reports_an_unknown_type() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let mut headers = headers_of(&message);
    headers.insert("pges-type".into(), "public.order_refunded".into());

    let envelope = consume::decode::<PublicOrder>(&headers, &message.payload).unwrap();

    assert_eq!(
        envelope.body,
        consume::Body::Unknown {
            type_name: "public.order_refunded".into(),
            schema_version: event::SchemaVersion::new(1).unwrap(),
        }
    );
}

#[test]
fn decode_derives_recorded_at_from_the_commit() {
    let (message, _, commit_id) = typed_message(metadata::Metadata::default());
    let envelope = consume::decode::<PublicOrder>(&headers_of(&message), &message.payload).unwrap();
    let at = envelope.recorded_at.unwrap();
    assert!(at <= SystemTime::now() + Duration::from_secs(1));
    assert_eq!(at, commit_id.recorded_at());
}

#[test]
fn missing_header_is_named() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    for name in [
        "pges-stream",
        "pges-category",
        "pges-position",
        "pges-type",
        "pges-version",
        "pges-commit",
        "pges-schema-version",
    ] {
        let mut headers = headers_of(&message);
        headers.remove(name);
        match consume::decode::<PublicOrder>(&headers, &message.payload) {
            Err(consume::ConsumeError::MissingHeader(missing)) => assert_eq!(missing, name),
            other => panic!("{name}: {other:?}"),
        }
    }
}

#[test]
fn malformed_header_is_named() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    for (name, bad) in [
        ("pges-stream", "nope"),
        ("pges-position", "-1"),
        ("pges-version", "0"),
        ("pges-commit", "5b1c4cd4-0b0e-4f64-8c53-5d0f0f4b6a9e"),
        ("pges-schema-version", "0"),
        ("pges-correlation", "nope"),
    ] {
        let mut headers = headers_of(&message);
        headers.insert(name.into(), bad.into());
        match consume::decode::<PublicOrder>(&headers, &message.payload) {
            Err(consume::ConsumeError::BadHeader(got)) => assert_eq!(got, name),
            other => panic!("{name}: {other:?}"),
        }
    }
}

#[test]
fn a_corrupt_payload_is_a_codec_error() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let result = consume::decode::<PublicOrder>(&headers_of(&message), b"not json");
    assert!(
        matches!(result, Err(consume::ConsumeError::Codec(_))),
        "{result:?}"
    );
}

#[test]
fn slices_are_headers() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let pairs: Vec<(&str, &str)> = message
        .headers
        .iter()
        .map(|(k, v)| (k.as_ref(), v.as_str()))
        .collect();
    let envelope = consume::decode::<PublicOrder>(pairs.as_slice(), &message.payload).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event(_)));
}

#[cfg(feature = "nats")]
#[test]
fn nats_headers_decode() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let mut headers = async_nats::HeaderMap::new();
    for (k, v) in &message.headers {
        headers.insert(k.as_ref(), v.as_str());
    }
    let envelope = consume::decode::<PublicOrder>(&headers, &message.payload).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event(_)));
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_headers_decode() {
    use rdkafka::message::{Header, Headers as _, OwnedHeaders};

    let (message, _, _) = typed_message(metadata::Metadata::default());
    let mut owned = OwnedHeaders::new();
    for (k, v) in &message.headers {
        owned = owned.insert(Header {
            key: k,
            value: Some(v.as_bytes()),
        });
    }
    let _ = owned.count();
    let borrowed = owned.as_borrowed();
    let envelope = consume::decode::<PublicOrder>(borrowed, &message.payload).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event(_)));
}

#[test]
fn dedupe_drops_a_repeated_run() {
    let a = stream::StreamId::new_v7();
    let b = stream::StreamId::new_v7();
    let mut dedupe = dedupe::Dedupe::new();
    let mut applied = Vec::new();

    for v in [5, 6, 5, 6, 7] {
        let v = version::Version::new(v).unwrap();
        if dedupe.should_apply(&a, v) {
            dedupe.applied(a, v);
            applied.push(v.get());
        }
    }

    assert_eq!(applied, [5, 6, 7]);
    // Streams are independent.
    assert!(dedupe.should_apply(&b, version::Version::new(1).unwrap()));
    // Marking an older version never lowers the mark.
    dedupe.applied(a, version::Version::new(2).unwrap());
    assert!(!dedupe.should_apply(&a, version::Version::new(7).unwrap()));
}

/// An order event of `stream_id` as the raw mapper publishes it.
fn order(position: u64, stream_id: stream::StreamId, version: u64) -> batch::RawRecorded {
    batch::RawRecorded::Event(batch::RawEvent::for_tests(
        position::Position::new(position).unwrap(),
        stream_id,
        ORDERS,
        category::CategoryId::new(1),
        version::Version::new(version).unwrap(),
        commit::CommitId::generate(),
        metadata::Metadata::default(),
        "order.placed",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from(format!(r#"{{"total":{version}}}"#)),
    ))
}

fn raw_messages(records: Vec<batch::RawRecorded>) -> Vec<message::OutboundMessage> {
    map::Raw::new()
        .messages(&batch::Batch::for_tests(records, event::OnUnknown::Fail))
        .unwrap()
}

#[test]
fn dedupe_ignores_versions_after_deletion() {
    let a = stream::StreamId::new_v7();
    let first = raw_messages(vec![order(1, a, 1), order(2, a, 2)]);
    // Published by a fenced instance, or appended late by Kafka: v3 reaches the consumer after the deletion.
    let late = raw_messages(vec![order(3, a, 3)]);
    let deletion = raw_messages(vec![batch::RawRecorded::System(
        batch::SystemEvent::StreamDeleted {
            position: position::Position::new(4).unwrap(),
            stream_id: a,
            category: ORDERS,
        },
    )]);
    let delivered = first.iter().chain(&deletion).chain(&late).chain(&deletion);

    let mut dedupe = dedupe::Dedupe::new();
    let mut applied = Vec::new();
    let mut deletions = 0;
    for message in delivered {
        let envelope =
            consume::decode::<OrderEvent>(&headers_of(message), &message.payload).unwrap();
        match envelope.body {
            consume::Body::Deleted if !dedupe.is_deleted(&envelope.stream_id) => {
                deletions += 1;
                dedupe.deleted(envelope.stream_id);
            }
            consume::Body::Deleted => {}
            _ => {
                let version = envelope.version.unwrap();
                if dedupe.should_apply(&envelope.stream_id, version) {
                    applied.push(version.get());
                    dedupe.applied(envelope.stream_id, version);
                }
            }
        }
    }

    assert_eq!(applied, [1, 2], "nothing applied after the deletion");
    assert_eq!(deletions, 1, "a repeated deletion is skipped");
    assert!(!dedupe.should_apply(&a, version::Version::new(1).unwrap()));
    dedupe.applied(a, version::Version::new(9).unwrap());
    assert!(dedupe.is_deleted(&a), "applied does not undo a deletion");
}

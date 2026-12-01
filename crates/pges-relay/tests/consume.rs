//! Consumer decode and dedupe, against messages the real mappers produce and render on each binding.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    collections::{BTreeMap, HashMap},
    hash::{BuildHasherDefault, DefaultHasher},
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{
    consume, dedupe,
    map::{self, Mapper as _},
    message, wire,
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
const BINDINGS: [wire::Binding; 2] = [wire::Binding::Kafka, wire::Binding::Nats];

fn placed_raw(
    stream_id: stream::StreamId,
    commit_id: commit::CommitId,
    meta: metadata::Metadata,
    type_name: &str,
) -> batch::RawRecorded {
    batch::RawRecorded::Event(batch::RawEvent::for_tests(
        position::Position::new(42).unwrap(),
        stream_id,
        ORDERS,
        category::CategoryId::new(1),
        version::Version::new(3).unwrap(),
        commit_id,
        meta,
        type_name,
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(br#"{"total":9}"#),
    ))
}

/// The headers of `message` on `binding`, as a consumer of that broker receives them.
fn headers_of(message: &message::OutboundMessage, binding: wire::Binding) -> Vec<(String, String)> {
    message
        .headers(binding)
        .into_iter()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect()
}

fn set(headers: &mut Vec<(String, String)>, name: &str, value: &str) {
    headers.retain(|(key, _)| key != name);
    headers.push((name.to_owned(), value.to_owned()));
}

fn typed_message(
    meta: metadata::Metadata,
) -> (message::OutboundMessage, stream::StreamId, commit::CommitId) {
    let stream_id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    let mut mapper = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(|e| {
            let OrderEvent::Placed { total } = e.event;
            Some(PublicOrder::Placed { total })
        })
        .unwrap();
    let batch = batch::Batch::for_tests(
        vec![placed_raw(stream_id, commit_id, meta, "order.placed")],
        event::OnUnknown::Fail,
    );
    let mut messages = mapper.messages(&batch).unwrap();
    (messages.remove(0), stream_id, commit_id)
}

fn deletion_message(stream_id: stream::StreamId) -> message::OutboundMessage {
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
    map::Typed::new()
        .map::<OrderEvent, PublicOrder>(|_| None)
        .unwrap()
        .deletions(map::Deletions::Forward)
        .messages(&batch)
        .unwrap()
        .remove(0)
}

#[test]
fn decode_round_trips_a_typed_message() {
    let mut meta = metadata::Metadata::default();
    meta.correlation_id = Some(metadata::CorrelationId::new_v7());
    meta.causation_id = Some(metadata::CausationId::from_uuid(uuid::Uuid::now_v7()));
    let mut trace =
        metadata::TraceContext::new("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    trace.tracestate = Some("rojo=00f067aa0ba902b7, congo=t61rcWkgMzE".into());
    meta.trace = Some(trace.clone());
    let (message, stream_id, commit_id) = typed_message(meta.clone());

    for binding in BINDINGS {
        let headers = headers_of(&message, binding);
        let envelope =
            consume::decode::<PublicOrder>(binding, headers.as_slice(), message.payload()).unwrap();

        let mut expected = consume::Envelope::new(
            stream_id,
            ORDERS,
            position::Position::new(42).unwrap(),
            consume::Body::Event {
                version: version::Version::new(3).unwrap(),
                commit_id,
                event: PublicOrder::Placed { total: 9 },
            },
        );
        expected.correlation_id = meta.correlation_id;
        expected.causation_id = meta.causation_id;
        expected.trace = Some(trace.clone());
        assert_eq!(envelope, expected, "{binding:?}");
        assert_eq!(envelope.version(), version::Version::new(3));
    }
}

/// A commit whose trace the wire cannot carry (empty, or with a control character) is relayed without it, so
/// the message still decodes, on both bindings, as having no trace; a bad `tracestate` alone drops only it.
#[test]
fn an_invalid_commit_trace_round_trips_as_none() {
    let valid = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let cases = [
        ("", Some("a=b"), None),
        ("00-a\r\nb", None, None),
        ("00-\u{1}", Some("a=b"), None),
        (valid, Some("a=\u{7}"), Some((valid, None))),
        (valid, Some(""), Some((valid, None))),
    ];
    for (traceparent, tracestate, expected) in cases {
        let mut trace = metadata::TraceContext::new(traceparent);
        trace.tracestate = tracestate.map(str::to_owned);
        let mut meta = metadata::Metadata::default();
        meta.trace = Some(trace);
        let (message, _, _) = typed_message(meta);
        let expected = expected.map(|(parent, state): (&str, Option<&str>)| {
            let mut trace = metadata::TraceContext::new(parent);
            trace.tracestate = state.map(str::to_owned);
            trace
        });

        for binding in BINDINGS {
            let headers = headers_of(&message, binding);
            let envelope =
                consume::decode::<PublicOrder>(binding, &headers, message.payload()).unwrap();
            assert_eq!(envelope.trace, expected, "{binding:?} {traceparent:?}");
        }
    }
}

#[test]
fn decode_reads_deletion() {
    let stream_id = stream::StreamId::new_v7();
    let message = deletion_message(stream_id);

    for binding in BINDINGS {
        let headers = headers_of(&message, binding);
        let envelope =
            consume::decode::<PublicOrder>(binding, headers.as_slice(), message.payload()).unwrap();

        assert_eq!(
            envelope,
            consume::Envelope::new(
                stream_id,
                ORDERS,
                position::Position::new(7).unwrap(),
                consume::Body::Deleted
            ),
            "{binding:?}"
        );
        assert_eq!(envelope.version(), None);
    }
}

#[test]
fn decode_upcasts_old_schema_version() {
    let (message, _, _) = typed_message(metadata::Metadata::default());

    for binding in BINDINGS {
        // The message says schema version 1; the consumer's type is at version 2.
        let headers = headers_of(&message, binding);
        let envelope =
            consume::decode::<PublicOrderV2>(binding, headers.as_slice(), message.payload())
                .unwrap();

        assert!(
            matches!(&envelope.body, consume::Body::Event { event: PublicOrderV2::Placed { total: 9, currency }, .. }
                if currency == "EUR"),
            "{envelope:?}"
        );
    }
}

/// A raw message whose type the consumer does not know, with a name that needs percent-encoding on NATS:
/// it decodes to `Unknown` with the name as written, on both bindings.
#[test]
fn decode_reports_an_unknown_type() {
    let stream_id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    let batch = batch::Batch::for_tests(
        vec![placed_raw(
            stream_id,
            commit_id,
            metadata::Metadata::default(),
            "order refunded \u{20ac}",
        )],
        event::OnUnknown::Fail,
    );
    let message = map::Raw::new().messages(&batch).unwrap().remove(0);

    for binding in BINDINGS {
        let headers = headers_of(&message, binding);
        let envelope =
            consume::decode::<OrderEvent>(binding, headers.as_slice(), message.payload()).unwrap();

        assert_eq!(
            envelope.body,
            consume::Body::Unknown {
                version: version::Version::new(3).unwrap(),
                commit_id,
                type_name: "order refunded \u{20ac}".into(),
                schema_version: event::SchemaVersion::new(1).unwrap(),
            },
            "{binding:?}"
        );
    }
    let nats = headers_of(&message, wire::Binding::Nats);
    assert!(
        nats.contains(&("ce-type".into(), "order%20refunded%20%E2%82%AC".into())),
        "{nats:?}"
    );
}

#[test]
fn missing_attribute_is_named() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let required = [
        wire::Attribute::SpecVersion,
        wire::Attribute::Id,
        wire::Attribute::Source,
        wire::Attribute::Subject,
        wire::Attribute::Position,
        wire::Attribute::Type,
        wire::Attribute::Version,
        wire::Attribute::Commit,
        wire::Attribute::SchemaVersion,
    ];
    for binding in BINDINGS {
        for attribute in required {
            let mut headers = headers_of(&message, binding);
            headers.retain(|(name, _)| name != attribute.header(binding));
            match consume::decode::<PublicOrder>(binding, headers.as_slice(), message.payload()) {
                Err(consume::DecodeError::MissingHeader(missing)) => {
                    assert_eq!(missing, attribute);
                }
                other => panic!("{binding:?} {attribute}: {other:?}"),
            }
        }
    }
}

#[test]
fn malformed_attribute_carries_its_value() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let malformed = [
        (wire::Attribute::SpecVersion, "0.3"),
        (wire::Attribute::Id, ""),
        (wire::Attribute::Source, "orders"),
        (wire::Attribute::Source, "pges:Orders"),
        (wire::Attribute::Subject, "nope"),
        (wire::Attribute::Position, "-1"),
        (wire::Attribute::Version, "0"),
        (
            wire::Attribute::Commit,
            "5b1c4cd4-0b0e-4f64-8c53-5d0f0f4b6a9e",
        ),
        (wire::Attribute::SchemaVersion, "0"),
        (wire::Attribute::Correlation, "nope"),
        (wire::Attribute::TraceParent, ""),
    ];
    for binding in BINDINGS {
        for (attribute, bad) in malformed {
            let mut headers = headers_of(&message, binding);
            set(&mut headers, attribute.header(binding), bad);
            match consume::decode::<PublicOrder>(binding, headers.as_slice(), message.payload()) {
                Err(consume::DecodeError::BadHeader {
                    attribute: got,
                    value,
                }) => {
                    assert_eq!((got, value.as_str()), (attribute, bad), "{binding:?}");
                }
                other => panic!("{binding:?} {attribute}: {other:?}"),
            }
        }
    }

    // A NATS value that is not valid percent-encoding is malformed as it arrived.
    let mut headers = headers_of(&message, wire::Binding::Nats);
    set(&mut headers, "ce-type", "%C0%A0");
    let error =
        consume::decode::<PublicOrder>(wire::Binding::Nats, headers.as_slice(), message.payload())
            .unwrap_err();
    assert!(
        matches!(&error, consume::DecodeError::BadHeader { attribute: wire::Attribute::Type, value }
            if value == "%C0%A0"),
        "{error:?}"
    );
}

#[test]
fn a_corrupt_payload_is_a_codec_error() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    for binding in BINDINGS {
        let headers = headers_of(&message, binding);
        let result = consume::decode::<PublicOrder>(binding, headers.as_slice(), b"not json");
        assert!(
            matches!(result, Err(consume::DecodeError::Codec(_))),
            "{result:?}"
        );
    }
}

/// Every header carrier a consumer meets decodes the same message, and names match whatever their case.
#[test]
fn header_carriers_decode() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let binding = wire::Binding::Kafka;
    let pairs = headers_of(&message, binding);
    let expect_event = |envelope: consume::Envelope<PublicOrder>| {
        assert!(matches!(envelope.body, consume::Body::Event { .. }));
    };

    let borrowed: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    expect_event(consume::decode(binding, borrowed.as_slice(), message.payload()).unwrap());
    let rendered = message.headers(binding);
    expect_event(consume::decode(binding, rendered.as_slice(), message.payload()).unwrap());
    let shouting: Vec<(String, String)> = pairs
        .iter()
        .map(|(k, v)| (k.to_ascii_uppercase(), v.clone()))
        .collect();
    expect_event(consume::decode(binding, shouting.as_slice(), message.payload()).unwrap());

    let map: HashMap<String, String> = pairs.iter().cloned().collect();
    expect_event(consume::decode(binding, &map, message.payload()).unwrap());
    let hashed: HashMap<String, String, BuildHasherDefault<DefaultHasher>> =
        shouting.iter().cloned().collect();
    expect_event(consume::decode(binding, &hashed, message.payload()).unwrap());
    let sorted: BTreeMap<String, String> = shouting.into_iter().collect();
    expect_event(consume::decode(binding, &sorted, message.payload()).unwrap());
}

#[cfg(feature = "nats")]
#[test]
fn nats_headers_decode() {
    let (message, _, _) = typed_message(metadata::Metadata::default());
    let mut headers = async_nats::HeaderMap::new();
    for (k, v) in message.headers(wire::Binding::Nats) {
        headers.insert(k.as_ref(), v.as_ref());
    }
    let envelope =
        consume::decode::<PublicOrder>(wire::Binding::Nats, &headers, message.payload()).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event { .. }));

    let mut shouting = async_nats::HeaderMap::new();
    for (k, v) in message.headers(wire::Binding::Nats) {
        shouting.insert(k.to_ascii_uppercase().as_str(), v.as_ref());
    }
    let envelope =
        consume::decode::<PublicOrder>(wire::Binding::Nats, &shouting, message.payload()).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event { .. }));
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_headers_decode() {
    use rdkafka::message::{Header, Headers as _, OwnedHeaders};

    let (message, _, _) = typed_message(metadata::Metadata::default());
    let mut owned = OwnedHeaders::new();
    for (k, v) in message.headers(wire::Binding::Kafka) {
        owned = owned.insert(Header {
            key: k.as_ref(),
            value: Some(v.as_bytes()),
        });
    }
    let _ = owned.count();
    let envelope =
        consume::decode::<PublicOrder>(wire::Binding::Kafka, &owned, message.payload()).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event { .. }));
    let borrowed = owned.as_borrowed();
    let envelope =
        consume::decode::<PublicOrder>(wire::Binding::Kafka, borrowed, message.payload()).unwrap();
    assert!(matches!(envelope.body, consume::Body::Event { .. }));
}

fn event_envelope(stream_id: stream::StreamId, v: u64) -> consume::Envelope<PublicOrder> {
    consume::Envelope::new(
        stream_id,
        ORDERS,
        position::Position::new(v).unwrap(),
        consume::Body::Event {
            version: version::Version::new(v).unwrap(),
            commit_id: commit::CommitId::generate(),
            event: PublicOrder::Placed { total: 1 },
        },
    )
}

fn unknown_envelope(stream_id: stream::StreamId, v: u64) -> consume::Envelope<PublicOrder> {
    consume::Envelope::new(
        stream_id,
        ORDERS,
        position::Position::new(v).unwrap(),
        consume::Body::Unknown {
            version: version::Version::new(v).unwrap(),
            commit_id: commit::CommitId::generate(),
            type_name: "public.order_refunded".into(),
            schema_version: event::SchemaVersion::FIRST,
        },
    )
}

fn deleted_envelope(stream_id: stream::StreamId) -> consume::Envelope<PublicOrder> {
    consume::Envelope::new(
        stream_id,
        ORDERS,
        position::Position::new(99).unwrap(),
        consume::Body::Deleted,
    )
}

#[test]
fn dedupe_check_and_record() {
    use dedupe::Verdict::{AfterDeletion, Apply, Repeat};

    let (a, b) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    let mut dedupe = dedupe::Dedupe::new();

    assert_eq!(dedupe.check(&event_envelope(a, 1)), Apply);
    assert_eq!(dedupe.check(&deleted_envelope(a)), Apply);
    dedupe.record(&event_envelope(a, 1));
    assert_eq!(dedupe.check(&event_envelope(a, 1)), Repeat);
    assert_eq!(dedupe.check(&event_envelope(a, 2)), Apply);
    // An unknown event is judged and recorded by its version too.
    assert_eq!(dedupe.check(&unknown_envelope(a, 2)), Apply);
    dedupe.record(&unknown_envelope(a, 2));
    assert_eq!(dedupe.check(&event_envelope(a, 2)), Repeat);
    // Recording an older version never lowers the mark.
    dedupe.record(&event_envelope(a, 1));
    assert_eq!(dedupe.check(&event_envelope(a, 2)), Repeat);
    assert_eq!(
        dedupe.check(&event_envelope(b, 1)),
        Apply,
        "streams are independent"
    );

    // The deletion is applied once; after it no event of the stream, nor a repeated deletion.
    dedupe.record(&deleted_envelope(a));
    assert_eq!(dedupe.check(&deleted_envelope(a)), Repeat);
    assert_eq!(dedupe.check(&event_envelope(a, 3)), AfterDeletion);
    assert_eq!(dedupe.check(&unknown_envelope(a, 1)), AfterDeletion);
    dedupe.record(&event_envelope(a, 9));
    assert_eq!(
        dedupe.check(&event_envelope(a, 10)),
        AfterDeletion,
        "nothing undoes a deletion"
    );
    assert!(dedupe.is_deleted(&a));
    assert!(!dedupe.should_apply(&a, version::Version::new(10).unwrap()));
    // A deletion of a stream never seen is applied.
    assert_eq!(dedupe.check(&deleted_envelope(b)), Apply);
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

    for binding in BINDINGS {
        let mut dedupe = dedupe::Dedupe::new();
        let mut applied = Vec::new();
        let mut deletions = 0;
        let mut after_deletion = 0;
        for message in delivered.clone() {
            let headers = headers_of(message, binding);
            let envelope =
                consume::decode::<OrderEvent>(binding, headers.as_slice(), message.payload())
                    .unwrap();
            match dedupe.check(&envelope) {
                dedupe::Verdict::Apply => {
                    match envelope.version() {
                        Some(version) => applied.push(version.get()),
                        None => deletions += 1,
                    }
                    dedupe.record(&envelope);
                }
                dedupe::Verdict::AfterDeletion => after_deletion += 1,
                _ => {}
            }
        }

        assert_eq!(applied, [1, 2], "nothing applied after the deletion");
        assert_eq!(deletions, 1, "a repeated deletion is skipped");
        assert_eq!(after_deletion, 1, "the late v3");
        assert!(!dedupe.should_apply(&a, version::Version::new(1).unwrap()));
    }
}

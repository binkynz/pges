//! The mappers: batches built without a database, turned into outbound messages, and the wire contract
//! those messages render to.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::borrow::Cow;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::{NoContext, Timestamp, Uuid};

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{map, message, wire};
use pges_subscribe::{batch, handler};

use map::Mapper as _;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "orders")]
enum OrderEvent {
    #[event(name = "order.placed")]
    Placed { total: u32 },
    #[event(name = "order.noted")]
    Noted { note: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "invoices")]
enum InvoiceEvent {
    #[event(name = "invoice.raised")]
    Raised { amount: u32 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_orders")]
enum PublicOrder {
    #[event(name = "public.order_placed")]
    Placed { total: u32 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_invoices")]
enum PublicInvoice {
    #[event(name = "public.invoice_raised")]
    Raised { amount: u32 },
}

const ORDERS: category::CategoryName = pges_core::category!("orders");
const INVOICES: category::CategoryName = pges_core::category!("invoices");
const PAYMENTS: category::CategoryName = pges_core::category!("payments");
const PUBLIC_ORDERS: category::CategoryName = pges_core::category!("public_orders");

/// 2023-11-14T22:13:20.123Z.
fn commit_at_known_time() -> commit::CommitId {
    commit_at(1_700_000_000, 123)
}

fn commit_at(seconds: u64, millis: u32) -> commit::CommitId {
    let ts = Timestamp::from_unix(NoContext, seconds, millis * 1_000_000);
    commit::CommitId::from_uuid(Uuid::new_v7(ts)).unwrap()
}

struct Raw {
    position: u64,
    stream: stream::StreamId,
    category: category::CategoryName,
    version: u64,
    type_name: &'static str,
    schema_version: u16,
    data: &'static [u8],
}

impl Raw {
    fn event(self) -> batch::RawRecorded {
        self.event_with(commit::CommitId::generate(), metadata::Metadata::default())
    }

    fn event_with(
        self,
        commit: commit::CommitId,
        metadata: metadata::Metadata,
    ) -> batch::RawRecorded {
        batch::RawRecorded::Event(batch::RawEvent::for_tests(
            position::Position::new(self.position).unwrap(),
            self.stream,
            self.category,
            category::CategoryId::new(1),
            version::Version::new(self.version).unwrap(),
            commit,
            metadata,
            self.type_name,
            event::SchemaVersion::new(self.schema_version).unwrap(),
            Bytes::from_static(self.data),
        ))
    }
}

fn placed(
    position: u64,
    stream: stream::StreamId,
    version: u64,
    total: &'static [u8],
) -> batch::RawRecorded {
    Raw {
        position,
        stream,
        category: ORDERS,
        version,
        type_name: "order.placed",
        schema_version: 1,
        data: total,
    }
    .event()
}

fn raised(position: u64, stream: stream::StreamId, version: u64) -> batch::RawRecorded {
    Raw {
        position,
        stream,
        category: INVOICES,
        version,
        type_name: "invoice.raised",
        schema_version: 1,
        data: br#"{"amount":5}"#,
    }
    .event()
}

fn deleted(
    position: u64,
    stream: stream::StreamId,
    category: category::CategoryName,
) -> batch::RawRecorded {
    batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
        position: position::Position::new(position).unwrap(),
        stream_id: stream,
        category,
    })
}

fn attribute<'m>(message: &'m message::OutboundMessage, name: &str) -> Option<Cow<'m, str>> {
    message
        .attributes()
        .into_iter()
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

fn version_of(message: &message::OutboundMessage) -> Option<u64> {
    match &message.body {
        message::Body::Event { version, .. } => Some(version.get()),
        _ => None,
    }
}

fn order_mapping(event: &position::LogEvent<OrderEvent>) -> Option<PublicOrder> {
    match &event.event {
        OrderEvent::Placed { total } => Some(PublicOrder::Placed { total: *total }),
        OrderEvent::Noted { .. } => None,
    }
}

fn invoice_mapping(event: &position::LogEvent<InvoiceEvent>) -> Option<PublicInvoice> {
    let InvoiceEvent::Raised { amount } = &event.event;
    Some(PublicInvoice::Raised { amount: *amount })
}

fn typed_orders() -> map::Typed {
    map::Typed::new()
        .map::<OrderEvent, PublicOrder>(order_mapping)
        .unwrap()
}

/// A raw order event with every metadata field: the message's fields, its CloudEvents attributes, and the
/// headers each binding renders them to.
#[test]
fn raw_forwards_bytes_and_attributes() {
    let stream_id = stream::StreamId::new_v7();
    let commit_id = commit_at_known_time();
    let correlation = metadata::CorrelationId::new_v7();
    let causation = metadata::CausationId::from_uuid(Uuid::now_v7());
    let traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let mut meta = metadata::Metadata::default();
    meta.correlation_id = Some(correlation);
    meta.causation_id = Some(causation);
    let mut trace = metadata::TraceContext::new(traceparent);
    trace.tracestate = Some("rojo=00f067aa0ba902b7, congo=t61rcWkgMzE".into());
    meta.trace = Some(trace.clone());
    let record = Raw {
        position: 42,
        stream: stream_id,
        category: ORDERS,
        version: 3,
        type_name: "order.placed",
        schema_version: 2,
        data: br#"{"total":9}"#,
    }
    .event_with(commit_id, meta);
    let batch = batch::Batch::for_tests(vec![record], event::OnUnknown::Fail);

    let messages = map::Raw::new().messages(&batch).unwrap();

    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message.stream_id, stream_id);
    assert_eq!(message.source, ORDERS);
    assert_eq!(message.destination, ORDERS);
    assert_eq!(message.position.get(), 42);
    assert_eq!(message.correlation_id, Some(correlation));
    assert_eq!(message.causation_id, Some(causation));
    assert_eq!(message.trace, Some(trace));
    assert_eq!(
        message.body,
        message::Body::Event {
            version: version::Version::new(3).unwrap(),
            commit_id,
            type_name: "order.placed".into(),
            schema_version: event::SchemaVersion::new(2).unwrap(),
            content_type: event::ContentType::JSON,
            payload: Bytes::from_static(br#"{"total":9}"#),
        }
    );
    assert_eq!(message.payload(), br#"{"total":9}"#);
    let id = format!("orders:{stream_id}:3");
    assert_eq!(message.id().as_str(), id);

    let expected: Vec<(&str, String)> = vec![
        ("specversion", "1.0".into()),
        ("id", id.clone()),
        ("source", "pges:orders".into()),
        ("type", "order.placed".into()),
        ("subject", stream_id.to_string()),
        ("time", "2023-11-14T22:13:20.123Z".into()),
        ("datacontenttype", "application/json".into()),
        ("pgesposition", "42".into()),
        ("pgesversion", "3".into()),
        ("pgescommit", commit_id.to_string()),
        ("pgesschemaversion", "2".into()),
        ("pgescorrelation", correlation.to_string()),
        ("pgescausation", causation.to_string()),
        ("traceparent", traceparent.into()),
        (
            "tracestate",
            "rojo=00f067aa0ba902b7, congo=t61rcWkgMzE".into(),
        ),
    ];
    let attributes: Vec<(&str, String)> = message
        .attributes()
        .into_iter()
        .map(|(name, value)| (name, value.into_owned()))
        .collect();
    assert_eq!(attributes, expected);

    let kafka: Vec<(String, String)> = message
        .headers(wire::Binding::Kafka)
        .into_iter()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    let expected_kafka: Vec<(String, String)> = expected
        .iter()
        .map(|(name, value)| {
            let header = match *name {
                "datacontenttype" => "content-type".to_owned(),
                name => format!("ce_{name}"),
            };
            (header, value.clone())
        })
        .collect();
    assert_eq!(kafka, expected_kafka);

    // NATS: every name with `ce-`, and the space and comma of tracestate percent-encoded.
    let nats: Vec<(String, String)> = message
        .headers(wire::Binding::Nats)
        .into_iter()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    let expected_nats: Vec<(String, String)> = expected
        .iter()
        .map(|(name, value)| {
            let value = match *name {
                "tracestate" => "rojo=00f067aa0ba902b7,%20congo=t61rcWkgMzE".to_owned(),
                _ => value.clone(),
            };
            (format!("ce-{name}"), value)
        })
        .collect();
    assert_eq!(nats, expected_nats);
}

#[test]
fn raw_content_type_is_configured_per_category() {
    let protobuf = pges_core::content_type!("application/x-protobuf");
    let avro = event::ContentType::parse("application/avro").unwrap();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream::StreamId::new_v7(), 1, b"{}"),
            raised(2, stream::StreamId::new_v7(), 1),
        ],
        event::OnUnknown::Fail,
    );

    let default = map::Raw::new().messages(&batch).unwrap();
    let configured = map::Raw::new()
        .content_type(protobuf.clone())
        .category_content_type(INVOICES, avro.clone())
        .messages(&batch)
        .unwrap();

    for message in &default {
        assert_eq!(
            attribute(message, "datacontenttype").as_deref(),
            Some("application/json")
        );
    }
    assert_eq!(
        attribute(&configured[0], "datacontenttype").as_deref(),
        Some(protobuf.as_str())
    );
    assert_eq!(
        attribute(&configured[1], "datacontenttype").as_deref(),
        Some(avro.as_str())
    );
}

#[test]
fn raw_omits_absent_metadata_attributes() {
    let batch = batch::Batch::for_tests(
        vec![placed(1, stream::StreamId::new_v7(), 1, b"{}")],
        event::OnUnknown::Fail,
    );

    let messages = map::Raw::new().messages(&batch).unwrap();

    for name in [
        "pgescorrelation",
        "pgescausation",
        "traceparent",
        "tracestate",
    ] {
        assert_eq!(attribute(&messages[0], name), None, "{name}");
    }
}

#[test]
fn typed_maps_and_skips_none() {
    let stream_id = stream::StreamId::new_v7();
    let noted = Raw {
        position: 6,
        stream: stream_id,
        category: ORDERS,
        version: 2,
        type_name: "order.noted",
        schema_version: 1,
        data: br#"{"note":"hi"}"#,
    }
    .event();
    let batch = batch::Batch::for_tests(
        vec![placed(5, stream_id, 1, br#"{"total":7}"#), noted],
        event::OnUnknown::Fail,
    );

    let messages = typed_orders().messages(&batch).unwrap();

    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message.stream_id, stream_id);
    assert_eq!(
        message.id().as_str(),
        format!("public_orders:{stream_id}:1")
    );
    assert_eq!(message.destination, PUBLIC_ORDERS);
    assert_eq!(message.source, ORDERS);
    assert_eq!(message.position.get(), 5);
    assert_eq!(message.payload(), br#"{"total":7}"#);
    assert_eq!(
        attribute(message, "type").as_deref(),
        Some("public.order_placed")
    );
    assert_eq!(
        attribute(message, "pgesschemaversion").as_deref(),
        Some("1")
    );
    assert_eq!(attribute(message, "source").as_deref(), Some("pges:orders"));
    assert_eq!(attribute(message, "pgesversion").as_deref(), Some("1"));
    assert_eq!(
        attribute(message, "datacontenttype").as_deref(),
        Some(<PublicOrder as event::Event>::CONTENT_TYPE.as_str())
    );
}

#[test]
fn typed_covers_two_categories_in_position_order() {
    let order = stream::StreamId::new_v7();
    let invoice = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, order, 1, br#"{"total":1}"#),
            raised(2, invoice, 1),
            placed(3, order, 2, br#"{"total":2}"#),
            raised(4, invoice, 2),
        ],
        event::OnUnknown::Fail,
    );
    let mut mapper = map::Typed::new()
        .map::<InvoiceEvent, PublicInvoice>(invoice_mapping)
        .unwrap()
        .map::<OrderEvent, PublicOrder>(order_mapping)
        .unwrap();

    let messages = mapper.messages(&batch).unwrap();

    let seen: Vec<(u64, &str, String)> = messages
        .iter()
        .map(|m| (m.position.get(), m.destination.as_str(), m.id().to_string()))
        .collect();
    assert_eq!(
        seen,
        [
            (1, "public_orders", format!("public_orders:{order}:1")),
            (2, "public_invoices", format!("public_invoices:{invoice}:1")),
            (3, "public_orders", format!("public_orders:{order}:2")),
            (4, "public_invoices", format!("public_invoices:{invoice}:2")),
        ]
    );
}

/// One event published raw and typed: the two messages share the source, and differ in id, so a broker or
/// consumer deduping on `source` and `id` keeps both.
#[test]
fn ids_are_unique_across_destinations() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            deleted(2, stream_id, ORDERS),
        ],
        event::OnUnknown::Fail,
    );

    let raw = map::Raw::new().messages(&batch).unwrap();
    let typed = typed_orders()
        .deletions(map::Deletions::Forward)
        .messages(&batch)
        .unwrap();

    for (raw, typed) in raw.iter().zip(&typed) {
        assert_eq!(attribute(raw, "source"), attribute(typed, "source"));
        assert_ne!(raw.id(), typed.id());
        assert_ne!(attribute(raw, "id"), attribute(typed, "id"));
    }
    assert_eq!(
        typed[1].id(),
        wire::MessageId::deletion(
            PUBLIC_ORDERS,
            stream_id,
            position::Position::new(2).unwrap()
        )
    );
}

#[test]
fn unmapped_category_is_fatal() {
    let payment = Raw {
        position: 2,
        stream: stream::StreamId::new_v7(),
        category: PAYMENTS,
        version: 1,
        type_name: "payment.taken",
        schema_version: 1,
        data: b"{}",
    }
    .event();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream::StreamId::new_v7(), 1, br#"{"total":1}"#),
            payment,
        ],
        event::OnUnknown::Fail,
    );

    let error = typed_orders().messages(&batch).unwrap_err();

    assert!(matches!(error, map::MapError::Unmapped(category) if category == PAYMENTS));
    assert!(error.to_string().contains("payments"), "{error}");
    assert!(matches!(
        handler::HandlerError::from(error),
        handler::HandlerError::Fatal(_)
    ));
}

#[test]
fn unmapped_raw_forwards_the_rest() {
    let payment_stream = stream::StreamId::new_v7();
    let payment = Raw {
        position: 2,
        stream: payment_stream,
        category: PAYMENTS,
        version: 4,
        type_name: "payment.taken",
        schema_version: 3,
        data: br#"{"cents":100}"#,
    }
    .event();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream::StreamId::new_v7(), 1, br#"{"total":1}"#),
            payment,
        ],
        event::OnUnknown::Fail,
    );
    let avro = pges_core::content_type!("application/avro");
    let mut mapper = typed_orders().unmapped(map::Unmapped::Raw(
        map::Raw::new().category_content_type(PAYMENTS, avro.clone()),
    ));

    let messages = mapper.messages(&batch).unwrap();

    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].destination, PUBLIC_ORDERS);
    let forwarded = &messages[1];
    assert_eq!(forwarded.destination, PAYMENTS);
    assert_eq!(
        forwarded.id().as_str(),
        format!("payments:{payment_stream}:4")
    );
    assert_eq!(forwarded.payload(), br#"{"cents":100}"#);
    assert_eq!(
        attribute(forwarded, "type").as_deref(),
        Some("payment.taken")
    );
    assert_eq!(
        attribute(forwarded, "pgesschemaversion").as_deref(),
        Some("3")
    );
    assert_eq!(
        attribute(forwarded, "datacontenttype").as_deref(),
        Some(avro.as_str())
    );
}

#[test]
fn a_second_mapping_for_a_category_is_refused() {
    let error = typed_orders()
        .map::<OrderEvent, PublicInvoice>(|_| None)
        .unwrap_err();

    assert_eq!(error, map::DuplicateMapping(ORDERS));
    assert!(error.to_string().contains("orders"), "{error}");
}

#[test]
fn deletion_becomes_a_deletion_message() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            deleted(7, stream_id, ORDERS),
        ],
        event::OnUnknown::Fail,
    );

    let raw = map::Raw::new().messages(&batch).unwrap();
    let typed = typed_orders()
        .deletions(map::Deletions::Forward)
        .messages(&batch)
        .unwrap();

    for (messages, destination) in [(&raw, "orders"), (&typed, "public_orders")] {
        assert_eq!(messages.len(), 2);
        let deletion = &messages[1];
        assert_eq!(deletion.body, message::Body::Deleted);
        assert_eq!(deletion.stream_id, stream_id);
        assert_eq!(deletion.destination.as_str(), destination);
        assert_eq!(deletion.source, ORDERS);
        assert_eq!(deletion.position.get(), 7);
        assert!(deletion.payload().is_empty());
        let id = format!("{destination}:{stream_id}:deleted:7");
        assert_eq!(deletion.id().as_str(), id);
        let attributes: Vec<(&str, String)> = deletion
            .attributes()
            .into_iter()
            .map(|(name, value)| (name, value.into_owned()))
            .collect();
        assert_eq!(
            attributes,
            [
                ("specversion", "1.0".to_owned()),
                ("id", id),
                ("source", "pges:orders".into()),
                ("type", "$stream-deleted".into()),
                ("subject", stream_id.to_string()),
                ("pgesposition", "7".into()),
            ]
        );
    }
}

#[test]
fn typed_drops_deletions_by_default() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            deleted(2, stream_id, ORDERS),
            deleted(3, stream::StreamId::new_v7(), PAYMENTS),
        ],
        event::OnUnknown::Fail,
    );

    let messages = typed_orders().messages(&batch).unwrap();

    assert_eq!(messages.len(), 1);
    assert!(matches!(messages[0].body, message::Body::Event { .. }));
}

#[test]
fn deletions_drop_drops_them() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            deleted(2, stream_id, ORDERS),
        ],
        event::OnUnknown::Fail,
    );

    let raw = map::Raw::new()
        .deletions(map::Deletions::Drop)
        .messages(&batch)
        .unwrap();
    let typed = typed_orders()
        .deletions(map::Deletions::Forward)
        .deletions(map::Deletions::Drop)
        .messages(&batch)
        .unwrap();

    for messages in [raw, typed] {
        assert_eq!(messages.len(), 1);
        assert!(matches!(messages[0].body, message::Body::Event { .. }));
    }
}

#[test]
fn unrecognised_system_events_are_skipped() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            batch::RawRecorded::System(batch::SystemEvent::Unrecognised {
                position: position::Position::new(2).unwrap(),
                type_name: "$future".into(),
                stream_id,
            }),
        ],
        event::OnUnknown::Fail,
    );

    assert_eq!(map::Raw::new().messages(&batch).unwrap().len(), 1);
    let typed = typed_orders()
        .deletions(map::Deletions::Forward)
        .messages(&batch)
        .unwrap();
    assert_eq!(typed.len(), 1);
}

#[test]
fn unknown_type_follows_on_unknown() {
    let stream_id = stream::StreamId::new_v7();
    let records = || {
        vec![
            Raw {
                position: 1,
                stream: stream_id,
                category: ORDERS,
                version: 1,
                type_name: "order.future",
                schema_version: 1,
                data: b"{}",
            }
            .event(),
            placed(2, stream_id, 2, br#"{"total":2}"#),
        ]
    };
    let mut mapper = typed_orders();

    let skipped = mapper
        .messages(&batch::Batch::for_tests(records(), event::OnUnknown::Skip))
        .unwrap();
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].position.get(), 2);

    let error = mapper
        .messages(&batch::Batch::for_tests(records(), event::OnUnknown::Fail))
        .unwrap_err();
    assert!(
        matches!(
            &error,
            map::MapError::Decode(batch::DecodeError::UnknownEvent { position, type_name, .. })
                if position.get() == 1 && type_name == "order.future"
        ),
        "{error:?}"
    );
}

#[test]
fn undecodable_data_is_a_decode_error() {
    let batch = batch::Batch::for_tests(
        vec![placed(1, stream::StreamId::new_v7(), 1, b"not json")],
        event::OnUnknown::Skip,
    );

    let error = typed_orders().messages(&batch).unwrap_err();

    assert!(
        matches!(
            &error,
            map::MapError::Decode(batch::DecodeError::Codec { .. })
        ),
        "{error:?}"
    );
}

/// A public type JSON cannot encode: its map keys are not strings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_orders")]
enum Unencodable {
    #[event(name = "public.order_keyed")]
    Keyed {
        by: std::collections::BTreeMap<Vec<u8>, u32>,
    },
}

#[test]
fn unencodable_mapped_event_names_its_position() {
    let batch = batch::Batch::for_tests(
        vec![placed(5, stream::StreamId::new_v7(), 1, br#"{"total":9}"#)],
        event::OnUnknown::Fail,
    );
    let mut mapper = map::Typed::new()
        .map::<OrderEvent, Unencodable>(|_| {
            Some(Unencodable::Keyed {
                by: [(vec![1], 1)].into(),
            })
        })
        .unwrap();

    let error = mapper.messages(&batch).unwrap_err();

    assert!(
        matches!(&error, map::MapError::Encode { position, .. } if position.get() == 5),
        "{error:?}"
    );
    assert!(matches!(
        handler::HandlerError::from(error),
        handler::HandlerError::Fatal(_)
    ));
}

#[test]
fn time_is_fixed_width_utc_with_milliseconds() {
    let cases = [
        (1_700_000_000, 0, "2023-11-14T22:13:20.000Z"),
        (1_700_000_000, 500, "2023-11-14T22:13:20.500Z"),
        (1_709_164_800, 7, "2024-02-29T00:00:00.007Z"),
        (0, 1, "1970-01-01T00:00:00.001Z"),
    ];
    for (seconds, millis, expected) in cases {
        let record = Raw {
            position: 1,
            stream: stream::StreamId::new_v7(),
            category: ORDERS,
            version: 1,
            type_name: "order.placed",
            schema_version: 1,
            data: b"{}",
        }
        .event_with(commit_at(seconds, millis), metadata::Metadata::default());
        let batch = batch::Batch::for_tests(vec![record], event::OnUnknown::Fail);

        let messages = map::Raw::new().messages(&batch).unwrap();

        assert_eq!(
            attribute(&messages[0], "time").as_deref(),
            Some(expected),
            "{seconds}.{millis}"
        );
    }
}

/// What a custom mapper builds: the constructors set the typed fields, and an extension it adds is rendered
/// with each binding's prefix and encoding, after the relay's attributes.
#[test]
fn outbound_message_constructors_and_extensions() {
    let stream_id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    let record = Raw {
        position: 9,
        stream: stream_id,
        category: ORDERS,
        version: 2,
        type_name: "order.placed",
        schema_version: 1,
        data: br#"{"total":3}"#,
    }
    .event_with(commit_id, metadata::Metadata::default());
    let batch::RawRecorded::Event(raw) = record else {
        unreachable!()
    };

    let mapped = message::OutboundMessage::mapped(&raw, &PublicOrder::Placed { total: 3 }).unwrap();
    assert_eq!(mapped.destination, PUBLIC_ORDERS);
    assert_eq!(mapped.source, ORDERS);
    assert_eq!(version_of(&mapped), Some(2));
    assert_eq!(mapped.payload(), br#"{"total":3}"#);

    let stored = message::OutboundMessage::stored(&raw, event::ContentType::JSON)
        .with_destination(PUBLIC_ORDERS);
    assert_eq!(stored.destination, PUBLIC_ORDERS);
    assert_eq!(stored.id(), mapped.id());

    let mut deletion =
        message::OutboundMessage::deletion(position::Position::new(10).unwrap(), stream_id, ORDERS);
    assert_eq!(deletion.destination, ORDERS);
    assert_eq!(deletion.body, message::Body::Deleted);
    let tenant = pges_relay::extension_name!("tenant");
    deletion
        .extensions
        .push(wire::Extension::new(tenant, "Caf\u{e9} 7").unwrap());

    assert_eq!(
        deletion
            .attributes()
            .last()
            .map(|(n, v)| (*n, v.to_string())),
        Some(("tenant", "Caf\u{e9} 7".to_owned()))
    );
    let kafka = deletion.headers(wire::Binding::Kafka);
    assert_eq!(
        kafka.last().map(|(n, v)| (n.as_ref(), v.as_ref())),
        Some(("ce_tenant", "Caf\u{e9} 7"))
    );
    let nats = deletion.headers(wire::Binding::Nats);
    assert_eq!(
        nats.last().map(|(n, v)| (n.as_ref(), v.as_ref())),
        Some(("ce-tenant", "Caf%C3%A9%207"))
    );
}

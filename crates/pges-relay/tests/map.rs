//! The mappers: batches built without a database, turned into outbound messages.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::{NoContext, Timestamp, Uuid};

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{map, message};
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

fn header<'m>(message: &'m message::OutboundMessage, name: &str) -> Option<&'m str> {
    message
        .headers
        .iter()
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value.as_str())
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

#[test]
fn raw_forwards_bytes_and_headers() {
    let stream_id = stream::StreamId::new_v7();
    let commit_id = commit_at_known_time();
    let correlation = metadata::CorrelationId::new_v7();
    let causation = metadata::CausationId::from_uuid(Uuid::now_v7());
    let traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let mut meta = metadata::Metadata::default();
    meta.correlation_id = Some(correlation);
    meta.causation_id = Some(causation);
    meta.trace = Some(metadata::TraceContext::new(traceparent));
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
    assert!(matches!(message.kind, message::Kind::Event));
    assert_eq!(message.key, stream_id);
    assert_eq!(message.id, format!("{stream_id}:3"));
    assert_eq!(message.category, ORDERS);
    assert_eq!(message.position.get(), 42);
    assert_eq!(message.payload, Bytes::from_static(br#"{"total":9}"#));
    let expected: Vec<(&str, String)> = vec![
        ("pges-id", format!("{stream_id}:3")),
        ("pges-stream", stream_id.to_string()),
        ("pges-category", "orders".into()),
        ("pges-version", "3".into()),
        ("pges-position", "42".into()),
        ("pges-commit", commit_id.to_string()),
        ("pges-recorded-at", "2023-11-14T22:13:20.123Z".into()),
        ("pges-type", "order.placed".into()),
        ("pges-schema-version", "2".into()),
        ("content-type", "application/json".into()),
        ("pges-correlation", correlation.to_string()),
        ("pges-causation", causation.to_string()),
        ("traceparent", traceparent.into()),
    ];
    let headers: Vec<(&str, String)> = message
        .headers
        .iter()
        .map(|(name, value)| (name.as_ref(), value.clone()))
        .collect();
    assert_eq!(headers, expected);

    let custom = map::Raw::new()
        .content_type("application/x-protobuf")
        .messages(&batch)
        .unwrap();
    assert_eq!(
        header(&custom[0], "content-type"),
        Some("application/x-protobuf")
    );
}

#[test]
fn raw_omits_absent_metadata_headers() {
    let batch = batch::Batch::for_tests(
        vec![placed(1, stream::StreamId::new_v7(), 1, b"{}")],
        event::OnUnknown::Fail,
    );

    let messages = map::Raw::new().messages(&batch).unwrap();

    assert_eq!(header(&messages[0], "pges-correlation"), None);
    assert_eq!(header(&messages[0], "pges-causation"), None);
    assert_eq!(header(&messages[0], "traceparent"), None);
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
    let mut mapper = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(order_mapping)
        .content_type("application/vnd.orders+json");

    let messages = mapper.messages(&batch).unwrap();

    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert!(matches!(message.kind, message::Kind::Event));
    assert_eq!(message.key, stream_id);
    assert_eq!(message.id, format!("{stream_id}:1"));
    assert_eq!(message.category.as_str(), "public_orders");
    assert_eq!(message.position.get(), 5);
    assert_eq!(message.payload, Bytes::from_static(br#"{"total":7}"#));
    assert_eq!(header(message, "pges-type"), Some("public.order_placed"));
    assert_eq!(header(message, "pges-schema-version"), Some("1"));
    assert_eq!(header(message, "pges-category"), Some("orders"));
    assert_eq!(header(message, "pges-version"), Some("1"));
    assert_eq!(
        header(message, "content-type"),
        Some("application/vnd.orders+json")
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
        .map::<OrderEvent, PublicOrder>(order_mapping);

    let messages = mapper.messages(&batch).unwrap();

    let seen: Vec<(u64, &str, String)> = messages
        .iter()
        .map(|m| (m.position.get(), m.category.as_str(), m.id.clone()))
        .collect();
    assert_eq!(
        seen,
        [
            (1, "public_orders", format!("{order}:1")),
            (2, "public_invoices", format!("{invoice}:1")),
            (3, "public_orders", format!("{order}:2")),
            (4, "public_invoices", format!("{invoice}:2")),
        ]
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
    let mut mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(order_mapping);

    let error = mapper.messages(&batch).unwrap_err();

    assert!(matches!(error, map::MapError::Unmapped(category) if category == PAYMENTS));
    assert!(error.to_string().contains("payments"), "{error}");
    assert!(matches!(
        handler::HandlerError::from(error),
        handler::HandlerError::Fatal(_)
    ));
}

#[test]
fn raw_for_unmapped_forwards_the_rest() {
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
    let mut mapper = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(order_mapping)
        .raw_for_unmapped();

    let messages = mapper.messages(&batch).unwrap();

    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].category.as_str(), "public_orders");
    let forwarded = &messages[1];
    assert_eq!(forwarded.category, PAYMENTS);
    assert_eq!(forwarded.id, format!("{payment_stream}:4"));
    assert_eq!(forwarded.payload, Bytes::from_static(br#"{"cents":100}"#));
    assert_eq!(header(forwarded, "pges-type"), Some("payment.taken"));
    assert_eq!(header(forwarded, "pges-schema-version"), Some("3"));
}

#[test]
fn deletion_becomes_tombstone_message() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            deleted(7, stream_id, ORDERS),
        ],
        event::OnUnknown::Fail,
    );

    let raw = map::Raw::new().messages(&batch).unwrap();
    let typed = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(order_mapping)
        .messages(&batch)
        .unwrap();

    for (messages, category) in [(&raw, "orders"), (&typed, "public_orders")] {
        assert_eq!(messages.len(), 2);
        let tombstone = &messages[1];
        assert!(matches!(tombstone.kind, message::Kind::Deleted));
        assert_eq!(tombstone.key, stream_id);
        assert_eq!(tombstone.id, format!("{stream_id}:deleted:7"));
        assert_eq!(tombstone.category.as_str(), category);
        assert_eq!(tombstone.position.get(), 7);
        assert!(tombstone.payload.is_empty());
        assert_eq!(header(tombstone, "pges-type"), Some("$stream-deleted"));
        assert_eq!(
            header(tombstone, "pges-id"),
            Some(format!("{stream_id}:deleted:7").as_str())
        );
        assert_eq!(
            header(tombstone, "pges-stream"),
            Some(stream_id.to_string().as_str())
        );
        assert_eq!(header(tombstone, "pges-category"), Some("orders"));
        assert_eq!(header(tombstone, "pges-position"), Some("7"));
    }
}

#[test]
fn drop_deletions_drops_them() {
    let stream_id = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![
            placed(1, stream_id, 1, br#"{"total":1}"#),
            deleted(2, stream_id, ORDERS),
        ],
        event::OnUnknown::Fail,
    );
    let mut mapper = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(order_mapping)
        .drop_deletions();

    let messages = mapper.messages(&batch).unwrap();

    assert_eq!(messages.len(), 1);
    assert!(matches!(messages[0].kind, message::Kind::Event));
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
    let typed = map::Typed::new()
        .map::<OrderEvent, PublicOrder>(order_mapping)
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
    let mut mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(order_mapping);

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
    let mut mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(order_mapping);

    let error = mapper.messages(&batch).unwrap_err();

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
    let mut mapper = map::Typed::new().map::<OrderEvent, Unencodable>(|_| {
        Some(Unencodable::Keyed {
            by: [(vec![1], 1)].into(),
        })
    });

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
fn recorded_at_is_fixed_width_utc_with_milliseconds() {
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
            header(&messages[0], "pges-recorded-at"),
            Some(expected),
            "{seconds}.{millis}"
        );
    }
}

#[test]
fn outbound_message_new_sets_every_field() {
    let stream_id = stream::StreamId::new_v7();
    let position = position::Position::new(9).unwrap();

    let message = message::OutboundMessage::new(
        message::Kind::Deleted,
        stream_id,
        "id".into(),
        ORDERS,
        position,
        vec![
            ("pges-type".into(), "$stream-deleted".into()),
            (format!("x-{}", "tenant").into(), "tenant-7".into()),
        ],
        Bytes::new(),
    );

    assert!(matches!(message.kind, message::Kind::Deleted));
    assert_eq!(message.key, stream_id);
    assert_eq!(message.id, "id");
    assert_eq!(message.category, ORDERS);
    assert_eq!(message.position, position);
    assert_eq!(header(&message, "pges-type"), Some("$stream-deleted"));
    assert_eq!(header(&message, "x-tenant"), Some("tenant-7"));
    assert!(message.payload.is_empty());
}

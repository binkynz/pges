//! The NATS JetStream sink against a real server: CloudEvents headers and message ids, server-side dedupe
//! of a republished batch, ids unique across destinations, error classes, and the stream setup check.

#![cfg(feature = "nats")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use anyhow::Result;
use async_nats::jetstream;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{
    consume,
    map::{self, Mapper as _},
    message, nats,
    sink::{self, Sink as _},
    wire,
};
use pges_subscribe::batch;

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
const WINDOW: Duration = Duration::from_secs(120);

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
        Bytes::from(format!(r#"{{"n":{version}}}"#)),
    ))
}

fn deletion(position: u64, stream_id: stream::StreamId) -> batch::RawRecorded {
    batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
        position: position::Position::new(position).unwrap(),
        stream_id,
        category: JOBS,
    })
}

/// Two streams, interleaved: a v1, b v1, a v2, b v2, a v3.
fn two_streams() -> (
    stream::StreamId,
    stream::StreamId,
    Vec<message::OutboundMessage>,
) {
    let (a, b) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    let records = vec![
        record(1, a, 1),
        record(2, b, 1),
        record(3, a, 2),
        record(4, b, 2),
        record(5, a, 3),
    ];
    let batch = batch::Batch::for_tests(records, event::OnUnknown::Fail);
    let messages = map::Raw::new().messages(&batch).unwrap();

    (a, b, messages)
}

fn header<'m>(message: &'m jetstream::message::StreamMessage, name: &str) -> &'m str {
    message
        .headers
        .get(name)
        .unwrap_or_else(|| panic!("header {name} missing"))
        .as_str()
}

fn decode<T: event::Event>(message: &jetstream::message::StreamMessage) -> consume::Envelope<T> {
    consume::decode(wire::Binding::Nats, &message.headers, &message.payload).unwrap()
}

/// The versions of `stream_id`'s messages, in stream order.
fn versions(
    messages: &[jetstream::message::StreamMessage],
    stream_id: stream::StreamId,
) -> Vec<u64> {
    messages
        .iter()
        .map(decode::<JobEvent>)
        .filter(|envelope| envelope.stream_id == stream_id)
        .filter_map(|envelope| envelope.version().map(version::Version::get))
        .collect()
}

#[tokio::test]
async fn nats_publishes_cloudevents_with_msg_id() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (a, b, sent) = two_streams();
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), sent.len());
    for message in &sent {
        let id = message.id();
        let subject = format!("{}.jobs", target.prefix);
        let copy = stored
            .iter()
            .find(|m| header(m, "Nats-Msg-Id") == format!("{subject}|{id}"))
            .unwrap_or_else(|| panic!("{id} not stored"));
        assert_eq!(copy.subject.as_str(), subject);
        assert_eq!(header(copy, "ce-id"), id.as_str());
        assert_eq!(header(copy, "ce-specversion"), "1.0");
        assert_eq!(copy.payload, message.payload());
        for (name, value) in message.headers(wire::Binding::Nats) {
            assert_eq!(header(copy, &name), value, "header {name}");
        }
        let envelope = decode::<JobEvent>(copy);
        assert_eq!(envelope.stream_id, message.stream_id);
        assert_eq!(envelope.source, JOBS);
        assert_eq!(envelope.position, message.position);
    }
    assert_eq!(versions(&stored, a), [1, 2, 3]);
    assert_eq!(versions(&stored, b), [1, 2]);

    target.delete().await
}

/// A type name and an extension value outside visible ASCII arrive percent-encoded and decode back to what
/// was sent.
#[tokio::test]
async fn nats_percent_encodes_values_and_carries_extensions() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let a = stream::StreamId::new_v7();
    let raw = batch::RawEvent::for_tests(
        position::Position::new(1).unwrap(),
        a,
        JOBS,
        category::CategoryId::new(1),
        version::Version::new(1).unwrap(),
        commit::CommitId::generate(),
        metadata::Metadata::default(),
        "job noted \u{20ac}",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(br#"{"n":1}"#),
    );
    let mut message = message::OutboundMessage::stored(&raw, event::ContentType::JSON);
    let region = pges_relay::extension_name!("region");
    message.add_extension(wire::Extension::new(region, "S\u{e3}o Paulo").unwrap());
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(std::slice::from_ref(&message)).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), 1);
    assert_eq!(header(&stored[0], "ce-type"), "job%20noted%20%E2%82%AC");
    assert_eq!(header(&stored[0], "ce-region"), "S%C3%A3o%20Paulo");
    let envelope = decode::<JobEvent>(&stored[0]);
    assert!(
        matches!(&envelope.body, consume::Body::Unknown { type_name, .. } if type_name == "job noted \u{20ac}"),
        "{envelope:?}"
    );

    target.delete().await
}

#[tokio::test]
async fn nats_subject_route_overrides_prefix() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();
    let custom = nats::Subject::parse(format!("{}.custom.jobs", target.prefix))?;
    let route = custom.clone();
    let mut sink = nats::NatsSink::new(target.js.clone(), pges_relay::subject_prefix!("unused"))
        .subject(move |_| route.clone());

    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), sent.len());
    for message in &stored {
        assert_eq!(message.subject.as_str(), custom.as_str());
    }

    target.delete().await
}

#[tokio::test]
async fn nats_server_dedupes_republished_batch() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (a, b, sent) = two_streams();
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(&sent).await?;
    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), sent.len());
    assert_eq!(versions(&stored, a), [1, 2, 3]);
    assert_eq!(versions(&stored, b), [1, 2]);

    target.delete().await
}

/// A raw relay and a typed relay of the same events into one JetStream stream: the ids differ by
/// destination, so the server keeps both relays' messages, and still drops each one's republished copies.
#[tokio::test]
async fn nats_keeps_one_event_relayed_to_two_destinations() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let a = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![record(1, a, 1), record(2, a, 2), deletion(3, a)],
        event::OnUnknown::Fail,
    );
    let raw = map::Raw::new().messages(&batch)?;
    let typed = map::Typed::new()
        .map::<JobEvent, PublicJob>(|e| {
            let JobEvent::Noted { n } = e.event;
            Some(PublicJob::Noted { n })
        })?
        .deletions(map::Deletions::Forward)
        .messages(&batch)?;
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    for _ in 0..2 {
        sink.publish(&raw).await?;
        sink.publish(&typed).await?;
    }

    let stored = target.messages().await?;
    assert_eq!(stored.len(), raw.len() + typed.len());
    let subjects: Vec<&str> = stored.iter().map(|m| m.subject.as_str()).collect();
    let (jobs, public) = (
        format!("{}.jobs", target.prefix),
        format!("{}.public_jobs", target.prefix),
    );
    assert_eq!(subjects, [&jobs, &jobs, &jobs, &public, &public, &public]);
    for message in &stored {
        assert_eq!(header(message, "ce-source"), "pges:jobs");
    }

    target.delete().await
}

#[tokio::test]
async fn nats_missing_stream_is_transient() -> Result<()> {
    let js = common::nats::jetstream().await?;
    let (_, _, sent) = two_streams();

    let mut nowhere = nats::NatsSink::new(js, pges_relay::subject_prefix!("pges_no_stream_here"));
    let error = nowhere.publish(&sent[..1]).await.unwrap_err();
    assert!(
        matches!(error, sink::PublishError::Transient(_)),
        "{error:?}"
    );

    Ok(())
}

#[tokio::test]
async fn nats_publishes_deletion_with_id_and_empty_payload() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let a = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(
        vec![record(1, a, 1), deletion(2, a)],
        event::OnUnknown::Fail,
    );
    let sent = map::Raw::new().messages(&batch)?;
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), 2);
    let deleted = &stored[1];
    assert_eq!(
        header(deleted, "Nats-Msg-Id"),
        format!("{}.jobs|jobs:{a}:deleted:2", target.prefix)
    );
    assert_eq!(header(deleted, "ce-id"), format!("jobs:{a}:deleted:2"));
    assert_eq!(header(deleted, "ce-type"), "$stream-deleted");
    assert_eq!(header(deleted, "ce-subject"), a.to_string());
    assert!(deleted.headers.get("ce-datacontenttype").is_none());
    assert!(deleted.payload.is_empty());
    assert_eq!(deleted.subject.as_str(), format!("{}.jobs", target.prefix));
    assert_eq!(decode::<JobEvent>(deleted).body, consume::Body::Deleted);

    target.delete().await
}

#[tokio::test]
async fn nats_oversized_messages_are_fatal() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();
    let with_payload = |size: usize| {
        let mut message = sent[0].clone();
        if let message::Body::Event { payload, .. } = &mut message.body {
            *payload = Bytes::from(vec![b'x'; size]);
        }
        message
    };

    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());
    let error = sink
        .publish(&[with_payload(2 * 1024 * 1024)])
        .await
        .unwrap_err();
    assert!(matches!(error, sink::PublishError::Fatal(_)), "{error:?}");
    assert!(target.messages().await?.is_empty());

    let limited = format!("{}_limited", target.name);
    let limited_prefix = nats::SubjectPrefix::parse(format!("{}_limited", target.prefix))?;
    target
        .js
        .create_stream(jetstream::stream::Config {
            name: limited.clone(),
            subjects: vec![limited_prefix.wildcard()],
            storage: jetstream::stream::StorageType::Memory,
            max_message_size: 1024,
            ..Default::default()
        })
        .await?;
    let mut sink = nats::NatsSink::new(target.js.clone(), limited_prefix);
    let error = sink.publish(&[with_payload(2048)]).await.unwrap_err();
    assert!(matches!(error, sink::PublishError::Fatal(_)), "{error:?}");
    target.js.delete_stream(&limited).await?;

    target.delete().await
}

#[tokio::test]
async fn ensure_stream_rejects_short_window() -> Result<()> {
    let (short, long) = (pges_core::interval!(30 s), pges_core::interval!(60 s));
    let target = common::nats::TestStream::new(short.get()).await?;
    let sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.ensure_stream(&target.name, short).await?;
    let error = sink.ensure_stream(&target.name, long).await.unwrap_err();
    assert!(
        matches!(
            error,
            nats::EnsureError::WindowTooShort { actual, required }
                if actual == short.get() && required == long.get()
        ),
        "{error:?}"
    );
    let error = sink
        .ensure_stream("pges_no_such_stream", short)
        .await
        .unwrap_err();
    assert!(matches!(error, nats::EnsureError::Missing), "{error:?}");

    target.delete().await
}

#[tokio::test]
async fn ensure_stream_rejects_uncaptured_subjects() -> Result<()> {
    let short = pges_core::interval!(30 s);
    let target = common::nats::TestStream::new(short.get()).await?;

    let other_prefix = nats::SubjectPrefix::parse(format!("{}x", target.prefix))?;
    let elsewhere = nats::NatsSink::new(target.js.clone(), other_prefix.clone());
    let error = elsewhere
        .ensure_stream(&target.name, short)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, nats::EnsureError::NotCaptured { subjects } if *subjects == other_prefix.wildcard()),
        "{error:?}"
    );

    // A custom route: its own subjects are checked, and the prefix check refuses to guess them.
    let captured = nats::Subject::parse(format!("{}.orders", target.prefix))?;
    let outside = nats::Subject::parse(format!("{}x.orders", target.prefix))?;
    let route = captured.clone();
    let custom = nats::NatsSink::new(target.js.clone(), target.prefix.clone())
        .subject(move |_| route.clone());
    custom
        .ensure_stream_captures(&target.name, std::slice::from_ref(&captured), short)
        .await?;
    let error = custom
        .ensure_stream_captures(&target.name, &[captured, outside.clone()], short)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, nats::EnsureError::NotCaptured { subjects } if subjects == outside.as_str()),
        "{error:?}"
    );
    let error = custom.ensure_stream(&target.name, short).await.unwrap_err();
    assert!(matches!(error, nats::EnsureError::CustomRoute), "{error:?}");

    target.delete().await
}

/// Two relays publishing the same events under one category to two prefixes, both captured by one JetStream
/// stream: the CloudEvents ids are equal, but the `Nats-Msg-Id`s carry the subject, so the server keeps each
/// route's messages and still drops each route's republished copies.
#[tokio::test]
async fn nats_keeps_one_event_relayed_to_two_prefixes() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();
    let first = nats::SubjectPrefix::parse(format!("{}.first", target.prefix))?;
    let second = nats::SubjectPrefix::parse(format!("{}.second", target.prefix))?;
    let mut sinks = [
        nats::NatsSink::new(target.js.clone(), first.clone()),
        nats::NatsSink::new(target.js.clone(), second.clone()),
    ];

    for _ in 0..2 {
        for sink in &mut sinks {
            sink.publish(&sent).await?;
        }
    }

    let stored = target.messages().await?;
    assert_eq!(stored.len(), 2 * sent.len());
    for prefix in [&first, &second] {
        let subject = prefix.subject(JOBS);
        let ids: Vec<&str> = stored
            .iter()
            .filter(|m| m.subject.as_str() == subject.as_str())
            .map(|m| header(m, "ce-id"))
            .collect();
        let expected: Vec<String> = sent.iter().map(|m| m.id().to_string()).collect();
        assert_eq!(ids, expected, "{subject}");
    }

    target.delete().await
}

/// The commit's trace goes as the CloudEvents attributes and as the plain W3C headers, unencoded.
#[tokio::test]
async fn nats_sends_plain_trace_headers() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let mut trace =
        metadata::TraceContext::new("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    trace.tracestate = Some("rojo=00f067aa0ba902b7, congo=t61rcWkgMzE".into());
    let mut meta = metadata::Metadata::default();
    meta.trace = Some(trace.clone());
    let raw = batch::RawEvent::for_tests(
        position::Position::new(1).unwrap(),
        stream::StreamId::new_v7(),
        JOBS,
        category::CategoryId::new(1),
        version::Version::new(1).unwrap(),
        commit::CommitId::generate(),
        meta,
        "job.noted",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(br#"{"n":1}"#),
    );
    let message = message::OutboundMessage::stored(&raw, event::ContentType::JSON);
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(std::slice::from_ref(&message)).await?;

    let stored = target.messages().await?;
    assert_eq!(header(&stored[0], "traceparent"), trace.traceparent);
    assert_eq!(
        header(&stored[0], "tracestate"),
        "rojo=00f067aa0ba902b7, congo=t61rcWkgMzE"
    );
    assert_eq!(
        header(&stored[0], "ce-tracestate"),
        "rojo=00f067aa0ba902b7,%20congo=t61rcWkgMzE"
    );
    assert_eq!(decode::<JobEvent>(&stored[0]).trace, Some(trace));

    target.delete().await
}

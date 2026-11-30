//! The NATS JetStream sink against a real server: headers and message ids, server-side dedupe of a
//! republished batch, error classes, and the stream setup check.

#![cfg(feature = "nats")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use anyhow::Result;
use async_nats::jetstream;
use bytes::Bytes;

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{
    map::{self, Mapper as _},
    message, nats,
    sink::{self, Sink as _},
};
use pges_subscribe::batch;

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

/// The `pges-version` values of `stream_id`'s messages, in stream order.
fn versions(
    messages: &[jetstream::message::StreamMessage],
    stream_id: stream::StreamId,
) -> Vec<u64> {
    messages
        .iter()
        .filter(|m| header(m, "pges-stream") == stream_id.to_string())
        .map(|m| header(m, "pges-version").parse().unwrap())
        .collect()
}

#[tokio::test]
async fn nats_publishes_with_headers_and_msg_id() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (a, b, sent) = two_streams();
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), sent.len());
    for message in &sent {
        let copy = stored
            .iter()
            .find(|m| header(m, "Nats-Msg-Id") == message.id)
            .unwrap_or_else(|| panic!("{} not stored", message.id));
        assert_eq!(copy.subject.as_str(), format!("{}.jobs", target.prefix));
        assert_eq!(header(copy, "pges-id"), message.id);
        assert_eq!(copy.payload, message.payload);
        for (name, value) in &message.headers {
            assert_eq!(header(copy, name), value, "header {name}");
        }
    }
    assert_eq!(versions(&stored, a), [1, 2, 3]);
    assert_eq!(versions(&stored, b), [1, 2]);

    target.delete().await
}

#[tokio::test]
async fn nats_subject_closure_overrides_prefix() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();
    let prefix = target.prefix.clone();
    let mut sink = nats::NatsSink::new(target.js.clone(), "unused")
        .subject(move |m| format!("{prefix}.custom.{}", m.category));

    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), sent.len());
    for message in &stored {
        assert_eq!(
            message.subject.as_str(),
            format!("{}.custom.jobs", target.prefix)
        );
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

#[tokio::test]
async fn nats_missing_stream_is_transient() -> Result<()> {
    let js = common::nats::jetstream().await?;
    let (_, _, sent) = two_streams();

    let mut nowhere = nats::NatsSink::new(js, "pges_no_stream_here");
    let error = nowhere.publish(&sent[..1]).await.unwrap_err();
    assert!(matches!(error, sink::SinkError::Transient(_)), "{error:?}");

    Ok(())
}

#[tokio::test]
async fn nats_invalid_subject_is_fatal() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();

    let mut bad_prefix = nats::NatsSink::new(target.js.clone(), "bad prefix");
    let error = bad_prefix.publish(&sent[..1]).await.unwrap_err();
    assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");

    let prefix = target.prefix.clone();
    let mut spaced = nats::NatsSink::new(target.js.clone(), "unused")
        .subject(move |_| format!("{prefix}.has space"));
    let error = spaced.publish(&sent[..1]).await.unwrap_err();
    assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");
    assert!(target.messages().await?.is_empty());

    target.delete().await
}

#[tokio::test]
async fn nats_publishes_deletion_with_id_and_empty_payload() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let a = stream::StreamId::new_v7();
    let records = vec![
        record(1, a, 1),
        batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
            position: position::Position::new(2).unwrap(),
            stream_id: a,
            category: JOBS,
        }),
    ];
    let batch = batch::Batch::for_tests(records, event::OnUnknown::Fail);
    let sent = map::Raw::new().messages(&batch)?;
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    sink.publish(&sent).await?;

    let stored = target.messages().await?;
    assert_eq!(stored.len(), 2);
    let deletion = &stored[1];
    assert_eq!(header(deletion, "Nats-Msg-Id"), format!("{a}:deleted:2"));
    assert_eq!(header(deletion, "pges-type"), "$stream-deleted");
    assert_eq!(header(deletion, "pges-stream"), a.to_string());
    assert!(deletion.payload.is_empty());
    assert_eq!(deletion.subject.as_str(), format!("{}.jobs", target.prefix));

    target.delete().await
}

#[tokio::test]
async fn nats_invalid_header_names_are_fatal_and_send_nothing() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());

    for name in ["", "x:y", "x y", "x\ny", "caf\u{e9}"] {
        let mut bad = sent[1].clone();
        bad.headers.push((name.to_owned().into(), "v".into()));
        let error = sink.publish(&[sent[0].clone(), bad]).await.unwrap_err();
        assert!(
            matches!(error, sink::SinkError::Fatal(_)),
            "{name:?}: {error:?}"
        );
    }
    assert!(target.messages().await?.is_empty());

    target.delete().await
}

#[tokio::test]
async fn nats_oversized_messages_are_fatal() -> Result<()> {
    let target = common::nats::TestStream::new(WINDOW).await?;
    let (_, _, sent) = two_streams();

    let mut oversized = sent[0].clone();
    oversized.payload = Bytes::from(vec![b'x'; 2 * 1024 * 1024]);
    let mut sink = nats::NatsSink::new(target.js.clone(), target.prefix.clone());
    let error = sink.publish(&[oversized]).await.unwrap_err();
    assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");
    assert!(target.messages().await?.is_empty());

    let limited = format!("{}_limited", target.name);
    target
        .js
        .create_stream(jetstream::stream::Config {
            name: limited.clone(),
            subjects: vec![format!("{}_limited.>", target.prefix)],
            storage: jetstream::stream::StorageType::Memory,
            max_message_size: 1024,
            ..Default::default()
        })
        .await?;
    let mut over_limit = sent[0].clone();
    over_limit.payload = Bytes::from(vec![b'x'; 2048]);
    let mut sink = nats::NatsSink::new(target.js.clone(), format!("{}_limited", target.prefix));
    let error = sink.publish(&[over_limit]).await.unwrap_err();
    assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");
    target.js.delete_stream(&limited).await?;

    target.delete().await
}

#[tokio::test]
async fn ensure_stream_rejects_short_window() -> Result<()> {
    let (short, long) = (pges_core::interval!(30 s), pges_core::interval!(60 s));
    let target = common::nats::TestStream::new(short.get()).await?;
    let subjects = format!("{}.>", target.prefix);

    nats::ensure_stream(&target.js, &target.name, &subjects, short).await?;
    let error = nats::ensure_stream(&target.js, &target.name, &subjects, long)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            nats::EnsureError::WindowTooShort { actual, required }
                if actual == short.get() && required == long
        ),
        "{error:?}"
    );
    let error = nats::ensure_stream(&target.js, "pges_no_such_stream", &subjects, short)
        .await
        .unwrap_err();
    assert!(matches!(error, nats::EnsureError::Missing), "{error:?}");

    target.delete().await
}

#[tokio::test]
async fn ensure_stream_rejects_uncaptured_subjects() -> Result<()> {
    let short = pges_core::interval!(30 s);
    let target = common::nats::TestStream::new(short.get()).await?;

    let one_category = format!("{}.orders", target.prefix);
    nats::ensure_stream(&target.js, &target.name, &one_category, short).await?;
    let other_prefix = format!("{}x.>", target.prefix);
    let error = nats::ensure_stream(&target.js, &target.name, &other_prefix, short)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, nats::EnsureError::NotCaptured { subjects } if *subjects == other_prefix),
        "{error:?}"
    );

    target.delete().await
}

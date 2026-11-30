//! The NATS JetStream sink against a real server: headers and message ids, server-side dedupe of a
//! republished batch, error classes, and the stream setup check.

#![cfg(feature = "nats")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use anyhow::{Context as _, Result};
use async_nats::jetstream;
use bytes::Bytes;
use testcontainers::{
    GenericImage, ImageExt, ReuseDirective,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use uuid::Uuid;

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{
    map::{self, Mapper},
    message, nats,
    sink::{self, Sink},
};
use pges_subscribe::batch;

const IMAGE: &str = "nats";
const TAG: &str = "2.12.1-alpine";
const CONTAINER_NAME: &str = "pges-test-nats";
const CLIENT_PORT: u16 = 4222;
const JOBS: category::CategoryName = pges_core::category!("jobs");
const WINDOW: Duration = Duration::from_secs(120);

static SERVER: OnceCell<String> = OnceCell::const_new();

/// The shared NATS server with JetStream, a container started on first use and reused across runs, like
/// pges-testing's PostgreSQL one. `PGES_TEST_CPUSET` pins it to those CPUs. Remove it with
/// `docker rm -f pges-test-nats`.
async fn server() -> Result<&'static str> {
    let url = SERVER
        .get_or_try_init(|| async {
            let cpuset = std::env::var(pges_testing::toxiproxy::ENV_CPUSET).ok();
            let container = GenericImage::new(IMAGE, TAG)
                .with_exposed_port(CLIENT_PORT.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Server is ready"))
                .with_cmd(["nats-server", "-js"])
                .with_container_name(CONTAINER_NAME)
                .with_reuse(ReuseDirective::Always)
                .with_host_config_modifier(move |config| {
                    if let Some(cpuset) = &cpuset {
                        config.cpuset_cpus = Some(cpuset.clone());
                    }
                })
                .start()
                .await
                .context("starting the NATS container (is Docker running?)")?;
            let host = container.get_host().await?;
            let port = container.get_host_port_ipv4(CLIENT_PORT).await?;
            // Reused containers are never stopped by testcontainers; leaking the handle keeps it that way.
            std::mem::forget(container);
            anyhow::Ok(format!("nats://{host}:{port}"))
        })
        .await?;

    Ok(url)
}

async fn jetstream() -> Result<jetstream::Context> {
    let client = async_nats::connect(server().await?).await?;

    Ok(jetstream::new(client))
}

/// A JetStream stream of the test's own, capturing `{prefix}.>`. Delete it with [`TestStream::delete`].
struct TestStream {
    js: jetstream::Context,
    name: String,
    prefix: String,
}

impl TestStream {
    async fn new(duplicate_window: Duration) -> Result<Self> {
        let js = jetstream().await?;
        let id = Uuid::now_v7().simple().to_string();
        let (name, prefix) = (format!("t_{id}"), format!("t{id}"));
        js.create_stream(jetstream::stream::Config {
            name: name.clone(),
            subjects: vec![format!("{prefix}.>")],
            storage: jetstream::stream::StorageType::Memory,
            duplicate_window,
            ..Default::default()
        })
        .await?;

        Ok(Self { js, name, prefix })
    }

    async fn messages(&self) -> Result<Vec<jetstream::message::StreamMessage>> {
        let mut stream = self.js.get_stream(&self.name).await?;
        let count = stream.info().await?.state.messages;
        let mut messages = Vec::new();
        for sequence in 1..=count {
            messages.push(stream.get_raw_message(sequence).await?);
        }

        Ok(messages)
    }

    async fn delete(self) -> Result<()> {
        self.js.delete_stream(&self.name).await?;

        Ok(())
    }
}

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
    let target = TestStream::new(WINDOW).await?;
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
    let target = TestStream::new(WINDOW).await?;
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
    let target = TestStream::new(WINDOW).await?;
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
    let js = jetstream().await?;
    let (_, _, sent) = two_streams();

    let mut nowhere = nats::NatsSink::new(js, "pges_no_stream_here");
    let error = nowhere.publish(&sent[..1]).await.unwrap_err();
    assert!(matches!(error, sink::SinkError::Transient(_)), "{error:?}");

    Ok(())
}

#[tokio::test]
async fn nats_invalid_subject_is_fatal() -> Result<()> {
    let target = TestStream::new(WINDOW).await?;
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
    let target = TestStream::new(WINDOW).await?;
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
async fn nats_oversized_messages_are_fatal() -> Result<()> {
    let target = TestStream::new(WINDOW).await?;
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
    let short = Duration::from_secs(30);
    let target = TestStream::new(short).await?;

    nats::ensure_stream(&target.js, &target.name, short).await?;
    let error = nats::ensure_stream(&target.js, &target.name, short * 2)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            nats::EnsureError::WindowTooShort { actual, required }
                if actual == short && required == short * 2
        ),
        "{error:?}"
    );
    let error = nats::ensure_stream(&target.js, "pges_no_such_stream", short)
        .await
        .unwrap_err();
    assert!(matches!(error, nats::EnsureError::Missing), "{error:?}");

    target.delete().await
}

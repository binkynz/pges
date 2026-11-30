//! The Kafka sink against a real broker (Redpanda) and librdkafka's mock cluster: keys, partitions and order,
//! headers, deletions and tombstones, error classes, a full producer queue, and recreating a producer after
//! a fatal error.

#![cfg(feature = "kafka")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{collections::HashMap, time::Duration};

use anyhow::{Context as _, Result};
use bytes::Bytes;
use rdkafka::{
    ClientConfig, Message as _, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer as _},
    message::{BorrowedMessage, Headers as _},
    producer::Producer as _,
    types::{RDKafkaApiKey, RDKafkaRespErr},
};
use testcontainers::{
    GenericImage, ImageExt, ReuseDirective,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use uuid::Uuid;

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_relay::{
    kafka,
    map::{self, Mapper},
    message,
    sink::{self, Sink},
};
use pges_subscribe::batch;

const IMAGE: &str = "redpandadata/redpanda";
const TAG: &str = "v25.1.9";
const CONTAINER_NAME: &str = "pges-test-redpanda";
/// The Kafka port, the same inside the container and on the host: Redpanda advertises the address clients
/// connect to, so the mapping must be known before it starts. An unusual one, to avoid clashes.
const KAFKA_PORT: u16 = 39092;
const JOBS: category::CategoryName = pges_core::category!("jobs");
const PARTITIONS: i32 = 4;
const READ_TIMEOUT: Duration = Duration::from_secs(30);

static BROKER: OnceCell<String> = OnceCell::const_new();

/// The shared Redpanda broker, a container started on first use and reused across runs, like pges-testing's
/// PostgreSQL one, with topic auto-creation off. `PGES_TEST_CPUSET` pins it to those CPUs. Remove it with
/// `docker rm -f pges-test-redpanda`.
async fn broker() -> Result<&'static str> {
    let servers = BROKER
        .get_or_try_init(|| async {
            let cpuset = std::env::var(pges_testing::toxiproxy::ENV_CPUSET).ok();
            let kafka_addr = format!("0.0.0.0:{KAFKA_PORT}");
            let advertised = format!("127.0.0.1:{KAFKA_PORT}");
            let container = GenericImage::new(IMAGE, TAG)
                .with_exposed_port(KAFKA_PORT.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Successfully started Redpanda"))
                .with_cmd([
                    "redpanda",
                    "start",
                    "--mode",
                    "dev-container",
                    "--smp",
                    "1",
                    "--memory",
                    "512M",
                    "--kafka-addr",
                    &kafka_addr,
                    "--advertise-kafka-addr",
                    &advertised,
                    "--set",
                    "redpanda.auto_create_topics_enabled=false",
                ])
                .with_mapped_port(KAFKA_PORT, KAFKA_PORT.tcp())
                .with_container_name(CONTAINER_NAME)
                .with_reuse(ReuseDirective::Always)
                .with_host_config_modifier(move |config| {
                    if let Some(cpuset) = &cpuset {
                        config.cpuset_cpus = Some(cpuset.clone());
                    }
                })
                .start()
                .await
                .context("starting the Redpanda container (is Docker running?)")?;
            // Reused containers are never stopped by testcontainers; leaking the handle keeps it that way.
            std::mem::forget(container);
            anyhow::Ok(advertised)
        })
        .await?;

    Ok(servers)
}

fn producer_config(servers: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", servers);
    config
}

/// A topic of the test's own, `{prefix}.jobs`, with [`PARTITIONS`] partitions.
struct TestTopic {
    servers: &'static str,
    prefix: String,
    name: String,
}

impl TestTopic {
    async fn new() -> Result<Self> {
        let servers = broker().await?;
        let prefix = format!("t{}", Uuid::now_v7().simple());
        let name = format!("{prefix}.{JOBS}");
        let admin: AdminClient<DefaultClientContext> = producer_config(servers).create()?;
        let topic = NewTopic::new(&name, PARTITIONS, TopicReplication::Fixed(1));
        for result in admin.create_topics([&topic], &AdminOptions::new()).await? {
            result.map_err(|(topic, code)| anyhow::anyhow!("creating {topic}: {code}"))?;
        }

        Ok(Self {
            servers,
            prefix,
            name,
        })
    }

    fn sink(&self) -> Result<kafka::KafkaSink> {
        Ok(kafka::KafkaSink::new(
            producer_config(self.servers),
            self.prefix.clone(),
        )?)
    }

    /// Reads `count` messages from every partition, from the beginning.
    fn read(&self, count: usize) -> Result<Vec<Stored>> {
        let consumer: BaseConsumer = producer_config(self.servers)
            .set("group.id", format!("g{}", Uuid::now_v7().simple()))
            .set("enable.auto.commit", "false")
            .create()?;
        let mut assignment = TopicPartitionList::new();
        for partition in 0..PARTITIONS {
            assignment.add_partition_offset(&self.name, partition, Offset::Beginning)?;
        }
        consumer.assign(&assignment)?;

        let deadline = std::time::Instant::now() + READ_TIMEOUT;
        let mut stored = Vec::new();
        while stored.len() < count && std::time::Instant::now() < deadline {
            if let Some(message) = consumer.poll(Duration::from_millis(200)) {
                stored.push(Stored::from(&message?));
            }
        }
        anyhow::ensure!(
            stored.len() == count,
            "read {} of {count} messages",
            stored.len()
        );
        // Nothing beyond the expected count.
        if let Some(extra) = consumer.poll(Duration::from_millis(500)) {
            anyhow::bail!("unexpected message: {:?}", Stored::from(&extra?));
        }

        Ok(stored)
    }

    async fn delete(self) -> Result<()> {
        let admin: AdminClient<DefaultClientContext> = producer_config(self.servers).create()?;
        admin
            .delete_topics(&[&self.name], &AdminOptions::new())
            .await?;

        Ok(())
    }
}

/// A message as read back from the topic.
#[derive(Debug)]
struct Stored {
    partition: i32,
    offset: i64,
    key: Option<Vec<u8>>,
    payload: Option<Vec<u8>>,
    headers: HashMap<String, String>,
}

impl From<&BorrowedMessage<'_>> for Stored {
    fn from(message: &BorrowedMessage<'_>) -> Self {
        let headers = message
            .headers()
            .map(|headers| {
                headers
                    .iter()
                    .map(|h| {
                        let value = h.value.map(|v| String::from_utf8(v.to_vec()).unwrap());
                        (h.key.to_owned(), value.unwrap_or_default())
                    })
                    .collect()
            })
            .unwrap_or_default();

        Self {
            partition: message.partition(),
            offset: message.offset(),
            key: message.key().map(<[u8]>::to_vec),
            payload: message.payload().map(<[u8]>::to_vec),
            headers,
        }
    }
}

impl Stored {
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .unwrap_or_else(|| panic!("header {name} missing in {self:?}"))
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

fn deletion(position: u64, stream_id: stream::StreamId) -> batch::RawRecorded {
    batch::RawRecorded::System(batch::SystemEvent::StreamDeleted {
        position: position::Position::new(position).unwrap(),
        stream_id,
        category: JOBS,
    })
}

fn messages(records: Vec<batch::RawRecorded>) -> Vec<message::OutboundMessage> {
    let batch = batch::Batch::for_tests(records, event::OnUnknown::Fail);

    map::Raw::new().messages(&batch).unwrap()
}

/// `streams` streams of `versions` versions each, interleaved round-robin.
fn interleaved(
    streams: usize,
    versions: u64,
) -> (Vec<stream::StreamId>, Vec<message::OutboundMessage>) {
    let ids: Vec<_> = (0..streams).map(|_| stream::StreamId::new_v7()).collect();
    let mut records = Vec::new();
    for version in 1..=versions {
        for id in &ids {
            records.push(record(records.len() as u64 + 1, *id, version));
        }
    }

    (ids, messages(records))
}

/// `stream_id`'s stored messages in offset order, checking they share one partition.
fn of_stream(stored: &[Stored], stream_id: stream::StreamId) -> Vec<&Stored> {
    let key = stream_id.to_string();
    let mut of: Vec<_> = stored
        .iter()
        .filter(|m| m.header("pges-stream") == key)
        .collect();
    of.sort_by_key(|m| m.offset);
    let partitions: Vec<_> = of.iter().map(|m| m.partition).collect();
    assert!(
        partitions.windows(2).all(|w| w[0] == w[1]),
        "stream {key} spread over partitions {partitions:?}"
    );

    of
}

fn versions(of: &[&Stored]) -> Vec<u64> {
    of.iter()
        .map(|m| m.header("pges-version").parse().unwrap())
        .collect()
}

#[tokio::test]
async fn kafka_publishes_keyed_messages_in_order() -> Result<()> {
    let topic = TestTopic::new().await?;
    let (ids, sent) = interleaved(8, 6);
    let mut sink = topic.sink()?;

    sink.publish(&sent).await?;

    let stored = topic.read(sent.len())?;
    for id in &ids {
        let of = of_stream(&stored, *id);
        assert_eq!(versions(&of), [1, 2, 3, 4, 5, 6], "stream {id}");
        for message in of {
            assert_eq!(message.key.as_deref(), Some(id.to_string().as_bytes()));
        }
    }
    let partitions: std::collections::HashSet<_> = stored.iter().map(|m| m.partition).collect();
    assert!(partitions.len() > 1, "all streams on one partition");
    for message in &sent {
        let copy = stored
            .iter()
            .find(|m| m.header(kafka::ID_HEADER) == message.id)
            .unwrap_or_else(|| panic!("{} not stored", message.id));
        assert_eq!(copy.payload.as_deref(), Some(&message.payload[..]));
        for (name, value) in &message.headers {
            assert_eq!(copy.header(name), value, "header {name}");
        }
    }

    topic.delete().await
}

#[tokio::test]
async fn kafka_topic_closure_overrides_prefix() -> Result<()> {
    let topic = TestTopic::new().await?;
    let (_, sent) = interleaved(2, 2);
    let name = topic.name.clone();
    let mut sink = kafka::KafkaSink::new(producer_config(topic.servers), "unused")?
        .topic(move |_| name.clone());

    sink.publish(&sent).await?;

    assert_eq!(topic.read(sent.len())?.len(), sent.len());

    topic.delete().await
}

#[tokio::test]
async fn kafka_deletion_has_empty_payload_by_default() -> Result<()> {
    let topic = TestTopic::new().await?;
    let a = stream::StreamId::new_v7();
    let sent = messages(vec![record(1, a, 1), deletion(2, a)]);
    let mut sink = topic.sink()?;

    sink.publish(&sent).await?;

    let stored = topic.read(2)?;
    let of = of_stream(&stored, a);
    let deleted = of[1];
    assert_eq!(deleted.header(kafka::ID_HEADER), format!("{a}:deleted:2"));
    assert_eq!(deleted.header("pges-type"), "$stream-deleted");
    assert_eq!(deleted.key.as_deref(), Some(a.to_string().as_bytes()));
    assert_eq!(deleted.payload.as_deref(), Some(&[][..]));

    topic.delete().await
}

#[tokio::test]
async fn kafka_tombstone_opt_in() -> Result<()> {
    let topic = TestTopic::new().await?;
    let a = stream::StreamId::new_v7();
    let sent = messages(vec![record(1, a, 1), deletion(2, a)]);
    let mut sink = topic.sink()?.tombstones();

    sink.publish(&sent).await?;

    let stored = topic.read(2)?;
    let of = of_stream(&stored, a);
    assert!(of[0].payload.is_some());
    let tombstone = of[1];
    assert_eq!(tombstone.payload, None);
    assert_eq!(tombstone.key.as_deref(), Some(a.to_string().as_bytes()));
    assert_eq!(tombstone.header("pges-type"), "$stream-deleted");

    topic.delete().await
}

#[tokio::test]
async fn kafka_full_queue_waits_and_keeps_order() -> Result<()> {
    let topic = TestTopic::new().await?;
    let (ids, sent) = interleaved(3, 10);
    let mut config = producer_config(topic.servers);
    config.set("queue.buffering.max.messages", "4");
    let mut sink = kafka::KafkaSink::new(config, topic.prefix.clone())?;

    sink.publish(&sent).await?;

    let stored = topic.read(sent.len())?;
    for id in &ids {
        assert_eq!(
            versions(&of_stream(&stored, *id)),
            (1..=10).collect::<Vec<_>>()
        );
    }

    topic.delete().await
}

#[tokio::test]
async fn kafka_unknown_topic_is_fatal() -> Result<()> {
    let servers = broker().await?;
    let (_, sent) = interleaved(1, 2);
    let mut config = producer_config(servers);
    config.set("topic.metadata.propagation.max.ms", "1000");
    let mut sink = kafka::KafkaSink::new(config, format!("t{}", Uuid::now_v7().simple()))?;

    let error = sink.publish(&sent).await.unwrap_err();

    assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");

    Ok(())
}

#[tokio::test]
async fn kafka_oversized_message_is_fatal() -> Result<()> {
    let topic = TestTopic::new().await?;
    let (_, sent) = interleaved(1, 2);
    let mut oversized = sent[0].clone();
    oversized.payload = Bytes::from(vec![b'x'; 2 * 1024 * 1024]);
    let mut sink = topic.sink()?;

    let error = sink
        .publish(&[oversized, sent[1].clone()])
        .await
        .unwrap_err();

    assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");
    // The message after the failed one is not sent.
    topic.read(0)?;

    topic.delete().await
}

#[tokio::test]
async fn kafka_unreachable_broker_times_out_transient() -> Result<()> {
    let (_, sent) = interleaved(1, 2);
    let mut sink = kafka::KafkaSink::new(producer_config("127.0.0.1:1"), "nowhere")?
        .delivery_timeout(pges_core::interval!(500 ms));

    let started = std::time::Instant::now();
    let error = sink.publish(&sent).await.unwrap_err();

    assert!(matches!(error, sink::SinkError::Transient(_)), "{error:?}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );

    Ok(())
}

#[tokio::test]
async fn kafka_fatal_producer_is_recreated() -> Result<()> {
    let (_, sent) = interleaved(2, 3);
    let mut config = ClientConfig::new();
    config.set("test.mock.num.brokers", "1");
    let mut sink = kafka::KafkaSink::new(config, "mock")?;
    {
        let mock = sink.producer().client().mock_cluster().unwrap();
        mock.create_topic("mock.jobs", PARTITIONS, 1)?;
        // Head-of-line: librdkafka cannot recover without risking a gap, so it raises a fatal error.
        mock.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER],
        );
    }

    let error = sink.publish(&sent).await.unwrap_err();

    assert!(matches!(error, sink::SinkError::Transient(_)), "{error:?}");
    assert!(sink.producer().client().fatal_error().is_none());
    sink.publish(&sent).await?;

    Ok(())
}

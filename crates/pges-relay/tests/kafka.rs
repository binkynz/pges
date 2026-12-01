//! The Kafka sink against a real broker (Redpanda) and librdkafka's mock cluster: keys, partitions and order,
//! CloudEvents headers, deletions and tombstones, error classes, a full producer queue, and what reaches the
//! broker when a batch fails or times out and is retried.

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
    error::{KafkaError, RDKafkaErrorCode},
    message::{BorrowedMessage, Headers as _},
    mocking::MockCluster,
    producer::DefaultProducerContext,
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
    consume, kafka,
    map::{self, Mapper as _},
    message,
    sink::{self, Sink as _},
    wire,
};
use pges_subscribe::batch;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, pges_derive::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.noted")]
    Noted { n: u64 },
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, pges_derive::Event)]
#[event(category = "public_jobs")]
enum PublicJob {
    #[event(name = "public.job_noted")]
    Noted { n: u64 },
}

const IMAGE: &str = "redpandadata/redpanda";
const TAG: &str = "v25.1.9";
const CONTAINER_NAME: &str = "pges-test-redpanda";
/// The Kafka port, the same inside the container and on the host: Redpanda advertises the address clients
/// connect to, so the mapping must be known before it starts. An unusual one, to avoid clashes, and below
/// Linux's ephemeral range (32768 and up), where an outgoing connection can hold it.
const KAFKA_PORT: u16 = 29392;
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
    prefix: kafka::TopicPrefix,
    name: String,
}

impl TestTopic {
    async fn new() -> Result<Self> {
        Self::with_config(&[]).await
    }

    /// A topic with the given topic settings.
    async fn with_config(settings: &[(&str, &str)]) -> Result<Self> {
        let servers = broker().await?;
        let prefix = kafka::TopicPrefix::parse(format!("t{}", Uuid::now_v7().simple()))?;
        let name = prefix.topic(JOBS).to_string();
        let admin: AdminClient<DefaultClientContext> = producer_config(servers).create()?;
        let mut topic = NewTopic::new(&name, PARTITIONS, TopicReplication::Fixed(1));
        for (key, value) in settings {
            topic = topic.set(key, value);
        }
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
    /// The headers as the consumer received them, for `consume::decode`.
    owned: Option<rdkafka::message::OwnedHeaders>,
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
            owned: message
                .headers()
                .map(rdkafka::message::BorrowedHeaders::detach),
        }
    }
}

impl Stored {
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .unwrap_or_else(|| panic!("header {name} missing in {self:?}"))
    }

    fn decode<T: pges_core::event::Event>(&self) -> consume::Envelope<T> {
        let headers = self.owned.as_ref().expect("no headers");

        consume::decode(
            wire::Binding::Kafka,
            headers,
            self.payload.as_deref().unwrap_or_default(),
        )
        .unwrap()
    }

    fn version(&self) -> u64 {
        self.header("ce_pgesversion").parse().unwrap()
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
        .filter(|m| m.header("ce_subject") == key)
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
    of.iter().map(|m| m.version()).collect()
}

fn with_payload(message: &message::OutboundMessage, size: usize) -> message::OutboundMessage {
    let mut message = message.clone();
    if let message::Body::Event { payload, .. } = &mut message.body {
        *payload = Bytes::from(vec![b'x'; size]);
    }

    message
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
        let id = message.id();
        let copy = stored
            .iter()
            .find(|m| m.header("ce_id") == id.as_str())
            .unwrap_or_else(|| panic!("{id} not stored"));
        assert_eq!(copy.payload.as_deref(), Some(message.payload()));
        let headers = message.headers(wire::Binding::Kafka);
        assert_eq!(copy.headers.len(), headers.len());
        for (name, value) in &headers {
            assert_eq!(copy.header(name), value, "header {name}");
        }
        assert_eq!(copy.header("ce_specversion"), "1.0");
        assert_eq!(copy.header("content-type"), "application/json");
        let envelope = copy.decode::<JobEvent>();
        assert_eq!(envelope.stream_id, message.stream_id);
        assert_eq!(envelope.position, message.position);
        assert!(matches!(envelope.body, consume::Body::Event { .. }));
    }

    topic.delete().await
}

#[tokio::test]
async fn kafka_topic_route_overrides_prefix() -> Result<()> {
    let topic = TestTopic::new().await?;
    let (_, sent) = interleaved(2, 2);
    let route = kafka::Topic::parse(topic.name.clone())?;
    let mut sink = kafka::KafkaSink::new(
        producer_config(topic.servers),
        pges_relay::topic_prefix!("unused"),
    )?
    .topic(move |_| route.clone());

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
    assert_eq!(deleted.header("ce_id"), format!("jobs:{a}:deleted:2"));
    assert_eq!(deleted.header("ce_type"), "$stream-deleted");
    assert!(!deleted.headers.contains_key("content-type"));
    assert_eq!(deleted.key.as_deref(), Some(a.to_string().as_bytes()));
    assert_eq!(deleted.payload.as_deref(), Some(&[][..]));
    assert_eq!(deleted.decode::<JobEvent>().body, consume::Body::Deleted);

    topic.delete().await
}

#[tokio::test]
async fn kafka_tombstone_opt_in() -> Result<()> {
    let topic = TestTopic::new().await?;
    let a = stream::StreamId::new_v7();
    let sent = messages(vec![record(1, a, 1), deletion(2, a)]);
    let mut sink = topic.sink()?.deletions(kafka::Deletions::Tombstone);

    sink.publish(&sent).await?;

    let stored = topic.read(2)?;
    let of = of_stream(&stored, a);
    assert!(of[0].payload.is_some());
    let tombstone = of[1];
    assert_eq!(tombstone.payload, None);
    assert_eq!(tombstone.key.as_deref(), Some(a.to_string().as_bytes()));
    assert_eq!(tombstone.header("ce_type"), "$stream-deleted");
    assert_eq!(tombstone.decode::<JobEvent>().body, consume::Body::Deleted);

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
    let prefix = kafka::TopicPrefix::parse(format!("t{}", Uuid::now_v7().simple()))?;
    let mut sink = kafka::KafkaSink::new(config, prefix)?;

    let error = sink.publish(&sent).await.unwrap_err();

    assert!(matches!(error, sink::PublishError::Fatal(_)), "{error:?}");

    Ok(())
}

#[tokio::test]
async fn kafka_oversized_message_is_fatal() -> Result<()> {
    let topic = TestTopic::new().await?;
    let (_, sent) = interleaved(1, 2);
    let oversized = with_payload(&sent[0], 2 * 1024 * 1024);
    let mut sink = topic.sink()?;

    let error = sink
        .publish(&[oversized, sent[1].clone()])
        .await
        .unwrap_err();

    assert!(matches!(error, sink::PublishError::Fatal(_)), "{error:?}");
    // The message after the failed one is not sent.
    topic.read(0)?;

    topic.delete().await
}

/// A raw and a typed message of one event, and an extension a custom mapper added: the ids differ by
/// destination, values go as UTF-8 as they are, and the consumer decodes both.
#[tokio::test]
async fn kafka_carries_extensions_and_ids_per_destination() -> Result<()> {
    let topic = TestTopic::new().await?;
    let a = stream::StreamId::new_v7();
    let batch = batch::Batch::for_tests(vec![record(1, a, 1)], event::OnUnknown::Fail);
    let mut raw = map::Raw::new().messages(&batch)?.remove(0);
    let region = pges_relay::extension_name!("region");
    raw.add_extension(pges_relay::wire::Extension::new(region, "S\u{e3}o Paulo")?);
    let typed = map::Typed::new()
        .map::<JobEvent, PublicJob>(|e| {
            let JobEvent::Noted { n } = e.event;
            Some(PublicJob::Noted { n })
        })?
        .messages(&batch)?
        .remove(0);
    // Both to the test's one topic, so they can be read back together.
    let route = kafka::Topic::parse(topic.name.clone())?;
    let mut sink = topic.sink()?.topic(move |_| route.clone());

    sink.publish(&[raw.clone(), typed.clone()]).await?;

    let stored = topic.read(2)?;
    let of = of_stream(&stored, a);
    assert_eq!(of[0].header("ce_id"), format!("jobs:{a}:1"));
    assert_eq!(of[1].header("ce_id"), format!("public_jobs:{a}:1"));
    assert_eq!(of[0].header("ce_source"), "pges:jobs");
    assert_eq!(of[1].header("ce_source"), "pges:jobs");
    assert_eq!(of[0].header("ce_region"), "S\u{e3}o Paulo");
    assert_eq!(of[1].header("ce_type"), "public.job_noted");
    assert!(matches!(
        of[1].decode::<PublicJob>().body,
        consume::Body::Event {
            event: PublicJob::Noted { n: 1 },
            ..
        }
    ));

    topic.delete().await
}

#[tokio::test]
async fn kafka_unreachable_broker_times_out_transient() -> Result<()> {
    let (_, sent) = interleaved(1, 2);
    let mut sink = kafka::KafkaSink::new(
        producer_config("127.0.0.1:1"),
        pges_relay::topic_prefix!("nowhere"),
    )?
    .delivery_timeout(pges_core::interval!(500 ms));

    let started = std::time::Instant::now();
    let error = sink.publish(&sent).await.unwrap_err();

    assert!(
        matches!(error, sink::PublishError::Transient(_)),
        "{error:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );

    Ok(())
}

/// librdkafka's mock cluster: one broker and a one-partition `mock.jobs` topic. It outlives the sink's
/// producers, so a test reads what every producer wrote.
struct Mock {
    cluster: MockCluster<'static, DefaultProducerContext>,
}

impl Mock {
    const TOPIC: &str = "mock.jobs";
    const BROKER: i32 = 1;

    fn new() -> Result<Self> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic(Self::TOPIC, 1, 1)?;

        Ok(Self { cluster })
    }

    /// A sink sending one message per request and one request at a time, so an injected error hits a known
    /// message.
    fn sink(&self) -> Result<kafka::KafkaSink> {
        let mut config = producer_config(&self.cluster.bootstrap_servers());
        config
            .set("linger.ms", "0")
            .set("batch.num.messages", "1")
            .set("max.in.flight", "1");

        Ok(kafka::KafkaSink::new(
            config,
            pges_relay::topic_prefix!("mock"),
        )?)
    }

    /// Fails the Produce requests in turn with `errors`; `NO_ERROR` lets one through.
    fn fail_produce(&self, errors: &[RDKafkaRespErr]) {
        self.cluster.request_errors(RDKafkaApiKey::Produce, errors);
    }

    /// The version of every stored message, in log order: whatever arrives until the topic is quiet.
    fn versions(&self) -> Result<Vec<u64>> {
        let consumer: BaseConsumer = producer_config(&self.cluster.bootstrap_servers())
            .set("group.id", format!("g{}", Uuid::now_v7().simple()))
            .set("enable.auto.commit", "false")
            .create()?;
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(Self::TOPIC, 0, Offset::Beginning)?;
        consumer.assign(&assignment)?;

        let mut versions = Vec::new();
        while let Some(message) = consumer.poll(QUIET) {
            versions.push(Stored::from(&message?).version());
        }

        Ok(versions)
    }
}

/// How long [`Mock::versions`] waits for one more message before taking the topic as fully read.
const QUIET: Duration = Duration::from_secs(2);

/// Whether `versions` is a run of a stream from version 1 with no version skipped: 1, 2, .., k.
fn is_run_from_one(versions: &[u64]) -> bool {
    versions
        .iter()
        .zip(1..)
        .all(|(version, expected)| *version == expected)
}

fn source_code(error: &sink::PublishError) -> Option<RDKafkaErrorCode> {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<KafkaError>())
        .and_then(KafkaError::rdkafka_error_code)
}

/// After the failed attempt, the topic holds v1..vk with k < 6; the retry appends a full run.
fn assert_prefix_then_retry(after_failure: &[u64], after_retry: &[u64]) {
    assert!(
        is_run_from_one(after_failure) && after_failure.len() < 6,
        "{after_failure:?}"
    );
    let (first, retried) = after_retry.split_at(after_failure.len());
    assert_eq!(first, after_failure);
    assert_eq!(retried, [1, 2, 3, 4, 5, 6], "{after_retry:?}");
}

#[tokio::test]
async fn kafka_fatal_producer_is_recreated() -> Result<()> {
    let mock = Mock::new()?;
    let (_, sent) = interleaved(1, 6);
    let mut sink = mock.sink()?;
    // The second request, head-of-line in flight: librdkafka cannot recover without risking a gap, so it
    // raises a fatal error and stops the producer.
    mock.fail_produce(&[
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER,
    ]);

    let failed = sink.publish(&sent).await.unwrap_err();
    sink.publish(&sent).await?;

    assert!(
        matches!(failed, sink::PublishError::Transient(_)),
        "{failed:?}"
    );
    assert_eq!(
        source_code(&failed),
        Some(RDKafkaErrorCode::OutOfOrderSequenceNumber)
    );
    // The mock checks sequence numbers only for transactional producers, so what the failed attempt left
    // is not checked here; kafka_broker_error_mid_batch_leaves_a_prefix checks it on a real broker.
    let versions = mock.versions()?;
    assert!(versions.ends_with(&[1, 2, 3, 4, 5, 6]), "{versions:?}");

    Ok(())
}

#[tokio::test]
async fn kafka_broker_error_mid_batch_leaves_a_prefix() -> Result<()> {
    let topic = TestTopic::with_config(&[("max.message.bytes", "1024")]).await?;
    let (ids, mut sent) = interleaved(1, 6);
    // Under the producer's limit, over the topic's: the broker refuses v2's request.
    sent[1] = with_payload(&sent[1], 4096);
    let mut config = producer_config(topic.servers);
    config
        .set("linger.ms", "0")
        .set("batch.num.messages", "1")
        .set("max.in.flight", "1");
    let mut sink = kafka::KafkaSink::new(config, topic.prefix.clone())?;

    let failed = sink.publish(&sent).await.unwrap_err();

    assert!(matches!(failed, sink::PublishError::Fatal(_)), "{failed:?}");
    assert_eq!(
        source_code(&failed),
        Some(RDKafkaErrorCode::MessageSizeTooLarge)
    );
    let stored = topic.read(1)?;
    assert_eq!(versions(&of_stream(&stored, ids[0])), [1]);

    topic.delete().await
}

#[tokio::test]
async fn kafka_timed_out_batch_lands_nothing_after_the_retry() -> Result<()> {
    let mock = Mock::new()?;
    let mut sink = mock.sink()?.delivery_timeout(pges_core::interval!(2 s));
    // A warm producer, so the timed-out batch has a request in flight rather than a connection pending.
    let (warm, warm_up) = interleaved(1, 1);
    sink.publish(&warm_up).await?;
    let (_, sent) = interleaved(1, 6);
    mock.cluster
        .broker_round_trip_time(Mock::BROKER, Duration::from_secs(4))?;

    let failed = sink.publish(&sent).await.unwrap_err();
    mock.cluster
        .broker_round_trip_time(Mock::BROKER, Duration::ZERO)?;
    sink.publish(&sent).await?;

    assert!(
        matches!(failed, sink::PublishError::Transient(_)),
        "{failed:?}"
    );
    let versions = mock.versions()?;
    let (warmed, versions) = versions.split_at(1);
    assert_eq!(warmed, [1], "{warm:?}");
    let retry_starts = versions.len() - 6;
    assert!(retry_starts > 0, "nothing was in flight: {versions:?}");
    assert_prefix_then_retry(&versions[..retry_starts], versions);

    Ok(())
}

#[tokio::test]
async fn kafka_publish_dropped_mid_retirement_makes_the_next_one_wait() -> Result<()> {
    let mock = Mock::new()?;
    let mut sink = mock.sink()?.delivery_timeout(pges_core::interval!(7 s));
    let (_, warm_up) = interleaved(1, 1);
    sink.publish(&warm_up).await?;
    let (_, sent) = interleaved(1, 6);
    // Each edge has at least 3 s to spare on a slow runner. The in-flight request's answer takes 20 s. The
    // batch times out at 7 s, and retiring the producer waits for that answer until about 20 s. The publish
    // is dropped at 10 s. The next one waits until 17 s and finds the retirement still running. The one
    // after waits from 17 s to about 20 s, 4 s short of its 7 s limit.
    mock.cluster
        .broker_round_trip_time(Mock::BROKER, Duration::from_secs(20))?;

    let dropped = tokio::time::timeout(Duration::from_secs(10), sink.publish(&sent)).await;
    assert!(dropped.is_err(), "publish finished before it was dropped");
    let still_retiring = sink.publish(&sent).await.unwrap_err();
    mock.cluster
        .broker_round_trip_time(Mock::BROKER, Duration::ZERO)?;
    sink.publish(&sent).await?;

    assert!(
        matches!(&still_retiring, sink::PublishError::Transient(source)
            if source.to_string().contains("still being retired")),
        "{still_retiring:?}"
    );
    let versions = mock.versions()?;
    let (warmed, versions) = versions.split_at(1);
    assert_eq!(warmed, [1]);
    let retry_starts = versions.len() - 6;
    assert_prefix_then_retry(&versions[..retry_starts], versions);

    Ok(())
}

/// The commit's trace goes as the CloudEvents attributes and as the plain W3C headers.
#[tokio::test]
async fn kafka_sends_plain_trace_headers() -> Result<()> {
    let topic = TestTopic::new().await?;
    let a = stream::StreamId::new_v7();
    let mut trace = pges_core::metadata::TraceContext::new(
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    );
    trace.tracestate = Some("rojo=00f067aa0ba902b7, congo=t61rcWkgMzE".into());
    let mut meta = metadata::Metadata::default();
    meta.trace = Some(trace.clone());
    let raw = batch::RawEvent::for_tests(
        position::Position::new(1).unwrap(),
        a,
        JOBS,
        category::CategoryId::new(1),
        version::Version::new(1).unwrap(),
        commit::CommitId::generate(),
        meta,
        "job.noted",
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(br#"{"n":1}"#),
    );
    let message = message::OutboundMessage::stored(&raw, pges_core::event::ContentType::JSON);
    let mut sink = topic.sink()?;

    sink.publish(std::slice::from_ref(&message)).await?;

    let stored = topic.read(1)?;
    for name in ["traceparent", "ce_traceparent"] {
        assert_eq!(stored[0].header(name), trace.traceparent, "{name}");
    }
    for name in ["tracestate", "ce_tracestate"] {
        assert_eq!(
            stored[0].header(name),
            "rojo=00f067aa0ba902b7, congo=t61rcWkgMzE",
            "{name}"
        );
    }
    assert_eq!(stored[0].decode::<JobEvent>().trace, Some(trace));

    topic.delete().await
}

//! A sink publishing to Kafka (feature `kafka`).
//!
//! [`KafkaSink`] publishes each message to `{prefix}.{category}`, keyed by the stream id as text, as a
//! CloudEvent in binary content mode on the Kafka binding ([`wire::Binding::Kafka`]): attributes in `ce_*`
//! headers, the media type in `content-type`, the event's data as the value. The default partitioner hashes
//! the key, so a stream's messages share a partition and keep their order while the topic's partition count
//! stays the same. The relay does not create topics.
//!
//! # No gaps
//!
//! The producer is idempotent and keeps librdkafka's gapless guarantee, so a failed message stops the
//! producer instead of letting later messages through. librdkafka's own message timeout is the exception:
//! a message that times out is skipped and later ones are still written. The sink turns that timeout off
//! and bounds each batch with its own [`delivery_timeout`](KafkaSink::delivery_timeout) instead.
//!
//! When a batch fails or times out, the sink retires the producer before [`publish`](sink::Sink::publish)
//! returns. It drops the messages not yet sent, waits up to the producer's `request.timeout.ms` for the
//! requests in flight to be acknowledged or fail, and destroys it. A producer stopped by a fatal error is not
//! waited for: it may never resolve its requests in flight, so they are purged. The next batch gets a new
//! producer. If `publish` is dropped while it waits, the retirement goes on, and the next `publish` waits for
//! it, up to the delivery timeout, before creating a producer. Each producer writes a stream's messages in
//! order without a gap, and a retry starts again from the checkpoint, so a consumer may see a run of versions
//! repeated but never a version skipped.
//!
//! One window remains: a request the broker appends after the client gave up on it. That happens four
//! ways:
//!
//! - the wait for requests in flight ran out;
//! - the connection broke with the request on the wire;
//! - a fatal producer's requests in flight were purged. The broker rejects them when the failed message was
//!   not stored, as their sequence numbers follow it. When it may have been stored (its answer was lost, or
//!   the broker no longer knew the producer id), the broker can append them;
//! - the sink was dropped mid-batch (an aborted task, a shutdown): librdkafka purges the requests in flight
//!   and waits up to 500 ms for them, blocking the thread that drops the sink.
//!
//! Such a request's messages can land after the retry's, so an older version can follow a newer one.
//! Consumers dedupe on the version, which drops it. A late message can also follow the stream's deletion;
//! only a consumer that treats the deletion as terminal ([`Dedupe`](crate::dedupe::Dedupe)) drops it. With
//! [`Deletions::Tombstone`] on a compacted topic, such a late message brings a deleted stream back into the
//! topic; that use needs Kafka transactions, which are planned.

use std::{borrow::Cow, fmt, time::Duration};

use rdkafka::{
    ClientConfig,
    error::{KafkaError, RDKafkaErrorCode},
    message::{Header, OwnedHeaders},
    producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer as _, PurgeConfig},
};
use tokio::task::JoinHandle;

use pges_core::{category, interval};

use crate::{message, sink, wire};

/// How long a batch may take, from the first send to the last acknowledgement, by default. Above
/// librdkafka's default `topic.metadata.propagation.max.ms` (30 s), so a missing topic fails as a missing
/// topic rather than as a timeout.
pub const DEFAULT_DELIVERY_TIMEOUT: interval::Interval = pges_core::interval!(60 s);

/// The most produce requests in flight per broker connection: the highest that keeps an idempotent
/// producer's order.
pub const MAX_IN_FLIGHT: u32 = 5;

/// The producer settings the sink owns: each setting's names (aliases of one another) and the value the
/// sink sets. A conflicting value in the caller's configuration is refused.
const FIXED: &[(&[&str], &str)] = &[
    (&["enable.idempotence"], "true"),
    (&["enable.gapless.guarantee"], "true"),
    (&["acks", "request.required.acks"], "all"),
    // librdkafka skips a timed-out message and still writes the later ones: a gap. The sink's own
    // delivery timeout replaces it; 0 turns librdkafka's off.
    (&["message.timeout.ms", "delivery.timeout.ms"], "0"),
];

/// Values librdkafka reads as `all` for `acks`.
const ACKS_ALL: &[&str] = &["all", "-1"];

/// The names of the in-flight request limit.
const IN_FLIGHT: &[&str] = &["max.in.flight.requests.per.connection", "max.in.flight"];

/// Enables transactions, which the sink does not use.
const TRANSACTIONAL_ID: &str = "transactional.id";

/// A topic prefix: the sink publishes to `{prefix}.{category}`.
///
/// One or more of the characters Kafka allows in a topic name (ASCII letters, digits, `.`, `_` and `-`), at
/// most [`TopicPrefix::MAX_LEN`] of them, so that every topic built from it, with a dot and a category name
/// of up to 40 characters, stays within Kafka's 249. Write a literal with
/// [`topic_prefix!`](crate::topic_prefix!); parse one read at run time with [`TopicPrefix::parse`].
///
/// ```
/// use pges_relay::kafka;
///
/// const SHOP: kafka::TopicPrefix = pges_relay::topic_prefix!("shop");
///
/// assert_eq!(SHOP.as_str(), "shop");
/// assert!(kafka::TopicPrefix::parse("shop events").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicPrefix(Cow<'static, str>);

impl TopicPrefix {
    /// The longest prefix: Kafka's 249 less a dot and the longest category name.
    pub const MAX_LEN: usize = MAX_TOPIC_LEN - 1 - category::CategoryName::MAX_LEN;

    /// Validates a static prefix. For a literal, [`topic_prefix!`](crate::topic_prefix!) turns an invalid
    /// one into a compile error instead.
    pub const fn new(prefix: &'static str) -> Result<Self, TopicError> {
        match validate_topic(prefix.as_bytes(), Self::MAX_LEN) {
            Ok(()) => Ok(Self(Cow::Borrowed(prefix))),
            Err(error) => Err(error),
        }
    }

    /// Validates a prefix read at run time.
    pub fn parse(prefix: impl Into<String>) -> Result<Self, TopicError> {
        let prefix = prefix.into();
        validate_topic(prefix.as_bytes(), Self::MAX_LEN)?;

        Ok(Self(Cow::Owned(prefix)))
    }

    /// The prefix.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The topic of `category` under this prefix, `{prefix}.{category}`.
    pub fn topic(&self, category: category::CategoryName) -> Topic {
        Topic(Cow::Owned(format!("{}.{category}", self.0)))
    }

    pub(crate) const fn borrowed(prefix: &'static str) -> Self {
        Self(Cow::Borrowed(prefix))
    }
}

impl fmt::Display for TopicPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A Kafka topic name: one to 249 ASCII letters, digits, `.`, `_` and `-`, and not `.` or `..`. What a
/// custom route ([`KafkaSink::topic`]) returns; build the topics once, at startup, so a bad name fails there.
/// Write a literal with [`topic!`](crate::topic!); parse one read at run time with [`Topic::parse`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Topic(Cow<'static, str>);

impl Topic {
    /// Validates a static topic name. For a literal, [`topic!`](crate::topic!) turns an invalid one into a
    /// compile error instead.
    pub const fn new(topic: &'static str) -> Result<Self, TopicError> {
        match validate_topic(topic.as_bytes(), MAX_TOPIC_LEN) {
            Ok(()) => Ok(Self(Cow::Borrowed(topic))),
            Err(error) => Err(error),
        }
    }

    /// Validates a topic name read at run time.
    pub fn parse(topic: impl Into<String>) -> Result<Self, TopicError> {
        let topic = topic.into();
        validate_topic(topic.as_bytes(), MAX_TOPIC_LEN)?;

        Ok(Self(Cow::Owned(topic)))
    }

    /// The topic name.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) const fn borrowed(topic: &'static str) -> Self {
        Self(Cow::Borrowed(topic))
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a string is not a [`Topic`] or [`TopicPrefix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TopicError {
    /// The name is empty.
    #[error("a topic name cannot be empty")]
    Empty,
    /// The name is longer than allowed: 249 for a topic, [`TopicPrefix::MAX_LEN`] for a prefix.
    #[error("the topic name is too long")]
    TooLong,
    /// The name has a character Kafka does not allow, or is `.` or `..`.
    #[error(
        "a topic name has only ASCII letters, digits, '.', '_' and '-', and is not '.' or '..'"
    )]
    Invalid,
}

/// A [`TopicPrefix`] from a literal, checked at compile time (feature `kafka`).
///
/// ```compile_fail
/// let invalid = pges_relay::topic_prefix!("shop events");
/// ```
#[macro_export]
macro_rules! topic_prefix {
    ($prefix:expr $(,)?) => {{
        const PREFIX: $crate::kafka::TopicPrefix = $crate::__private::topic_prefix($prefix);

        PREFIX
    }};
}

/// A [`Topic`] from a literal, checked at compile time (feature `kafka`).
///
/// ```
/// const AUDIT: pges_relay::kafka::Topic = pges_relay::topic!("shop.audit");
/// ```
///
/// ```compile_fail
/// let invalid = pges_relay::topic!("..");
/// ```
#[macro_export]
macro_rules! topic {
    ($topic:expr $(,)?) => {{
        const TOPIC: $crate::kafka::Topic = $crate::__private::topic($topic);

        TOPIC
    }};
}

/// What [`KafkaSink`] sends for a stream deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Deletions {
    /// A message with an empty value.
    EmptyValue,
    /// A tombstone: a null value, so a compacted topic drops the stream's messages. This is how the
    /// CloudEvents Kafka binding writes an event with no data.
    ///
    /// After a failed batch, a message the broker appends late can follow the tombstone and bring the stream
    /// back in a compacted topic (see [the module docs](self)).
    Tombstone,
}

/// Publishes to Kafka through an idempotent, gapless producer.
///
/// [`publish`](sink::Sink::publish) queues every message of the batch in order, then waits for every
/// acknowledgement. When librdkafka's queue is full, it first waits for the messages already queued.
///
/// Within a batch that fails, no-gap rests on librdkafka's `enable.gapless.guarantee`, which librdkafka
/// marks experimental: it stops the producer when a message fails, so no later message is written. Delivery
/// is at least once. Exactly-once delivery into Kafka is planned, through Kafka transactions.
///
/// [`publish`](sink::Sink::publish) needs a Tokio runtime with the time driver enabled; it panics
/// outside one.
///
/// # Errors
///
/// [`publish`](sink::Sink::publish) fails with the worst error of the batch; messages after a message that
/// could not be queued are not sent. After a delivery failure or a timeout, the sink retires its producer
/// (see [the module docs](self)) and builds a new one from the same configuration for the next batch.
///
/// - [`sink::PublishError::Transient`]: the batch took longer than the delivery timeout, a broker could not
///   be reached, a partition had no leader, the producer hit a fatal error (librdkafka's idempotence or
///   gapless guarantee), a new producer could not be created, the previous producer was still being
///   retired after the delivery timeout, or the broker returned another retriable error.
/// - [`sink::PublishError::Fatal`]: the topic does not exist (with topic auto-creation off), a message is
///   larger than the producer or the broker accepts, or the client is not authenticated or not authorized. A
///   batch with both returns a fatal error.
pub struct KafkaSink {
    producer: Producer,
    route: Route,
    deletions: Deletions,
    delivery_timeout: interval::Interval,
}

impl KafkaSink {
    /// A sink publishing to `{prefix}.{category}`, where the category is the message's destination
    /// category, through a producer built from `config`.
    ///
    /// The sink sets `enable.idempotence=true`, `enable.gapless.guarantee=true`, `acks=all` and
    /// `message.timeout.ms=0` (no librdkafka timeout; see [`KafkaSink::delivery_timeout`]), and
    /// `max.in.flight.requests.per.connection` to [`MAX_IN_FLIGHT`] unless `config` sets it lower.
    ///
    /// # Errors
    ///
    /// - [`ConfigError::Conflict`]: `config` sets one of those to another value.
    /// - [`ConfigError::InFlightOutOfRange`]: `config` sets the requests in flight to 0, more than
    ///   [`MAX_IN_FLIGHT`], or not a number.
    /// - [`ConfigError::Transactional`]: `config` sets `transactional.id`.
    /// - [`ConfigError::Producer`]: librdkafka rejected the configuration.
    pub fn new(mut config: ClientConfig, prefix: TopicPrefix) -> Result<Self, ConfigError> {
        fix(&mut config)?;
        let producer = Producer::new(config)?;

        Ok(Self {
            producer,
            route: Route::Prefix(prefix),
            deletions: Deletions::EmptyValue,
            delivery_timeout: DEFAULT_DELIVERY_TIMEOUT,
        })
    }

    /// Chooses each message's topic with `route` in place of `{prefix}.{category}`. A stream's messages
    /// keep their order only within one topic, so all of a stream's messages should go to the same one.
    pub fn topic(
        mut self,
        route: impl Fn(&message::OutboundMessage) -> Topic + Send + 'static,
    ) -> Self {
        self.route = Route::Custom(Box::new(route));
        self
    }

    /// What to send for a stream deletion; [`Deletions::EmptyValue`] by default.
    pub fn deletions(mut self, deletions: Deletions) -> Self {
        self.deletions = deletions;
        self
    }

    /// Fails a batch that is not fully acknowledged within `timeout` ([`DEFAULT_DELIVERY_TIMEOUT`] by
    /// default), and retires the producer.
    pub fn delivery_timeout(mut self, timeout: interval::Interval) -> Self {
        self.delivery_timeout = timeout;
        self
    }
}

impl sink::Sink for KafkaSink {
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::PublishError> {
        // Topics first: the closure need not be `Sync` when only the producer is held across awaits.
        let topics: Vec<_> = messages.iter().map(|m| self.route.of(m)).collect();
        self.producer
            .retired(self.delivery_timeout.get())
            .await
            .map_err(|error| sink::PublishError::Transient(Box::new(error)))?;
        let producer = self
            .producer
            .current()
            .map_err(|error| sink::PublishError::Transient(Box::new(error)))?;
        let send = send(producer, self.deletions, messages, &topics);
        let sent = tokio::time::timeout(self.delivery_timeout.get(), send).await;

        let failure = match sent {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(failure)) => failure,
            Err(_) => Failure {
                error: sink::PublishError::Transient(Box::new(TimedOut(
                    self.delivery_timeout.get(),
                ))),
                replace: Replace::Producer,
            },
        };
        if failure.replace == Replace::Producer || self.producer.is_fatal() {
            self.producer.retire().await;
        }

        Err(failure.error)
    }
}

impl fmt::Debug for KafkaSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSink")
            .field("route", &self.route)
            .field("deletions", &self.deletions)
            .field("delivery_timeout", &self.delivery_timeout)
            .finish_non_exhaustive()
    }
}

/// Why [`KafkaSink::new`] rejected a configuration.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The configuration sets a producer setting the sink needs to another value.
    #[error("the sink needs {key}={required}, the configuration sets {value}")]
    Conflict {
        /// The setting.
        key: String,
        /// The value in the configuration.
        value: String,
        /// The value the sink needs.
        required: &'static str,
    },
    /// The configuration sets the requests in flight per connection to a value outside 1 to `max`: an
    /// idempotent producer keeps its order only up to [`MAX_IN_FLIGHT`].
    #[error("the sink needs {key} from 1 to {max}, the configuration sets {value}")]
    InFlightOutOfRange {
        /// The setting.
        key: String,
        /// The value in the configuration.
        value: String,
        /// The highest value the sink accepts.
        max: u32,
    },
    /// The configuration sets `transactional.id`; the sink does not use transactions.
    #[error("the sink does not use transactions; remove transactional.id")]
    Transactional,
    /// librdkafka could not create the producer.
    #[error("could not create the Kafka producer")]
    Producer(#[source] KafkaError),
}

/// Queues `messages` in order, then waits for every acknowledgement.
async fn send(
    producer: &FutureProducer,
    deletions: Deletions,
    messages: &[message::OutboundMessage],
    topics: &[Topic],
) -> Result<(), Failure> {
    let mut queued = Vec::with_capacity(messages.len());
    let mut not_queued = None;
    for (message, topic) in messages.iter().zip(topics) {
        match queue(producer, deletions, topic, message, &mut queued).await {
            Ok(delivery) => queued.push(delivery),
            Err(Queue::Failed(failure)) => return Err(failure),
            Err(Queue::Refused(error)) => {
                not_queued = Some(error);
                break;
            }
        }
    }

    let delivered = acknowledged(producer, queued).await;

    match (delivered, not_queued) {
        (Ok(()), None) => Ok(()),
        (Ok(()), Some(error)) => Err(Failure {
            error: classify(error),
            replace: Replace::Keep,
        }),
        (Err(delivery), None) => Err(delivery),
        (Err(delivery), Some(error)) => Err(Failure {
            error: worst(delivery.error, classify(error)),
            replace: Replace::Producer,
        }),
    }
}

/// Queues one message. A full queue waits for the messages already queued, which empties it, then tries
/// again.
async fn queue(
    producer: &FutureProducer,
    deletions: Deletions,
    topic: &Topic,
    message: &message::OutboundMessage,
    queued: &mut Vec<DeliveryFuture>,
) -> Result<DeliveryFuture, Queue> {
    let key = message.stream_id.to_string();
    let tombstone =
        matches!(message.body, message::Body::Deleted) && deletions == Deletions::Tombstone;
    loop {
        let mut record = FutureRecord::<str, [u8]>::to(topic.as_str())
            .key(key.as_str())
            .headers(headers(message));
        if !tombstone {
            record = record.payload(message.payload());
        }

        match producer.send_result(record) {
            Ok(delivery) => return Ok(delivery),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _))
                if !queued.is_empty() =>
            {
                acknowledged(producer, std::mem::take(queued))
                    .await
                    .map_err(Queue::Failed)?;
            }
            Err((error, _)) => return Err(Queue::Refused(error)),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the batch was not acknowledged within {0:?}")]
struct TimedOut(Duration);

/// librdkafka's default `request.timeout.ms`: how long a retired producer waits for its requests in flight
/// when the configuration does not set it.
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The producer, created when a batch needs one, and the configuration to create it from.
struct Producer {
    config: ClientConfig,
    current: Option<FutureProducer>,
    /// The previous producer's retirement, kept until it finished: a `publish` dropped while awaiting it
    /// leaves it running, and the next producer must not start before it ends.
    retiring: Option<JoinHandle<()>>,
}

impl Producer {
    /// Creates the first producer, so a configuration librdkafka rejects fails at once.
    fn new(config: ClientConfig) -> Result<Self, ConfigError> {
        let current = config.create().map_err(ConfigError::Producer)?;

        Ok(Self {
            config,
            current: Some(current),
            retiring: None,
        })
    }

    /// Waits up to `limit` for the previous producer's retirement to finish.
    async fn retired(&mut self, limit: Duration) -> Result<(), StillRetiring> {
        let Some(retiring) = &mut self.retiring else {
            return Ok(());
        };

        // A join error is a panic inside librdkafka's drop; the producer is gone either way.
        let _ = tokio::time::timeout(limit, retiring)
            .await
            .map_err(|_| StillRetiring(limit))?;
        self.retiring = None;

        Ok(())
    }

    fn current(&mut self) -> Result<&FutureProducer, NotCreated> {
        match &mut self.current {
            Some(current) => Ok(current),
            empty => Ok(empty.insert(self.config.create().map_err(NotCreated)?)),
        }
    }

    fn is_fatal(&self) -> bool {
        self.current
            .as_ref()
            .is_some_and(|current| current.client().fatal_error().is_some())
    }

    /// Drops the messages not yet sent, waits for the requests in flight, and destroys the producer, so it
    /// writes nothing after the next producer starts. Purging and flushing block, hence the blocking thread.
    /// If this future is dropped, the retirement goes on, and [`Producer::retired`] waits for it.
    async fn retire(&mut self) {
        let Some(old) = self.current.take() else {
            return;
        };
        let wait = self.request_timeout();

        self.retiring = Some(tokio::task::spawn_blocking(move || {
            if old.client().fatal_error().is_some() {
                // A fatal producer may never resolve its requests in flight, so waiting cannot bound the
                // window; purging puts them in it (see the module docs).
                old.purge(PurgeConfig::default().queue().inflight());
            } else {
                old.purge(PurgeConfig::default().queue());
                // A flush that runs out leaves requests the broker may still append: the documented window.
                let _ = old.flush(wait);
            }
            drop(old);
        }));
        if let Some(retiring) = &mut self.retiring {
            // A join error is a panic inside librdkafka's drop; the producer is gone either way.
            let _ = retiring.await;
            self.retiring = None;
        }
    }

    fn request_timeout(&self) -> Duration {
        self.config
            .get("request.timeout.ms")
            .and_then(|millis| millis.trim().parse().ok())
            .map_or(DEFAULT_REQUEST_TIMEOUT, Duration::from_millis)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the previous Kafka producer was still being retired after {0:?}")]
struct StillRetiring(Duration);

#[derive(Debug, thiserror::Error)]
#[error("could not create a new Kafka producer")]
struct NotCreated(#[source] KafkaError);

enum Route {
    Prefix(TopicPrefix),
    Custom(Box<dyn Fn(&message::OutboundMessage) -> Topic + Send>),
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prefix(prefix) => f.debug_tuple("Prefix").field(&prefix.as_str()).finish(),
            Self::Custom(_) => f.write_str("Custom"),
        }
    }
}

impl Route {
    fn of(&self, message: &message::OutboundMessage) -> Topic {
        match self {
            Self::Prefix(prefix) => prefix.topic(message.destination),
            Self::Custom(route) => route(message),
        }
    }
}

/// A failed batch and whether its producer may be reused.
struct Failure {
    error: sink::PublishError,
    replace: Replace,
}

/// Whether to discard the producer after a failure. A message that could not be queued leaves the producer
/// as it was; a failed delivery or a timeout does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Replace {
    Keep,
    Producer,
}

enum Queue {
    /// librdkafka did not accept the message.
    Refused(KafkaError),
    /// Waiting for room in the queue, an earlier message failed.
    Failed(Failure),
}

/// Waits for every delivery, or until the producer turns fatal after one failed; the worst error, if any.
async fn acknowledged(
    producer: &FutureProducer,
    queued: Vec<DeliveryFuture>,
) -> Result<(), Failure> {
    let mut error: Option<sink::PublishError> = None;
    for delivery in queued {
        // A fatal producer may never resolve the rest: the batch has failed, so stop waiting.
        if error.is_some() && producer.client().fatal_error().is_some() {
            break;
        }
        let failed = match delivery.await {
            Ok(Ok(_)) => continue,
            Ok(Err((failed, _))) => classify(failed),
            Err(canceled) => sink::PublishError::Transient(Box::new(canceled)),
        };
        error = Some(match error {
            None => failed,
            Some(earlier) => worst(earlier, failed),
        });
    }

    match error {
        None => Ok(()),
        Some(error) => Err(Failure {
            error,
            replace: Replace::Producer,
        }),
    }
}

fn worst(a: sink::PublishError, b: sink::PublishError) -> sink::PublishError {
    match (&a, &b) {
        (sink::PublishError::Transient(_), sink::PublishError::Fatal(_)) => b,
        _ => a,
    }
}

fn headers(message: &message::OutboundMessage) -> OwnedHeaders {
    let rendered = message.headers(wire::Binding::Kafka);
    let mut headers = OwnedHeaders::new_with_capacity(rendered.len());
    for (name, value) in &rendered {
        headers = headers.insert(Header {
            key: name.as_ref(),
            value: Some(value.as_ref()),
        });
    }

    headers
}

fn classify(error: KafkaError) -> sink::PublishError {
    let fatal = error.rdkafka_error_code().is_some_and(is_permanent);

    if fatal {
        sink::PublishError::Fatal(Box::new(error))
    } else {
        sink::PublishError::Transient(Box::new(error))
    }
}

/// Errors a retry gets again: the topic, the message or the client's credentials are wrong. Everything
/// else (timeouts, unreachable brokers, leader changes, a fatal producer, which the sink replaces) is
/// worth retrying.
fn is_permanent(code: RDKafkaErrorCode) -> bool {
    use RDKafkaErrorCode as Code;

    matches!(
        code,
        Code::UnknownTopic
            | Code::UnknownTopicOrPartition
            | Code::UnknownPartition
            | Code::InvalidTopic
            | Code::TopicAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::TransactionalIdAuthorizationFailed
            | Code::Authentication
            | Code::SaslAuthenticationFailed
            | Code::UnsupportedSASLMechanism
            | Code::IllegalSASLState
            | Code::MessageSizeTooLarge
            | Code::InvalidMessageSize
            | Code::MessageBatchTooLarge
            | Code::InvalidRecord
            | Code::InvalidRequiredAcks
            | Code::UnsupportedForMessageFormat
            | Code::PolicyViolation
            | Code::InvalidArgument
    )
}

/// Sets the producer settings the sink owns, refusing conflicting ones.
fn fix(config: &mut ClientConfig) -> Result<(), ConfigError> {
    if config.get(TRANSACTIONAL_ID).is_some() {
        return Err(ConfigError::Transactional);
    }

    for (names, required) in FIXED {
        let mut set = false;
        for name in *names {
            if let Some(value) = config.get(name) {
                if !same_value(value, required) {
                    return Err(conflict(name, value, required));
                }
                set = true;
            }
        }
        if !set {
            config.set(names[0], *required);
        }
    }

    let mut set = false;
    for name in IN_FLIGHT {
        if let Some(value) = config.get(name) {
            if !matches!(value.trim().parse::<u32>(), Ok(1..=MAX_IN_FLIGHT)) {
                return Err(ConfigError::InFlightOutOfRange {
                    key: (*name).to_owned(),
                    value: value.to_owned(),
                    max: MAX_IN_FLIGHT,
                });
            }
            set = true;
        }
    }
    if !set {
        config.set(IN_FLIGHT[0], MAX_IN_FLIGHT.to_string());
    }

    Ok(())
}

fn same_value(value: &str, required: &str) -> bool {
    let value = value.trim().to_ascii_lowercase();
    if required == "all" {
        return ACKS_ALL.contains(&value.as_str());
    }

    value == required
}

fn conflict(name: &str, value: &str, required: &'static str) -> ConfigError {
    ConfigError::Conflict {
        key: name.to_owned(),
        value: value.to_owned(),
        required,
    }
}

/// Kafka's longest topic name.
pub(crate) const MAX_TOPIC_LEN: usize = 249;

/// The rule behind [`Topic`] and [`TopicPrefix`]: one to `max` of Kafka's legal characters, not `.` or `..`.
pub(crate) const fn validate_topic(name: &[u8], max: usize) -> Result<(), TopicError> {
    if name.is_empty() {
        return Err(TopicError::Empty);
    }
    if name.len() > max {
        return Err(TopicError::TooLong);
    }
    if matches!(name, b"." | b"..") {
        return Err(TopicError::Invalid);
    }
    let mut at = 0;
    while at < name.len() {
        if !name[at].is_ascii_alphanumeric() && !matches!(name[at], b'.' | b'_' | b'-') {
            return Err(TopicError::Invalid);
        }
        at += 1;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(settings: &[(&str, &str)]) -> ClientConfig {
        let mut config = ClientConfig::new();
        for (key, value) in settings {
            config.set(*key, *value);
        }

        config
    }

    #[test]
    fn fix_sets_the_owned_settings() {
        let mut config = config(&[("bootstrap.servers", "localhost:9092")]);

        fix(&mut config).unwrap();

        assert_eq!(config.get("enable.idempotence"), Some("true"));
        assert_eq!(config.get("enable.gapless.guarantee"), Some("true"));
        assert_eq!(config.get("acks"), Some("all"));
        assert_eq!(config.get("message.timeout.ms"), Some("0"));
        assert_eq!(
            config.get("max.in.flight.requests.per.connection"),
            Some("5")
        );
        assert_eq!(config.get("request.required.acks"), None);
        assert_eq!(config.get("delivery.timeout.ms"), None);
    }

    #[test]
    fn fix_keeps_equal_values_and_lower_in_flight() {
        let mut config = config(&[
            ("enable.idempotence", "True"),
            ("request.required.acks", "-1"),
            ("delivery.timeout.ms", "0"),
            ("max.in.flight", "2"),
        ]);

        fix(&mut config).unwrap();

        assert_eq!(config.get("request.required.acks"), Some("-1"));
        assert_eq!(config.get("acks"), None);
        assert_eq!(config.get("delivery.timeout.ms"), Some("0"));
        assert_eq!(config.get("message.timeout.ms"), None);
        assert_eq!(config.get("max.in.flight"), Some("2"));
        assert_eq!(config.get("max.in.flight.requests.per.connection"), None);
        KafkaSink::new(config, crate::topic_prefix!("t")).unwrap();
    }

    #[test]
    fn fix_refuses_overrides() {
        let refused = [
            ("enable.idempotence", "false"),
            ("enable.gapless.guarantee", "false"),
            ("acks", "1"),
            ("request.required.acks", "0"),
            ("message.timeout.ms", "30000"),
            ("delivery.timeout.ms", "300000"),
        ];
        for (key, value) in refused {
            let error = fix(&mut config(&[(key, value)])).unwrap_err();
            assert!(
                matches!(&error, ConfigError::Conflict { key: k, value: v, .. } if k == key && v == value),
                "{key}={value}: {error:?}"
            );
        }
        let out_of_range = [
            ("max.in.flight.requests.per.connection", "6"),
            ("max.in.flight", "0"),
            ("max.in.flight", "many"),
        ];
        for (key, value) in out_of_range {
            let error = fix(&mut config(&[(key, value)])).unwrap_err();
            assert!(
                matches!(&error, ConfigError::InFlightOutOfRange { key: k, value: v, max: MAX_IN_FLIGHT }
                    if k == key && v == value),
                "{key}={value}: {error:?}"
            );
        }

        let error = fix(&mut config(&[("transactional.id", "relay")])).unwrap_err();
        assert!(matches!(error, ConfigError::Transactional), "{error:?}");
    }

    #[test]
    fn debug_shows_the_settings_not_the_producer() {
        let sink = KafkaSink::new(config(&[]), crate::topic_prefix!("shop"))
            .unwrap()
            .deletions(Deletions::Tombstone);
        let relay = crate::Relay::new(crate::map::Raw::new(), sink);

        let text = format!("{relay:?}");

        assert!(text.contains(r#"route: Prefix("shop")"#), "{text}");
        assert!(text.contains("deletions: Tombstone"), "{text}");
    }

    #[test]
    fn new_rejects_an_invalid_config() {
        let error = KafkaSink::new(
            config(&[("no.such.setting", "1")]),
            crate::topic_prefix!("t"),
        )
        .err()
        .unwrap();

        assert!(matches!(error, ConfigError::Producer(_)), "{error:?}");
    }

    #[test]
    fn classify_errors() {
        use RDKafkaErrorCode as Code;

        let fatal = [
            Code::UnknownTopic,
            Code::UnknownTopicOrPartition,
            Code::MessageSizeTooLarge,
            Code::TopicAuthorizationFailed,
            Code::SaslAuthenticationFailed,
            Code::Authentication,
            Code::InvalidTopic,
        ];
        for code in fatal {
            let class = classify(KafkaError::MessageProduction(code));
            assert!(matches!(class, sink::PublishError::Fatal(_)), "{code:?}");
        }
        let transient = [
            Code::QueueFull,
            Code::MessageTimedOut,
            Code::BrokerTransportFailure,
            Code::AllBrokersDown,
            Code::NotLeaderForPartition,
            Code::LeaderNotAvailable,
            Code::RequestTimedOut,
            Code::NotEnoughReplicas,
            Code::Fatal,
            Code::GaplessGuarantee,
            Code::OutOfOrderSequenceNumber,
            Code::PurgeQueue,
            Code::PurgeInflight,
        ];
        for code in transient {
            let class = classify(KafkaError::MessageProduction(code));
            assert!(
                matches!(class, sink::PublishError::Transient(_)),
                "{code:?}"
            );
        }
        let canceled = classify(KafkaError::Canceled);
        assert!(matches!(canceled, sink::PublishError::Transient(_)));
    }

    #[test]
    fn topics_and_prefixes() {
        let longest_prefix = "p".repeat(TopicPrefix::MAX_LEN);
        let prefix = TopicPrefix::parse(longest_prefix.clone()).unwrap();
        let longest_category = category::CategoryName::parse("c".repeat(40)).unwrap();
        let topic = prefix.topic(longest_category);
        assert_eq!(topic.as_str().len(), MAX_TOPIC_LEN);
        assert_eq!(Topic::parse(topic.as_str()), Ok(topic.clone()));
        assert_eq!(
            TopicPrefix::parse(format!("{longest_prefix}p")),
            Err(TopicError::TooLong)
        );
        assert_eq!(
            Topic::parse("t".repeat(MAX_TOPIC_LEN + 1)),
            Err(TopicError::TooLong)
        );

        for valid in ["shop", "shop.v1", "Shop_events-2", "..x"] {
            assert_eq!(TopicPrefix::parse(valid).unwrap().as_str(), valid);
            assert_eq!(Topic::parse(valid).unwrap().to_string(), valid);
        }
        assert_eq!(TopicPrefix::parse(""), Err(TopicError::Empty));
        assert_eq!(Topic::parse(""), Err(TopicError::Empty));
        for invalid in ["shop events", "shop/x", "caf\u{e9}", "a*", ".", ".."] {
            assert_eq!(
                TopicPrefix::parse(invalid),
                Err(TopicError::Invalid),
                "{invalid}"
            );
            assert_eq!(Topic::parse(invalid), Err(TopicError::Invalid), "{invalid}");
        }

        const SHOP: TopicPrefix = crate::topic_prefix!("shop");
        const AUDIT: Topic = crate::topic!("shop.audit");
        assert_eq!(
            SHOP.topic(pges_core::category!("orders")).as_str(),
            "shop.orders"
        );
        assert_eq!(AUDIT, Topic::new("shop.audit").unwrap());
    }
}

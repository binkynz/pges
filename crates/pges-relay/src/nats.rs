//! A sink publishing to NATS JetStream (feature `nats`).
//!
//! [`NatsSink`] publishes each message to `{prefix}.{category}`, with the [`wire`](crate::wire) headers and
//! the message id as `Nats-Msg-Id`, so the server drops a republished copy within the stream's duplicate
//! window. [`ensure_stream`] checks that the destination stream exists, captures the relay's subjects and
//! has a long enough window; the relay does not create streams.

use std::{collections::HashMap, fmt, future::Future, num::NonZeroUsize, time::Duration};

use async_nats::{HeaderMap, HeaderName, jetstream};
use futures_util::StreamExt as _;

use pges_core::{interval, stream};
use pges_subscribe::handler;

use crate::{message, sink};

/// How many streams [`NatsSink`] publishes at once by default. Each in-flight stream waits on one ack, so
/// this bounds the acks outstanding on the connection.
pub const DEFAULT_CONCURRENCY: NonZeroUsize = match NonZeroUsize::new(64) {
    Some(streams) => streams,
    None => NonZeroUsize::MIN,
};

/// Publishes to NATS JetStream, one stream's messages at a time.
///
/// A stream's messages are published in order, each one only after the previous one's ack arrived, so a
/// later version is never acknowledged after an earlier one failed. Different streams are published
/// concurrently, up to [`NatsSink::concurrency`] at once.
///
/// The publish and ack timeout is the [`jetstream::Context`]'s (`Context::set_timeout`).
///
/// # Errors
///
/// [`publish`](sink::Sink::publish) fails with the first error of the batch, after every other stream has
/// finished; a stream's messages after its failure are not sent.
///
/// - [`sink::SinkError::Transient`]: a publish or ack timed out, the connection broke, no stream answered
///   for the subject, or the server returned another error. JetStream does not answer for a stream while
///   it elects a leader or recovers after a restart, so a missing stream is retried too, within the
///   subscription's retry policy; check that the stream exists at startup with [`ensure_stream`].
/// - [`sink::SinkError::Fatal`]: the subject is not a valid publish subject, or a message is larger than
///   the server or the stream accepts. A batch with both returns a fatal error.
/// - [`sink::SinkError::Fatal`], with nothing of the batch sent: a header name is not valid
///   ([`is_valid_header_name`](crate::wire::is_valid_header_name)).
pub struct NatsSink {
    run: Runner<jetstream::Context>,
}

impl NatsSink {
    /// A sink publishing through `js` to `{prefix}.{category}`, where the category is the message's
    /// destination category.
    pub fn new(js: jetstream::Context, prefix: impl Into<String>) -> Self {
        Self {
            run: Runner {
                publisher: js,
                subject: Subject::Prefix(prefix.into()),
                concurrency: DEFAULT_CONCURRENCY,
            },
        }
    }

    /// Chooses each message's subject with `subject` in place of `{prefix}.{category}`. A stream's messages
    /// keep their order only within one JetStream stream, so all of a stream's subjects should be captured
    /// by the same one.
    pub fn subject(
        mut self,
        subject: impl Fn(&message::OutboundMessage) -> String + Send + 'static,
    ) -> Self {
        self.run.subject = Subject::Custom(Box::new(subject));
        self
    }

    /// Publishes up to `streams` streams at once ([`DEFAULT_CONCURRENCY`] by default). A stream's own
    /// messages are always published one at a time.
    pub fn concurrency(mut self, streams: NonZeroUsize) -> Self {
        self.run.concurrency = streams;
        self
    }
}

impl sink::Sink for NatsSink {
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::SinkError> {
        sink::check_header_names(messages)?;
        self.run.publish(messages).await
    }
}

impl fmt::Debug for NatsSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsSink")
            .field("subject", &self.run.subject)
            .field("concurrency", &self.run.concurrency)
            .finish_non_exhaustive()
    }
}

/// Why [`ensure_stream`] rejected a stream.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EnsureError {
    /// No JetStream stream has the name.
    #[error("the JetStream stream does not exist")]
    Missing,
    /// None of the stream's subjects captures every subject the relay publishes to.
    #[error("the JetStream stream does not capture {subjects}")]
    NotCaptured {
        /// The subjects asked for.
        subjects: String,
    },
    /// The stream's duplicate window is shorter than required.
    #[error("the JetStream stream's duplicate window is {actual:?}, shorter than {required:?}")]
    WindowTooShort {
        /// The stream's duplicate window.
        actual: Duration,
        /// The minimum asked for.
        required: interval::Interval,
    },
    /// The server could not be asked: no connection, a timeout, JetStream disabled or another error.
    #[error("could not read the JetStream stream")]
    Nats(#[source] handler::BoxError),
}

/// Checks that the JetStream stream `name` exists, that one of its subjects captures `subjects`, and that it
/// dedupes message ids for at least `min_duplicate_window`.
///
/// `subjects` is a subject or a wildcard pattern: `{prefix}.>` for a [`NatsSink::new`] sink, or one
/// destination's subject. A message to a subject no stream captures fails as transient (no responders), so a
/// wrongly scoped stream would otherwise show only as retries.
///
/// A relay that retries a batch republishes it; the server drops the copies whose ids it saw within the
/// window. The window reduces duplicates; it does not remove them, so consumers still dedupe on the version.
///
/// Call it at startup: [`NatsSink`] treats a stream that does not answer as transient, so publishing to a
/// stream that was never created fails only when the subscription runs out of retries.
///
/// # Errors
///
/// - [`EnsureError::Missing`]: no stream has the name.
/// - [`EnsureError::NotCaptured`]: none of its subjects captures `subjects`.
/// - [`EnsureError::WindowTooShort`]: its duplicate window is shorter than `min_duplicate_window`.
/// - [`EnsureError::Nats`]: the request failed.
pub async fn ensure_stream(
    js: &jetstream::Context,
    name: &str,
    subjects: &str,
    min_duplicate_window: interval::Interval,
) -> Result<(), EnsureError> {
    let stream = match js.get_stream(name).await {
        Ok(stream) => stream,
        Err(error) if is_stream_not_found(&error) => return Err(EnsureError::Missing),
        Err(error) => return Err(EnsureError::Nats(Box::new(error))),
    };

    let config = &stream.cached_info().config;
    if !config
        .subjects
        .iter()
        .any(|filter| captures(filter, subjects))
    {
        return Err(EnsureError::NotCaptured {
            subjects: subjects.to_owned(),
        });
    }

    let actual = config.duplicate_window;
    if actual < min_duplicate_window.get() {
        return Err(EnsureError::WindowTooShort {
            actual,
            required: min_duplicate_window,
        });
    }

    Ok(())
}

/// The stream-run logic, over any [`Publisher`] so tests can fail single messages.
struct Runner<P> {
    publisher: P,
    subject: Subject,
    concurrency: NonZeroUsize,
}

enum Subject {
    Prefix(String),
    Custom(Box<dyn Fn(&message::OutboundMessage) -> String + Send>),
}

impl fmt::Debug for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prefix(prefix) => f.debug_tuple("Prefix").field(prefix).finish(),
            Self::Custom(_) => f.write_str("Custom"),
        }
    }
}

/// One message published and acknowledged.
trait Publisher: Sync {
    fn publish_acked(
        &self,
        subject: String,
        message: &message::OutboundMessage,
    ) -> impl Future<Output = Result<(), sink::SinkError>> + Send;
}

/// A stream's messages in batch order, each with its subject.
type StreamRun<'m> = Vec<(String, &'m message::OutboundMessage)>;

impl<P: Publisher> Runner<P> {
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::SinkError> {
        let publisher = &self.publisher;
        // Built before streaming: a closure in `map` makes the future not `Send` (a rustc
        // higher-ranked lifetime limitation).
        let runs: Vec<_> = self
            .stream_runs(messages)
            .into_iter()
            .map(|run| publish_run(publisher, run))
            .collect();

        let results: Vec<_> = futures_util::stream::iter(runs)
            .buffer_unordered(self.concurrency.get())
            .collect()
            .await;

        worst(results)
    }

    /// Groups `messages` by stream, keeping each stream's order.
    fn stream_runs<'m>(&self, messages: &'m [message::OutboundMessage]) -> Vec<StreamRun<'m>> {
        let mut runs: Vec<StreamRun<'m>> = Vec::new();
        let mut index: HashMap<stream::StreamId, usize> = HashMap::new();
        for message in messages {
            let subject = self.subject(message);
            let at = *index.entry(message.key).or_insert_with(|| {
                runs.push(Vec::new());
                runs.len() - 1
            });
            runs[at].push((subject, message));
        }

        runs
    }

    fn subject(&self, message: &message::OutboundMessage) -> String {
        match &self.subject {
            Subject::Prefix(prefix) => format!("{prefix}.{}", message.category),
            Subject::Custom(subject) => subject(message),
        }
    }
}

/// Publishes one stream's messages in order and stops at its first failure: a later version must not be
/// acknowledged after an earlier one failed.
async fn publish_run<P: Publisher>(
    publisher: &P,
    run: StreamRun<'_>,
) -> Result<(), sink::SinkError> {
    for (subject, message) in run {
        publisher.publish_acked(subject, message).await?;
    }

    Ok(())
}

/// The first fatal error, else the first error, else `Ok`.
fn worst(results: Vec<Result<(), sink::SinkError>>) -> Result<(), sink::SinkError> {
    let mut first = None;
    for error in results.into_iter().filter_map(Result::err) {
        if matches!(error, sink::SinkError::Fatal(_)) {
            return Err(error);
        }
        first.get_or_insert(error);
    }

    first.map_or(Ok(()), Err)
}

impl Publisher for jetstream::Context {
    async fn publish_acked(
        &self,
        subject: String,
        message: &message::OutboundMessage,
    ) -> Result<(), sink::SinkError> {
        let mut headers = HeaderMap::new();
        for (name, value) in &message.headers {
            // `insert` with a `&str` name panics on an invalid one; parsing fails instead.
            let name: HeaderName = name.parse().map_err(|_| {
                sink::SinkError::Fatal(Box::new(sink::InvalidHeaderName(name.to_string())))
            })?;
            headers.insert(name, value.as_str());
        }
        let publish = jetstream::message::PublishMessage::build()
            .payload(message.payload.clone())
            .headers(headers)
            .message_id(&message.id);

        let ack = self
            .send_publish(subject, publish)
            .await
            .map_err(classify)?;
        ack.await.map_err(classify)?;

        Ok(())
    }
}

fn classify(error: jetstream::context::PublishError) -> sink::SinkError {
    use jetstream::context::PublishErrorKind as Kind;

    let fatal = match error.kind() {
        Kind::MaxPayloadExceeded => true,
        // The sink sets no expected-last headers, so a retry gets the same answer.
        Kind::WrongLastMessageId | Kind::WrongLastSequence => true,
        Kind::Other => {
            is_subject_error(&error)
                || has_code(&error, jetstream::ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM)
        }
        // No responders: also returned while a stream elects a leader or recovers after a restart.
        Kind::StreamNotFound => false,
        _ => false,
    };

    if fatal {
        sink::SinkError::Fatal(Box::new(error))
    } else {
        sink::SinkError::Transient(Box::new(error))
    }
}

/// Whether async-nats rejected the subject before sending.
fn is_subject_error(error: &(dyn std::error::Error + 'static)) -> bool {
    error
        .source()
        .is_some_and(|source| source.is::<async_nats::SubjectError>())
}

/// Whether the JetStream API error behind `error` has `code`.
fn has_code(error: &(dyn std::error::Error + 'static), code: jetstream::ErrorCode) -> bool {
    error
        .source()
        .and_then(|source| source.downcast_ref::<jetstream::Error>())
        .is_some_and(|api| api.error_code() == code)
}

/// Whether the stream subject `filter` matches every subject `subjects` matches. `*` matches one token and
/// `>` the rest, one token or more.
fn captures(filter: &str, subjects: &str) -> bool {
    let (mut filter, mut subjects) = (filter.split('.'), subjects.split('.'));
    loop {
        match (filter.next(), subjects.next()) {
            (None, None) | (Some(">"), Some(_)) => return true,
            (Some("*"), Some(token)) if token != ">" => {}
            (Some(wanted), Some(token)) if wanted == token => {}
            _ => return false,
        }
    }
}

fn is_stream_not_found(error: &jetstream::context::GetStreamError) -> bool {
    matches!(
        error.kind(),
        jetstream::context::GetStreamErrorKind::JetStream(api)
            if api.error_code() == jetstream::ErrorCode::STREAM_NOT_FOUND
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use bytes::Bytes;

    use pges_core::{category, position};

    use super::*;

    const JOBS: category::CategoryName = pges_core::category!("jobs");

    type ErrorClass = fn(handler::BoxError) -> sink::SinkError;

    /// Records each publish; fails the ids in `fail` with the given class.
    #[derive(Default)]
    struct Fake {
        fail: Vec<(String, ErrorClass)>,
        published: Mutex<Vec<String>>,
        in_flight: Mutex<HashMap<stream::StreamId, usize>>,
        max_in_flight: Mutex<usize>,
    }

    impl Publisher for Fake {
        async fn publish_acked(
            &self,
            _subject: String,
            message: &message::OutboundMessage,
        ) -> Result<(), sink::SinkError> {
            {
                let mut in_flight = self.in_flight.lock().unwrap();
                let same_stream = in_flight.entry(message.key).or_default();
                assert_eq!(*same_stream, 0, "two messages of one stream in flight");
                *same_stream += 1;
                let total = in_flight.values().sum::<usize>();
                let mut max = self.max_in_flight.lock().unwrap();
                *max = (*max).max(total);
            }
            tokio::task::yield_now().await;
            *self
                .in_flight
                .lock()
                .unwrap()
                .get_mut(&message.key)
                .unwrap() -= 1;

            if let Some((_, class)) = self.fail.iter().find(|(id, _)| *id == message.id) {
                return Err(class("injected".into()));
            }
            self.published.lock().unwrap().push(message.id.clone());

            Ok(())
        }
    }

    fn message(position: u64, key: stream::StreamId, version: u64) -> message::OutboundMessage {
        message::OutboundMessage::new(
            message::Kind::Event,
            key,
            format!("{key}:{version}"),
            JOBS,
            position::Position::new(position).unwrap(),
            Vec::new(),
            Bytes::new(),
        )
    }

    /// A v1..v4 and B v1..v3, interleaved.
    fn interleaved() -> (
        stream::StreamId,
        stream::StreamId,
        Vec<message::OutboundMessage>,
    ) {
        let (a, b) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
        let messages = vec![
            message(1, a, 1),
            message(2, b, 1),
            message(3, a, 2),
            message(4, a, 3),
            message(5, b, 2),
            message(6, a, 4),
            message(7, b, 3),
        ];

        (a, b, messages)
    }

    fn runner(fake: Fake) -> Runner<Fake> {
        Runner {
            publisher: fake,
            subject: Subject::Prefix("t".into()),
            concurrency: DEFAULT_CONCURRENCY,
        }
    }

    fn ids(stream_id: stream::StreamId, versions: &[u64]) -> Vec<String> {
        versions
            .iter()
            .map(|v| format!("{stream_id}:{v}"))
            .collect()
    }

    fn published_of(runner: &Runner<Fake>, stream_id: stream::StreamId) -> Vec<String> {
        let prefix = format!("{stream_id}:");
        let published = runner.publisher.published.lock().unwrap();
        published
            .iter()
            .filter(|id| id.starts_with(&prefix))
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn nats_failure_stops_the_stream_run() {
        let (a, b, messages) = interleaved();
        let mut runner = runner(Fake {
            fail: vec![(format!("{a}:3"), sink::SinkError::Transient)],
            ..Fake::default()
        });

        let error = runner.publish(&messages).await.unwrap_err();

        assert!(matches!(error, sink::SinkError::Transient(_)), "{error:?}");
        assert_eq!(published_of(&runner, a), ids(a, &[1, 2]));
        assert_eq!(published_of(&runner, b), ids(b, &[1, 2, 3]));
    }

    #[tokio::test]
    async fn fatal_wins_over_transient() {
        let (a, b, messages) = interleaved();
        let mut runner = runner(Fake {
            fail: vec![
                (format!("{a}:1"), sink::SinkError::Transient),
                (format!("{b}:2"), sink::SinkError::Fatal),
            ],
            ..Fake::default()
        });

        let error = runner.publish(&messages).await.unwrap_err();

        assert!(matches!(error, sink::SinkError::Fatal(_)), "{error:?}");
        assert!(published_of(&runner, a).is_empty());
        assert_eq!(published_of(&runner, b), ids(b, &[1]));
    }

    #[tokio::test]
    async fn streams_run_concurrently_and_each_in_order() {
        let (a, b, messages) = interleaved();
        let mut runner = runner(Fake::default());

        runner.publish(&messages).await.unwrap();

        assert_eq!(published_of(&runner, a), ids(a, &[1, 2, 3, 4]));
        assert_eq!(published_of(&runner, b), ids(b, &[1, 2, 3]));
        assert_eq!(*runner.publisher.max_in_flight.lock().unwrap(), 2);
    }

    #[tokio::test]
    async fn concurrency_one_publishes_one_stream_at_a_time() {
        let (_, _, messages) = interleaved();
        let mut runner = runner(Fake::default());
        runner.concurrency = NonZeroUsize::MIN;

        runner.publish(&messages).await.unwrap();

        assert_eq!(runner.publisher.published.lock().unwrap().len(), 7);
        assert_eq!(*runner.publisher.max_in_flight.lock().unwrap(), 1);
    }

    #[test]
    fn debug_shows_the_subject_rule() {
        fn debug<T: fmt::Debug>(_: &T) {}
        let _ = debug::<crate::relay::Relay<NatsSink, crate::map::Typed>>;

        let prefix = format!("{:?}", Subject::Prefix("shop".into()));
        let custom = format!("{:?}", Subject::Custom(Box::new(|_| String::new())));

        assert_eq!(prefix, r#"Prefix("shop")"#);
        assert_eq!(custom, "Custom");
    }

    #[test]
    fn captures_follows_wildcards() {
        let captured = [
            ("shop.>", "shop.>"),
            ("shop.>", "shop.orders"),
            (">", "shop.>"),
            ("shop.*", "shop.orders"),
            ("shop.*", "shop.*"),
            ("*.>", "shop.orders.v1"),
            ("shop.orders", "shop.orders"),
        ];
        for (filter, subjects) in captured {
            assert!(captures(filter, subjects), "{filter} captures {subjects}");
        }
        let not_captured = [
            ("shop.*", "shop.>"),
            ("shop.orders", "shop.>"),
            ("shop.>", "shop"),
            ("shop.>", "other.orders"),
            ("shop", "shop.orders"),
            ("shop.orders.v1", "shop.orders"),
        ];
        for (filter, subjects) in not_captured {
            assert!(
                !captures(filter, subjects),
                "{filter} does not capture {subjects}"
            );
        }
    }

    #[test]
    fn classify_publish_errors() {
        use jetstream::context::{PublishError, PublishErrorKind as Kind};

        let fatal = [
            Kind::MaxPayloadExceeded,
            Kind::WrongLastMessageId,
            Kind::WrongLastSequence,
        ];
        for kind in fatal {
            let class = classify(PublishError::new(kind));
            assert!(matches!(class, sink::SinkError::Fatal(_)), "{kind:?}");
        }
        let transient = [
            Kind::StreamNotFound,
            Kind::TimedOut,
            Kind::BrokenPipe,
            Kind::MaxAckPending,
            Kind::Other,
        ];
        for kind in transient {
            let class = classify(PublishError::new(kind));
            assert!(matches!(class, sink::SinkError::Transient(_)), "{kind:?}");
        }
    }
}

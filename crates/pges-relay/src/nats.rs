//! A sink publishing to NATS JetStream (feature `nats`).
//!
//! [`NatsSink`] publishes each message to `{prefix}.{category}`, as a CloudEvent in binary content mode on
//! the NATS binding ([`wire::Binding::Nats`]): attributes in `ce-*` headers with percent-encoded values, the
//! event's data as the payload. The `Nats-Msg-Id` is the subject and the message id, `{subject}|{id}`
//! ([`wire::nats_msg_id`]), so the server drops a republished copy within the stream's duplicate window, and
//! two routes of one event captured by one stream never drop each other. [`NatsSink::ensure_stream`] checks
//! that the destination stream exists, captures the sink's subjects and has a long enough window; the relay
//! does not create streams.

use std::{
    borrow::Cow, collections::HashMap, fmt, future::Future, num::NonZeroUsize, time::Duration,
};

use async_nats::{HeaderMap, jetstream};
use futures_util::StreamExt as _;

use pges_core::{category, interval, stream};
use pges_subscribe::handler;

use crate::{message, sink, wire};

/// How many streams [`NatsSink`] publishes at once by default. Each in-flight stream waits on one ack, so
/// this bounds the acks outstanding on the connection.
pub const DEFAULT_CONCURRENCY: Concurrency = crate::concurrency!(64);

/// How long a batch may take, from the first publish to the last acknowledgement, by default: the same as
/// Kafka's.
pub const DEFAULT_DELIVERY_TIMEOUT: interval::Interval = pges_core::interval!(60 s);

/// A subject prefix: the sink publishes to `{prefix}.{category}`.
///
/// One or more dot-separated tokens, each non-empty, of visible ASCII other than the wildcards `*` and `>`.
/// Write a literal with [`subject_prefix!`](crate::subject_prefix!); parse one read at run time with
/// [`SubjectPrefix::parse`].
///
/// ```
/// use pges_relay::nats;
///
/// const SHOP: nats::SubjectPrefix = pges_relay::subject_prefix!("shop");
///
/// assert_eq!(SHOP.wildcard(), "shop.>");
/// assert!(nats::SubjectPrefix::parse("shop.*").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SubjectPrefix(Cow<'static, str>);

impl SubjectPrefix {
    /// Validates a static prefix. For a literal, [`subject_prefix!`](crate::subject_prefix!) turns an
    /// invalid one into a compile error instead.
    pub const fn new(prefix: &'static str) -> Result<Self, SubjectError> {
        match validate_subject(prefix.as_bytes()) {
            Ok(()) => Ok(Self(Cow::Borrowed(prefix))),
            Err(error) => Err(error),
        }
    }

    /// Validates a prefix read at run time.
    pub fn parse(prefix: impl Into<String>) -> Result<Self, SubjectError> {
        let prefix = prefix.into();
        validate_subject(prefix.as_bytes())?;

        Ok(Self(Cow::Owned(prefix)))
    }

    /// The prefix.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The subject of `category` under this prefix, `{prefix}.{category}`.
    pub fn subject(&self, category: category::CategoryName) -> Subject {
        Subject(Cow::Owned(format!("{}.{category}", self.0)))
    }

    /// The pattern of every subject under this prefix, `{prefix}.>`: what a JetStream stream captures.
    pub fn wildcard(&self) -> String {
        format!("{}.>", self.0)
    }

    pub(crate) const fn borrowed(prefix: &'static str) -> Self {
        Self(Cow::Borrowed(prefix))
    }
}

impl fmt::Display for SubjectPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A publish subject: one or more dot-separated tokens, each non-empty, of visible ASCII other than the
/// wildcards `*` and `>`. What a custom route ([`NatsSink::subject`]) returns; build the subjects once, at
/// startup, so a bad one fails there. Write a literal with [`subject!`](crate::subject!); parse one read at
/// run time with [`Subject::parse`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Subject(Cow<'static, str>);

impl Subject {
    /// Validates a static subject. For a literal, [`subject!`](crate::subject!) turns an invalid one into a
    /// compile error instead.
    pub const fn new(subject: &'static str) -> Result<Self, SubjectError> {
        match validate_subject(subject.as_bytes()) {
            Ok(()) => Ok(Self(Cow::Borrowed(subject))),
            Err(error) => Err(error),
        }
    }

    /// Validates a subject read at run time.
    pub fn parse(subject: impl Into<String>) -> Result<Self, SubjectError> {
        let subject = subject.into();
        validate_subject(subject.as_bytes())?;

        Ok(Self(Cow::Owned(subject)))
    }

    /// The subject.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) const fn borrowed(subject: &'static str) -> Self {
        Self(Cow::Borrowed(subject))
    }
}

impl fmt::Display for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a string is not a [`Subject`] or [`SubjectPrefix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SubjectError {
    /// A token is empty: the string is empty, starts or ends with `.`, or has `..`.
    #[error("a subject's tokens cannot be empty")]
    EmptyToken,
    /// A character is a wildcard (`*`, `>`), whitespace, or not visible ASCII.
    #[error("a subject has only visible ASCII, without the wildcards * and >")]
    InvalidCharacter,
}

/// A [`SubjectPrefix`] from a literal, checked at compile time (feature `nats`).
///
/// ```compile_fail
/// let invalid = pges_relay::subject_prefix!("shop.>");
/// ```
#[macro_export]
macro_rules! subject_prefix {
    ($prefix:expr $(,)?) => {{
        const PREFIX: $crate::nats::SubjectPrefix = $crate::__private::subject_prefix($prefix);

        PREFIX
    }};
}

/// A [`Subject`] from a literal, checked at compile time (feature `nats`).
///
/// ```
/// const AUDIT: pges_relay::nats::Subject = pges_relay::subject!("shop.audit");
/// ```
///
/// ```compile_fail
/// let invalid = pges_relay::subject!("shop..audit");
/// ```
#[macro_export]
macro_rules! subject {
    ($subject:expr $(,)?) => {{
        const SUBJECT: $crate::nats::Subject = $crate::__private::subject($subject);

        SUBJECT
    }};
}

/// How many streams [`NatsSink`] publishes at once: at least one.
///
/// ```
/// const FEW: pges_relay::nats::Concurrency = pges_relay::concurrency!(8);
///
/// assert_eq!(FEW.get(), 8);
/// assert_eq!(pges_relay::nats::Concurrency::new(0), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Concurrency(NonZeroUsize);

impl Concurrency {
    /// `streams` streams at once, or `None` for 0.
    pub const fn new(streams: usize) -> Option<Self> {
        match NonZeroUsize::new(streams) {
            Some(streams) => Some(Self(streams)),
            None => None,
        }
    }

    /// The number of streams.
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

/// A [`Concurrency`] from a literal, checked at compile time (feature `nats`).
///
/// ```compile_fail
/// let none = pges_relay::concurrency!(0);
/// ```
#[macro_export]
macro_rules! concurrency {
    ($streams:expr $(,)?) => {{
        const STREAMS: $crate::nats::Concurrency = match $crate::nats::Concurrency::new($streams) {
            ::core::option::Option::Some(streams) => streams,
            #[allow(clippy::panic)]
            ::core::option::Option::None => ::core::panic!("the concurrency is at least 1"),
        };

        STREAMS
    }};
}

/// Publishes to NATS JetStream, one stream's messages at a time.
///
/// A stream's messages are published in order, each one only after the previous one's ack arrived, so a
/// later version is never acknowledged after an earlier one failed. Different streams are published
/// concurrently, up to [`NatsSink::concurrency`] at once.
///
/// A batch is bounded by [`NatsSink::delivery_timeout`]; each publish's ack also by the
/// [`jetstream::Context`]'s own timeout (`Context::set_timeout`). A publish that times out mid-batch leaves
/// the stream's later messages unsent, so the retry starts from the checkpoint without a gap.
///
/// # Errors
///
/// [`publish`](sink::Sink::publish) fails with the first error of the batch, after every other stream has
/// finished; a stream's messages after its failure are not sent.
///
/// - [`sink::PublishError::Transient`]: the batch took longer than the delivery timeout, a publish or ack
///   timed out, the connection broke, no stream answered for the subject, or the server returned another
///   error. JetStream does not answer for a stream while it elects a leader or recovers after a restart, so
///   a missing stream is retried too, within the subscription's retry policy; check that the stream exists
///   at startup with [`NatsSink::ensure_stream`].
/// - [`sink::PublishError::Fatal`]: the server rejected the subject, or a message is larger than the server
///   or the stream accepts. A batch with both returns a fatal error.
pub struct NatsSink {
    run: Runner<jetstream::Context>,
}

impl NatsSink {
    /// A sink publishing through `js` to `{prefix}.{category}`, where the category is the message's
    /// destination category.
    pub fn new(js: jetstream::Context, prefix: SubjectPrefix) -> Self {
        Self {
            run: Runner {
                publisher: js,
                route: Route::Prefix(prefix),
                concurrency: DEFAULT_CONCURRENCY,
                delivery_timeout: DEFAULT_DELIVERY_TIMEOUT,
            },
        }
    }

    /// Chooses each message's subject with `route` in place of `{prefix}.{category}`. A stream's messages
    /// keep their order only within one JetStream stream, so all of a stream's subjects should be captured
    /// by the same one. Check the stream with [`NatsSink::ensure_stream_captures`].
    pub fn subject(
        mut self,
        route: impl Fn(&message::OutboundMessage) -> Subject + Send + 'static,
    ) -> Self {
        self.run.route = Route::Custom(Box::new(route));
        self
    }

    /// Publishes up to `streams` streams at once ([`DEFAULT_CONCURRENCY`] by default). A stream's own
    /// messages are always published one at a time.
    pub fn concurrency(mut self, streams: Concurrency) -> Self {
        self.run.concurrency = streams;
        self
    }

    /// Fails a batch that is not fully acknowledged within `timeout` ([`DEFAULT_DELIVERY_TIMEOUT`] by
    /// default), as the Kafka sink's `delivery_timeout` does.
    pub fn delivery_timeout(mut self, timeout: interval::Interval) -> Self {
        self.run.delivery_timeout = timeout;
        self
    }

    /// Checks that the JetStream stream `stream` exists, captures every subject this sink publishes to
    /// (`{prefix}.>`), and dedupes message ids for at least `min_duplicate_window`.
    ///
    /// A message to a subject no stream captures fails as transient (no responders), so a wrongly scoped
    /// stream would otherwise show only as retries. A relay that retries a batch republishes it; the server
    /// drops the copies whose ids it saw within the window. The window reduces duplicates; it does not remove
    /// them, so consumers still dedupe on the version.
    ///
    /// Call it at startup: the sink treats a stream that does not answer as transient, so publishing to a
    /// stream that was never created fails only when the subscription runs out of retries.
    ///
    /// # Errors
    ///
    /// - [`EnsureError::Missing`]: no stream has the name.
    /// - [`EnsureError::NotCaptured`]: none of its subjects captures `{prefix}.>`.
    /// - [`EnsureError::WindowTooShort`]: its duplicate window is shorter than `min_duplicate_window`.
    /// - [`EnsureError::CustomRoute`]: the sink has a custom route; use
    ///   [`ensure_stream_captures`](Self::ensure_stream_captures).
    /// - [`EnsureError::Nats`]: the request failed.
    pub async fn ensure_stream(
        &self,
        stream: &str,
        min_duplicate_window: interval::Interval,
    ) -> Result<(), EnsureError> {
        let Route::Prefix(prefix) = &self.run.route else {
            return Err(EnsureError::CustomRoute);
        };

        ensure(
            &self.run.publisher,
            stream,
            &[prefix.wildcard()],
            min_duplicate_window,
        )
        .await
    }

    /// Checks, for a sink with a custom route, that the JetStream stream `stream` exists, captures each of
    /// `subjects`, and dedupes message ids for at least `min_duplicate_window`. Pass every subject the route
    /// can return. Errors as [`ensure_stream`](Self::ensure_stream).
    pub async fn ensure_stream_captures(
        &self,
        stream: &str,
        subjects: &[Subject],
        min_duplicate_window: interval::Interval,
    ) -> Result<(), EnsureError> {
        let subjects: Vec<String> = subjects.iter().map(|s| s.as_str().to_owned()).collect();

        ensure(&self.run.publisher, stream, &subjects, min_duplicate_window).await
    }
}

impl sink::Sink for NatsSink {
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::PublishError> {
        self.run.publish(messages).await
    }
}

impl fmt::Debug for NatsSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsSink")
            .field("route", &self.run.route)
            .field("concurrency", &self.run.concurrency)
            .field("delivery_timeout", &self.run.delivery_timeout)
            .finish_non_exhaustive()
    }
}

/// Why [`NatsSink::ensure_stream`] rejected a stream.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EnsureError {
    /// No JetStream stream has the name.
    #[error("the JetStream stream does not exist")]
    Missing,
    /// None of the stream's subjects captures every subject the sink publishes to.
    #[error("the JetStream stream does not capture {subjects}")]
    NotCaptured {
        /// The subject or pattern not captured.
        subjects: String,
    },
    /// The stream's duplicate window is shorter than required.
    #[error("the JetStream stream's duplicate window is {actual:?}, shorter than {required:?}")]
    WindowTooShort {
        /// The stream's duplicate window.
        actual: Duration,
        /// The minimum asked for.
        required: Duration,
    },
    /// [`NatsSink::ensure_stream`] was called on a sink with a custom route, whose subjects it cannot know.
    #[error("the sink has a custom route; check its subjects with ensure_stream_captures")]
    CustomRoute,
    /// The server could not be asked: no connection, a timeout, JetStream disabled or another error.
    #[error("could not read the JetStream stream")]
    Nats(#[source] handler::BoxError),
}

async fn ensure(
    js: &jetstream::Context,
    name: &str,
    subjects: &[String],
    min_duplicate_window: interval::Interval,
) -> Result<(), EnsureError> {
    let stream = match js.get_stream(name).await {
        Ok(stream) => stream,
        Err(error) if is_stream_not_found(&error) => return Err(EnsureError::Missing),
        Err(error) => return Err(EnsureError::Nats(Box::new(error))),
    };

    let config = &stream.cached_info().config;
    for wanted in subjects {
        if !config
            .subjects
            .iter()
            .any(|filter| captures(filter, wanted))
        {
            return Err(EnsureError::NotCaptured {
                subjects: wanted.clone(),
            });
        }
    }

    let actual = config.duplicate_window;
    if actual < min_duplicate_window.get() {
        return Err(EnsureError::WindowTooShort {
            actual,
            required: min_duplicate_window.get(),
        });
    }

    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("the batch was not acknowledged within {0:?}")]
struct TimedOut(Duration);

/// The stream-run logic, over any [`Publisher`] so tests can fail single messages.
struct Runner<P> {
    publisher: P,
    route: Route,
    concurrency: Concurrency,
    delivery_timeout: interval::Interval,
}

enum Route {
    Prefix(SubjectPrefix),
    Custom(Box<dyn Fn(&message::OutboundMessage) -> Subject + Send>),
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prefix(prefix) => f.debug_tuple("Prefix").field(&prefix.as_str()).finish(),
            Self::Custom(_) => f.write_str("Custom"),
        }
    }
}

/// One message published and acknowledged.
trait Publisher: Sync {
    fn publish_acked(
        &self,
        subject: Subject,
        message: &message::OutboundMessage,
    ) -> impl Future<Output = Result<(), sink::PublishError>> + Send;
}

/// A stream's messages in batch order, each with its subject.
type StreamRun<'m> = Vec<(Subject, &'m message::OutboundMessage)>;

impl<P: Publisher> Runner<P> {
    /// Publishes every stream's run, failing as transient when they take longer than the delivery timeout.
    async fn publish(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::PublishError> {
        let limit = self.delivery_timeout.get();

        tokio::time::timeout(limit, self.publish_runs(messages))
            .await
            .unwrap_or_else(|_| Err(sink::PublishError::Transient(Box::new(TimedOut(limit)))))
    }

    async fn publish_runs(
        &mut self,
        messages: &[message::OutboundMessage],
    ) -> Result<(), sink::PublishError> {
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
            let at = *index.entry(message.stream_id).or_insert_with(|| {
                runs.push(Vec::new());
                runs.len() - 1
            });
            runs[at].push((subject, message));
        }

        runs
    }

    fn subject(&self, message: &message::OutboundMessage) -> Subject {
        match &self.route {
            Route::Prefix(prefix) => prefix.subject(message.destination),
            Route::Custom(route) => route(message),
        }
    }
}

/// Publishes one stream's messages in order and stops at its first failure: a later version must not be
/// acknowledged after an earlier one failed.
async fn publish_run<P: Publisher>(
    publisher: &P,
    run: StreamRun<'_>,
) -> Result<(), sink::PublishError> {
    for (subject, message) in run {
        publisher.publish_acked(subject, message).await?;
    }

    Ok(())
}

/// The first fatal error, else the first error, else `Ok`.
fn worst(results: Vec<Result<(), sink::PublishError>>) -> Result<(), sink::PublishError> {
    let mut first = None;
    for error in results.into_iter().filter_map(Result::err) {
        if matches!(error, sink::PublishError::Fatal(_)) {
            return Err(error);
        }
        first.get_or_insert(error);
    }

    first.map_or(Ok(()), Err)
}

impl Publisher for jetstream::Context {
    async fn publish_acked(
        &self,
        subject: Subject,
        message: &message::OutboundMessage,
    ) -> Result<(), sink::PublishError> {
        let mut headers = HeaderMap::new();
        // Every name is a wire attribute's or `ce-` and a checked extension name. Every value is percent-encoded
        // visible ASCII, except the plain trace headers, which are sent only when visible ASCII and spaces, so
        // neither `insert` panics nor a value is altered.
        for (name, value) in message.headers(wire::Binding::Nats) {
            headers.insert(name.as_ref(), value.as_ref());
        }
        let payload = match &message.body {
            message::Body::Event { payload, .. } => payload.clone(),
            message::Body::Deleted => bytes::Bytes::new(),
        };
        let publish = jetstream::message::PublishMessage::build()
            .payload(payload)
            .headers(headers)
            .message_id(wire::nats_msg_id(subject.as_str(), &message.id()));

        let ack = self
            .send_publish(subject.as_str().to_owned(), publish)
            .await
            .map_err(classify)?;
        ack.await.map_err(classify)?;

        Ok(())
    }
}

fn classify(error: jetstream::context::PublishError) -> sink::PublishError {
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
        sink::PublishError::Fatal(Box::new(error))
    } else {
        sink::PublishError::Transient(Box::new(error))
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

/// The rule behind [`Subject`] and [`SubjectPrefix`]: dot-separated non-empty tokens of visible ASCII
/// without wildcards.
pub(crate) const fn validate_subject(subject: &[u8]) -> Result<(), SubjectError> {
    if subject.is_empty() || subject[0] == b'.' || subject[subject.len() - 1] == b'.' {
        return Err(SubjectError::EmptyToken);
    }
    let mut at = 0;
    while at < subject.len() {
        let byte = subject[at];
        if !byte.is_ascii_graphic() || byte == b'*' || byte == b'>' {
            return Err(SubjectError::InvalidCharacter);
        }
        if byte == b'.' && subject[at + 1] == b'.' {
            return Err(SubjectError::EmptyToken);
        }
        at += 1;
    }

    Ok(())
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

    type ErrorClass = fn(handler::BoxError) -> sink::PublishError;

    /// Records each publish; fails the ids in `fail` with the given class, and never acknowledges the ids in
    /// `hang`.
    #[derive(Default)]
    struct Fake {
        fail: Vec<(String, ErrorClass)>,
        hang: Vec<String>,
        published: Mutex<Vec<String>>,
        in_flight: Mutex<HashMap<stream::StreamId, usize>>,
        max_in_flight: Mutex<usize>,
    }

    impl Publisher for Fake {
        async fn publish_acked(
            &self,
            _subject: Subject,
            message: &message::OutboundMessage,
        ) -> Result<(), sink::PublishError> {
            {
                let mut in_flight = self.in_flight.lock().unwrap();
                let same_stream = in_flight.entry(message.stream_id).or_default();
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
                .get_mut(&message.stream_id)
                .unwrap() -= 1;

            let id = message.id().to_string();
            if self.hang.contains(&id) {
                std::future::pending::<()>().await;
            }
            if let Some((_, class)) = self.fail.iter().find(|(failing, _)| *failing == id) {
                return Err(class("injected".into()));
            }
            self.published.lock().unwrap().push(id);

            Ok(())
        }
    }

    fn message(position: u64, key: stream::StreamId, version: u64) -> message::OutboundMessage {
        let mut message = message::OutboundMessage::deletion(
            position::Position::new(position).unwrap(),
            key,
            JOBS,
        );
        message.body = message::Body::Event {
            version: pges_core::version::Version::new(version).unwrap(),
            commit_id: pges_core::commit::CommitId::generate(),
            type_name: wire::TypeName::trusted("job.noted"),
            schema_version: pges_core::event::SchemaVersion::FIRST,
            content_type: pges_core::event::ContentType::JSON,
            payload: Bytes::new(),
        };

        message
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
            route: Route::Prefix(crate::subject_prefix!("t")),
            concurrency: DEFAULT_CONCURRENCY,
            delivery_timeout: DEFAULT_DELIVERY_TIMEOUT,
        }
    }

    fn ids(stream_id: stream::StreamId, versions: &[u64]) -> Vec<String> {
        versions
            .iter()
            .map(|v| format!("jobs:{stream_id}:{v}"))
            .collect()
    }

    fn published_of(runner: &Runner<Fake>, stream_id: stream::StreamId) -> Vec<String> {
        let prefix = format!("jobs:{stream_id}:");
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
            fail: vec![(format!("jobs:{a}:3"), sink::PublishError::Transient)],
            ..Fake::default()
        });

        let error = runner.publish(&messages).await.unwrap_err();

        assert!(
            matches!(error, sink::PublishError::Transient(_)),
            "{error:?}"
        );
        assert_eq!(published_of(&runner, a), ids(a, &[1, 2]));
        assert_eq!(published_of(&runner, b), ids(b, &[1, 2, 3]));
    }

    #[tokio::test]
    async fn fatal_wins_over_transient() {
        let (a, b, messages) = interleaved();
        let mut runner = runner(Fake {
            fail: vec![
                (format!("jobs:{a}:1"), sink::PublishError::Transient),
                (format!("jobs:{b}:2"), sink::PublishError::Fatal),
            ],
            ..Fake::default()
        });

        let error = runner.publish(&messages).await.unwrap_err();

        assert!(matches!(error, sink::PublishError::Fatal(_)), "{error:?}");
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
        runner.concurrency = crate::concurrency!(1);

        runner.publish(&messages).await.unwrap();

        assert_eq!(runner.publisher.published.lock().unwrap().len(), 7);
        assert_eq!(*runner.publisher.max_in_flight.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_past_the_delivery_timeout_is_transient() {
        let (a, b, messages) = interleaved();
        let mut runner = runner(Fake {
            hang: vec![format!("jobs:{a}:2")],
            ..Fake::default()
        });
        runner.delivery_timeout = pges_core::interval!(5 s);

        let error = runner.publish(&messages).await.unwrap_err();

        assert!(
            matches!(&error, sink::PublishError::Transient(source) if source.is::<TimedOut>()),
            "{error:?}"
        );
        assert_eq!(published_of(&runner, a), ids(a, &[1]));
        assert_eq!(published_of(&runner, b), ids(b, &[1, 2, 3]));
    }

    #[test]
    fn debug_shows_the_subject_rule() {
        fn debug<T: fmt::Debug>(_: &T) {}
        let _ = debug::<crate::Relay<crate::map::Typed, NatsSink>>;

        let prefix = format!("{:?}", Route::Prefix(crate::subject_prefix!("shop")));
        let custom = format!(
            "{:?}",
            Route::Custom(Box::new(|_| crate::subject!("shop.x")))
        );

        assert_eq!(prefix, r#"Prefix("shop")"#);
        assert_eq!(custom, "Custom");
    }

    #[test]
    fn subjects_and_prefixes() {
        for valid in ["shop", "shop.orders", "$JS.x", "a-b_c.d~e"] {
            assert_eq!(SubjectPrefix::parse(valid).unwrap().as_str(), valid);
            assert_eq!(Subject::parse(valid).unwrap().to_string(), valid);
        }
        let invalid = [
            ("", SubjectError::EmptyToken),
            (".shop", SubjectError::EmptyToken),
            ("shop.", SubjectError::EmptyToken),
            ("shop..orders", SubjectError::EmptyToken),
            ("shop.*", SubjectError::InvalidCharacter),
            ("shop.>", SubjectError::InvalidCharacter),
            ("shop orders", SubjectError::InvalidCharacter),
            ("shop\torders", SubjectError::InvalidCharacter),
            ("caf\u{e9}", SubjectError::InvalidCharacter),
        ];
        for (subject, error) in invalid {
            assert_eq!(SubjectPrefix::parse(subject), Err(error), "{subject:?}");
            assert_eq!(Subject::parse(subject), Err(error), "{subject:?}");
        }

        const SHOP: SubjectPrefix = crate::subject_prefix!("shop");
        assert_eq!(
            SHOP.subject(pges_core::category!("orders")),
            crate::subject!("shop.orders")
        );
        assert_eq!(SHOP.wildcard(), "shop.>");
        assert_eq!(Concurrency::new(0), None);
        assert_eq!(Concurrency::new(3).map(Concurrency::get), Some(3));
        assert_eq!(DEFAULT_CONCURRENCY.get(), 64);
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
            assert!(matches!(class, sink::PublishError::Fatal(_)), "{kind:?}");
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
            assert!(
                matches!(class, sink::PublishError::Transient(_)),
                "{kind:?}"
            );
        }
    }
}

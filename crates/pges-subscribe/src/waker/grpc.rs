//! Waking from the sequencer's gRPC watch, `pges.watch.v1.Watch`: the production default, for subscribers in
//! other processes than the sequencer.

use std::{fmt, str::FromStr, time::Duration};

use tokio::time::Instant;

use pges_core::{high_water, interval, non_empty, position, store};
use pges_watch_proto::v1;

use crate::waker;

mod connect;
mod seen;
mod tls;

/// Why a [`ClientTls`] could not be built: the same type as [`pges_core::tls::TlsError`].
#[cfg(feature = "wake-grpc-tls")]
pub use pges_core::tls::TlsError;

/// Streams a store's high-water mark from the leading sequencer's gRPC watch (its `watch-grpc` feature,
/// `pges-sequencer --grpc-listen`).
///
/// Give it the address of every sequencer of the database. Only the leader serves the watch; the others answer
/// `UNAVAILABLE`, so the waker tries each address in turn until one serves, and moves on when the leader stops
/// leading. Values from every leader are merged, keeping the highest position of the store and of each
/// category, and the highest LSN: positions never go down, so the waker never reports less than it already
/// did.
///
/// It resolves when the highest values seen so far have passed `known` ([`waker::has_passed`]), at once if
/// they already have, even while no stream is open. It also resolves once, whatever `known` says, on the first
/// value of each new stream (the first stream and every reconnect), because values sent while no stream was
/// open are gone, and on a value from a leader with a higher fence than any before.
///
/// While no endpoint serves, the waker keeps trying inside [`Waker::changed`](waker::Waker::changed): after a
/// round in which every endpoint failed it waits 100 ms, doubling after each further failed round up to 5 s.
/// A stream that ended within 5 s of opening counts as a failed round; one that lasted longer is replaced at
/// once. Nothing new is sequenced while no sequencer leads, so a short gap (a restart, a handover) costs the
/// subscriber nothing. Once no endpoint has served for [`GrpcConfig::unreachable_after`], each failed round
/// fails the call with [`WakeError::Other`](waker::WakeError::Other) holding an [`Unreachable`]; a
/// subscription then shows `Recovering` and reads the log after each retry until an endpoint serves again.
///
/// Refusals that retrying does not fix are reported at once, as a [`Rejected`] in the same place: a round in
/// which no endpoint served and one answered `UNIMPLEMENTED`, `INVALID_ARGUMENT`, `PERMISSION_DENIED`,
/// `UNAUTHENTICATED` or `FAILED_PRECONDITION` (a wrong server or port), or failed TLS on a certificate; and a
/// stream that sent a position no sequencer sends. Other failures, `UNAVAILABLE` and `RESOURCE_EXHAUSTED`
/// among them, are retried as above.
///
/// The waiting and the reconnects happen inside the call, so a subscriber that drops it (to shut down or renew
/// its lease) does not wait for them, and a later call waits only for what is left of the backoff. An attempt
/// cut short by a dropped call counts as failed, and the next call tries the next endpoint. HTTP/2
/// keepalive pings detect a connection that died silently. The waker keeps no connection of the store's pool.
///
/// Endpoints are `http://host:port` URIs ([`Endpoint`]), or `https://host:port` with the `wake-grpc-tls`
/// feature, verified against the system's root certificates or a given CA (`GrpcConfig::tls`).
///
/// ```no_run
/// use pges_core::non_empty;
/// use pges_subscribe::waker::grpc;
///
/// # fn example(store: pges_core::store::StoreId) -> Result<(), grpc::EndpointError> {
/// let waker = grpc::GrpcWaker::new(
///     store,
///     non_empty!["http://sequencer-0:50051".parse()?, "http://sequencer-1:50051".parse()?],
/// );
/// # Ok(())
/// # }
/// ```
pub struct GrpcWaker {
    store: store::StoreId,
    endpoints: Vec<connect::Target>,
    config: GrpcConfig,
    watching: Option<Watching>,
    seen: seen::Seen,
    recheck: Recheck,
    backoff: waker::backoff::Backoff,
    rotation: connect::Rotation,
}

impl GrpcWaker {
    /// Watches `store` through the sequencers at `endpoints`, with the default [`GrpcConfig`]. Connects on
    /// the first call, not here.
    pub fn new(store: store::StoreId, endpoints: non_empty::NonEmpty<Endpoint>) -> Self {
        Self::with_config(store, endpoints, GrpcConfig::default())
    }

    /// Like [`GrpcWaker::new`], with `config`.
    pub fn with_config(
        store: store::StoreId,
        endpoints: non_empty::NonEmpty<Endpoint>,
        config: GrpcConfig,
    ) -> Self {
        let rotation = connect::Rotation::new(endpoints.len());
        let endpoints = endpoints
            .into_iter()
            .map(|endpoint| endpoint.configured(&config))
            .collect();

        Self {
            store,
            endpoints,
            config,
            watching: None,
            seen: seen::Seen::default(),
            recheck: Recheck::NotDue,
            backoff: waker::backoff::Backoff::default(),
            rotation,
        }
    }
}

impl waker::Waker for GrpcWaker {
    /// Resolves with the highest positions any leader announced. Categories no leader listed are at
    /// [`position::Position::BEGINNING`].
    async fn changed(
        &mut self,
        known: &high_water::HighWater,
    ) -> Result<high_water::HighWater, waker::WakeError> {
        loop {
            // Checked before connecting: what earlier streams announced stays true while none is open.
            let high = self.seen.high_water();
            if self.recheck == Recheck::Due {
                self.recheck = Recheck::NotDue;
                return Ok(high);
            }
            if waker::has_passed(&high, known) {
                return Ok(high);
            }

            // Cancel safety: the stream, the values and the recheck are stored with no await in between, so
            // a call dropped after a stream's first value still fires on the next call. The backoff stores its
            // deadline, so a dropped call does not restart the wait.
            let watching = match &mut self.watching {
                Some(watching) => watching,
                None => {
                    if let Some(retry_at) = self.backoff.retry_at() {
                        tokio::time::sleep_until(retry_at).await;
                    }
                    match self.connect().await {
                        Ok(watching) => {
                            self.backoff.connected();
                            self.watching.insert(watching)
                        }
                        Err(connect::RoundFailed::Rejected(rejected)) => {
                            self.backoff.failed(Instant::now());
                            return Err(waker::WakeError::Other(Box::new(rejected)));
                        }
                        Err(connect::RoundFailed::Unreachable(last)) => {
                            let now = Instant::now();
                            self.backoff.failed(now);
                            let unreachable = self.rotation.unreachable_for(now);
                            if unreachable >= self.config.unreachable_after {
                                return Err(waker::WakeError::Other(Box::new(Unreachable {
                                    store: self.store,
                                    unreachable,
                                    last,
                                })));
                            }
                            continue;
                        }
                    }
                }
            };

            let received = match watching.stream.message().await {
                Ok(Some(message)) => Received::Value(self.seen.record(&message)),
                Ok(None) | Err(_) => Received::End,
            };
            match received {
                Received::Value(Some(term)) => {
                    // The first value of a new stream: values sent while no stream was open are gone.
                    if watching.first == First::Awaited || term == seen::Term::New {
                        watching.first = First::Received;
                        self.recheck = Recheck::Due;
                    }
                }
                // A position no sequencer sends: the server is broken, and reconnecting will not fix it.
                // Values may have been missed, so the first value of the next stream fires.
                Received::Value(None) => {
                    self.watching = None;
                    self.backoff.failed(Instant::now());
                    let endpoint = self.endpoints[self.rotation.current()].uri.clone();
                    return Err(waker::WakeError::Other(Box::new(Rejected {
                        store: self.store,
                        endpoint,
                        rejection: Rejection::Protocol,
                        reason: format!(
                            "it sent a position above {}",
                            position::Position::MAX.get()
                        ),
                    })));
                }
                // The stream ended: the server stopped leading, shut down, or the connection broke. Values
                // may have been missed: find the leader, then fire.
                Received::End => {
                    let opened = watching.opened;
                    self.watching = None;
                    self.backoff.lost(opened, Instant::now());
                }
            }
        }
    }
}

impl fmt::Debug for GrpcWaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcWaker")
            .field("store", &self.store)
            .field(
                "endpoints",
                &self
                    .endpoints
                    .iter()
                    .map(|target| &target.uri)
                    .collect::<Vec<_>>(),
            )
            .field("watching", &self.watching.is_some())
            .finish_non_exhaustive()
    }
}

/// Settings of a [`GrpcWaker`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GrpcConfig {
    /// How long connecting to one endpoint and opening the stream may take. Default 5 s.
    pub connect_timeout: interval::Interval,
    /// How often an HTTP/2 ping checks an open connection. Default 10 s.
    pub keepalive_interval: interval::Interval,
    /// How long a ping may go unanswered before the connection counts as lost. Default 20 s.
    pub keepalive_timeout: interval::Interval,
    /// How long no endpoint may serve before [`Waker::changed`](waker::Waker::changed) fails with
    /// [`Unreachable`]. Longer than a sequencer handover: a crashed leader's lease must expire first
    /// (`lease_ttl`, 10 s by default). Default 30 s.
    pub unreachable_after: Duration,
    /// How `https` endpoints are verified, and the client certificate they are shown, if any. Default
    /// [`ClientTls::system_roots`]. Plain `http` endpoints ignore it.
    #[cfg(feature = "wake-grpc-tls")]
    pub tls: ClientTls,
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            connect_timeout: pges_core::interval!(5 s),
            keepalive_interval: pges_core::interval!(10 s),
            keepalive_timeout: pges_core::interval!(20 s),
            unreachable_after: DEFAULT_UNREACHABLE_AFTER,
            #[cfg(feature = "wake-grpc-tls")]
            tls: ClientTls::system_roots(),
        }
    }
}

/// How a [`GrpcWaker`] verifies `https` endpoints (feature `wake-grpc-tls`; rustls with the ring provider):
/// the system's root certificates or one CA, and optionally a client certificate for servers that require
/// one (mutual TLS). The server's certificate must name the endpoint's host.
///
/// ```
/// # fn example(ca: &[u8], cert: &[u8], key: &[u8]) -> Result<(), pges_subscribe::waker::grpc::TlsError> {
/// use pges_subscribe::waker::grpc;
///
/// let mut config = grpc::GrpcConfig::default();
/// config.tls = grpc::ClientTls::ca(ca)?.identity(cert, key)?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "wake-grpc-tls")]
#[derive(Clone)]
pub struct ClientTls {
    config: tonic::transport::ClientTlsConfig,
}

/// The address of a sequencer's gRPC watch: an `http://host:port` URI, or `https://host:port` with the
/// `wake-grpc-tls` feature, parsed from text with [`str::parse`].
///
/// ```
/// use pges_subscribe::waker::grpc;
///
/// let parsed: grpc::Endpoint = "http://sequencer-0:50051".parse()?;
///
/// assert_eq!(parsed.to_string(), "http://sequencer-0:50051/");
/// assert!("ftp://sequencer-0:50051".parse::<grpc::Endpoint>().is_err());
/// # Ok::<(), grpc::EndpointError>(())
/// ```
#[derive(Debug, Clone)]
pub struct Endpoint(tonic::transport::Endpoint);

impl FromStr for Endpoint {
    type Err = EndpointError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let endpoint = match tonic::transport::Endpoint::from_shared(text.to_owned()) {
            Ok(endpoint) => endpoint,
            Err(_) => {
                return Err(EndpointError::Invalid {
                    endpoint: text.to_owned(),
                });
            }
        };
        let scheme = endpoint.uri().scheme_str();
        let supported = scheme == Some("http") || (TLS && scheme == Some("https"));
        if !supported || endpoint.uri().host().is_none() {
            return Err(EndpointError::UnsupportedScheme {
                endpoint: text.to_owned(),
            });
        }

        Ok(Self(endpoint))
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.uri().fmt(f)
    }
}

/// An [`Endpoint`] could not be parsed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EndpointError {
    /// The endpoint is not a valid URI.
    #[error("{endpoint:?} is not a valid endpoint URI")]
    Invalid {
        /// The endpoint as given.
        endpoint: String,
    },
    /// The endpoint's scheme is not `http`, or `https` with the `wake-grpc-tls` feature.
    #[error("{endpoint:?}: the scheme must be http, or https with the wake-grpc-tls feature")]
    UnsupportedScheme {
        /// The endpoint as given.
        endpoint: String,
    },
}

/// No endpoint of a [`GrpcWaker`] served the store's watch for [`GrpcConfig::unreachable_after`] or longer.
/// [`Waker::changed`](waker::Waker::changed) fails with it inside
/// [`WakeError::Other`](waker::WakeError::Other).
#[derive(Debug, thiserror::Error)]
#[error(
    "no gRPC watch endpoint served store {} for {unreachable:?}; the last error: {last}",
    store.get()
)]
pub struct Unreachable {
    store: store::StoreId,
    unreachable: Duration,
    last: String,
}

impl Unreachable {
    /// How long no endpoint has served.
    pub fn unreachable(&self) -> Duration {
        self.unreachable
    }
}

/// An endpoint of a [`GrpcWaker`] answered in a way that retrying does not fix: it is not a pges watch, it
/// refuses this client, or it sent a value no sequencer sends. [`Waker::changed`](waker::Waker::changed)
/// fails with it inside [`WakeError::Other`](waker::WakeError::Other) at once, instead of retrying silently
/// until [`GrpcConfig::unreachable_after`].
///
/// A refusal fails the call only when no endpoint of the round served: the other endpoints are tried first,
/// and a refusal that another endpoint makes up for is only logged (`tracing`, at warn). A value no sequencer
/// sends fails the call that received it. Either way the next call tries again after the backoff, so a
/// subscription shows `Recovering` with this error and reads the log on its retry interval until the
/// endpoint is fixed.
#[derive(Debug, thiserror::Error)]
#[error(
    "the gRPC watch endpoint {endpoint} cannot serve store {}: {reason}",
    store.get()
)]
pub struct Rejected {
    store: store::StoreId,
    endpoint: String,
    rejection: Rejection,
    reason: String,
}

impl Rejected {
    /// What the endpoint did.
    pub fn rejection(&self) -> Rejection {
        self.rejection
    }

    /// The endpoint, as a URI.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

/// How an endpoint refused a [`GrpcWaker`] ([`Rejected`]). Other failures (`UNAVAILABLE`, timeouts,
/// `RESOURCE_EXHAUSTED`, broken connections) are retried until [`GrpcConfig::unreachable_after`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Rejection {
    /// `UNIMPLEMENTED`: the server does not serve `pges.watch.v1.Watch`, for example another service on
    /// that port.
    Unimplemented,
    /// `INVALID_ARGUMENT`.
    InvalidArgument,
    /// `PERMISSION_DENIED`.
    PermissionDenied,
    /// `UNAUTHENTICATED`.
    Unauthenticated,
    /// `FAILED_PRECONDITION`, or an endpoint whose TLS could not be set up locally (for example no system
    /// root certificates).
    FailedPrecondition,
    /// The TLS handshake failed for a reason in the certificates: the server's is not trusted, has expired
    /// or does not name the host, or the server refused the client's. A server that requires a client
    /// certificate the client lacks may instead just close the connection, which is retried.
    Tls,
    /// The server sent a position above [`position::Position::MAX`], which no sequencer sends.
    Protocol,
}

/// The default [`GrpcConfig::unreachable_after`]: three times the default `lease_ttl` of 10 s, so a sequencer
/// handover after a crash does not count as unreachable.
const DEFAULT_UNREACHABLE_AFTER: Duration = Duration::from_secs(30);

/// Whether `https` endpoints are supported.
const TLS: bool = cfg!(feature = "wake-grpc-tls");

/// An open stream.
struct Watching {
    stream: tonic::codec::Streaming<v1::WatchResponse>,
    opened: Instant,
    first: First,
}

/// What a stream delivered: a value (`None` if it holds a position no sequencer sends), or its end.
enum Received {
    Value(Option<seen::Term>),
    End,
}

/// Whether a stream's first value has arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum First {
    Awaited,
    Received,
}

/// Whether the next call resolves at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recheck {
    Due,
    NotDue,
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn message(
        fence: u64,
        store: u64,
        categories: &[(i32, u64)],
        lsn: Option<u64>,
    ) -> v1::WatchResponse {
        v1::WatchResponse {
            fence,
            store,
            categories: categories
                .iter()
                .map(|(id, at)| v1::CategoryPosition {
                    category_id: *id,
                    position: *at,
                })
                .collect(),
            lsn,
        }
    }

    pub(super) fn at(n: u64) -> position::Position {
        position::Position::new(n).unwrap()
    }

    #[test]
    fn endpoints_must_be_http_uris() {
        let store = store::StoreId::new(1);

        let parse = |text: &str| text.parse::<Endpoint>();

        let waker = GrpcWaker::new(
            store,
            pges_core::non_empty![
                parse("http://localhost:50051").unwrap(),
                parse("http://10.0.0.2:50051").unwrap()
            ],
        );
        assert_eq!(waker.endpoints.len(), 2);
        assert_eq!(
            parse("https://localhost:50051").is_ok(),
            cfg!(feature = "wake-grpc-tls")
        );
        assert!(matches!(
            parse("ftp://localhost:50051"),
            Err(EndpointError::UnsupportedScheme { .. })
        ));
        assert!(matches!(
            parse("localhost:50051"),
            Err(EndpointError::UnsupportedScheme { .. } | EndpointError::Invalid { .. })
        ));
        assert!(matches!(
            parse("http://exa mple:1"),
            Err(EndpointError::Invalid { .. })
        ));
    }

    /// Endpoints that accept connections and never answer, so each attempt lasts the whole connect timeout.
    async fn silent_endpoints(
        count: usize,
    ) -> (non_empty::NonEmpty<Endpoint>, tokio::task::JoinSet<()>) {
        let mut endpoints = Vec::new();
        let mut servers = tokio::task::JoinSet::new();
        for _ in 0..count {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            endpoints.push(format!("http://{address}").parse::<Endpoint>().unwrap());
            servers.spawn(async move {
                let mut held = Vec::new();
                while let Ok((socket, _)) = listener.accept().await {
                    held.push(socket);
                }
            });
        }
        (non_empty::NonEmpty::try_from(endpoints).unwrap(), servers)
    }

    /// A subscriber that drops every call before an attempt can time out (to renew its lease, say) still
    /// learns that no endpoint serves.
    #[tokio::test]
    async fn slow_endpoints_are_reported_even_when_every_call_is_dropped() {
        let (endpoints, _servers) = silent_endpoints(2).await;
        let config = GrpcConfig {
            connect_timeout: pges_core::interval!(400 ms),
            unreachable_after: Duration::from_millis(300),
            ..GrpcConfig::default()
        };
        let mut waker = GrpcWaker::with_config(store::StoreId::new(1), endpoints, config);
        let known = high_water::HighWater::default();

        for _ in 0..10 {
            let call = waker::Waker::changed(&mut waker, &known);
            match tokio::time::timeout(Duration::from_millis(200), call).await {
                Err(_) => continue,
                Ok(Ok(high)) => panic!("woken without a stream: {high:?}"),
                Ok(Err(waker::WakeError::Other(error))) => {
                    let unreachable = error.downcast_ref::<Unreachable>().unwrap();
                    assert!(unreachable.unreachable() >= Duration::from_millis(300));
                    assert!(
                        unreachable.to_string().contains("interrupted"),
                        "{unreachable}"
                    );
                    return;
                }
                Ok(Err(error)) => panic!("not an Unreachable error: {error:?}"),
            }
        }
        panic!("the waker never reported the endpoints unreachable");
    }

    /// What a fake watch server does with every `Watch` call.
    #[derive(Clone)]
    enum Behaviour {
        Refuse(tonic::Code),
        Send(Vec<v1::WatchResponse>),
    }

    struct FakeWatch(Behaviour);

    #[tonic::async_trait]
    impl v1::watch_server::Watch for FakeWatch {
        type WatchStream =
            futures_util::stream::BoxStream<'static, Result<v1::WatchResponse, tonic::Status>>;

        async fn watch(
            &self,
            _request: tonic::Request<v1::WatchRequest>,
        ) -> Result<tonic::Response<Self::WatchStream>, tonic::Status> {
            use futures_util::StreamExt as _;

            match &self.0 {
                Behaviour::Refuse(code) => Err(tonic::Status::new(*code, "the fake refuses")),
                Behaviour::Send(messages) => Ok(tonic::Response::new(
                    futures_util::stream::iter(messages.clone().into_iter().map(Ok))
                        .chain(futures_util::stream::pending())
                        .boxed(),
                )),
            }
        }

        async fn status(
            &self,
            _request: tonic::Request<v1::StatusRequest>,
        ) -> Result<tonic::Response<v1::StatusResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("the fake has no status"))
        }
    }

    /// A fake watch server on a local port, until the returned task is dropped.
    async fn fake(behaviour: Behaviour) -> (Endpoint, tokio::task::JoinSet<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let incoming = tonic::transport::server::TcpIncoming::from(listener);
        let mut server = tokio::task::JoinSet::new();
        server.spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(v1::watch_server::WatchServer::new(FakeWatch(behaviour)))
                .serve_with_incoming(incoming)
                .await;
        });
        (endpoint, server)
    }

    /// The call's result within `wait`, or `None` if it was still waiting.
    async fn within(
        waker: &mut GrpcWaker,
        wait: Duration,
    ) -> Option<Result<high_water::HighWater, waker::WakeError>> {
        let known = high_water::HighWater::default();
        tokio::time::timeout(wait, waker::Waker::changed(waker, &known))
            .await
            .ok()
    }

    fn rejection(result: Option<Result<high_water::HighWater, waker::WakeError>>) -> Rejection {
        match result {
            Some(Err(waker::WakeError::Other(error))) => {
                error.downcast_ref::<Rejected>().unwrap().rejection()
            }
            other => panic!("not a Rejected error: {other:?}"),
        }
    }

    /// A server that refuses in a way retrying cannot fix fails the call at once, long before
    /// `unreachable_after`, and again on the next call after the backoff.
    #[tokio::test]
    async fn refusals_retrying_cannot_fix_are_reported_at_once() {
        for (code, expected) in [
            (tonic::Code::Unimplemented, Rejection::Unimplemented),
            (tonic::Code::InvalidArgument, Rejection::InvalidArgument),
            (tonic::Code::PermissionDenied, Rejection::PermissionDenied),
            (tonic::Code::Unauthenticated, Rejection::Unauthenticated),
            (
                tonic::Code::FailedPrecondition,
                Rejection::FailedPrecondition,
            ),
        ] {
            let (endpoint, _server) = fake(Behaviour::Refuse(code)).await;
            let mut waker = GrpcWaker::new(
                store::StoreId::new(1),
                non_empty::NonEmpty::new(endpoint, []),
            );

            let first = within(&mut waker, Duration::from_secs(5)).await;
            assert_eq!(rejection(first), expected, "{code:?}");
            let again = within(&mut waker, Duration::from_secs(5)).await;
            assert_eq!(rejection(again), expected, "{code:?}");
        }
    }

    /// Failures that may pass are retried silently until `unreachable_after`.
    #[tokio::test]
    async fn transient_refusals_are_retried() {
        for code in [
            tonic::Code::Unavailable,
            tonic::Code::ResourceExhausted,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Internal,
        ] {
            let (endpoint, _server) = fake(Behaviour::Refuse(code)).await;
            let config = GrpcConfig {
                unreachable_after: Duration::from_millis(600),
                ..GrpcConfig::default()
            };
            let mut waker = GrpcWaker::with_config(
                store::StoreId::new(1),
                non_empty::NonEmpty::new(endpoint, []),
                config,
            );

            assert!(
                within(&mut waker, Duration::from_millis(300))
                    .await
                    .is_none(),
                "{code:?}"
            );
            let reported = within(&mut waker, Duration::from_secs(5)).await;
            let Some(Err(waker::WakeError::Other(error))) = reported else {
                panic!("{code:?}: not reported: {reported:?}");
            };
            assert!(
                error.downcast_ref::<Unreachable>().is_some(),
                "{code:?}: {error}"
            );
        }
    }

    /// An endpoint that refuses is only logged while another one serves.
    #[tokio::test]
    async fn a_refusal_another_endpoint_makes_up_for_is_not_reported() {
        let (refusing, _refusing) = fake(Behaviour::Refuse(tonic::Code::Unimplemented)).await;
        let (serving, _serving) = fake(Behaviour::Send(vec![message(1, 5, &[], None)])).await;
        let mut waker = GrpcWaker::new(
            store::StoreId::new(1),
            non_empty::NonEmpty::new(refusing, [serving]),
        );

        let woken = within(&mut waker, Duration::from_secs(5)).await;
        assert_eq!(woken.unwrap().unwrap().store(), at(5));
    }

    /// A position no sequencer sends fails the call that received it, and every later stream that sends one
    /// again: no silent reconnect loop.
    #[tokio::test]
    async fn a_position_no_sequencer_sends_is_reported() {
        let garbage = message(1, u64::MAX, &[], None);
        let (endpoint, _server) = fake(Behaviour::Send(vec![garbage])).await;
        let mut waker = GrpcWaker::new(
            store::StoreId::new(1),
            non_empty::NonEmpty::new(endpoint, []),
        );

        for _ in 0..3 {
            let reported = within(&mut waker, Duration::from_secs(10)).await;
            assert_eq!(rejection(reported), Rejection::Protocol);
        }
    }
}

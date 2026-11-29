//! Connecting to the endpoints in turn, one round at a time.

use std::{num::NonZeroUsize, time::Duration};

use tokio::time::Instant;

use pges_watch_proto::v1;

use crate::waker::grpc;

impl grpc::GrpcWaker {
    /// Opens a stream on the first endpoint that serves one, starting with the one that served last. Fails
    /// once every endpoint has failed since the last stream opened: with a [`grpc::Rejected`] if an endpoint
    /// refused in a way retrying does not fix, otherwise with the last failure.
    ///
    /// Every attempt is recorded before it is awaited, and a dropped attempt counts as failed: a round of
    /// slow endpoints ends even when the subscriber drops each call before an attempt completes.
    pub(super) async fn connect(&mut self) -> Result<grpc::Watching, RoundFailed> {
        while let Some(index) = self.rotation.attempt(Instant::now()) {
            let endpoint = &self.endpoints[index].uri;
            self.rotation
                .failed(format!("{endpoint}: the attempt was interrupted"), None);

            // Bounds the HTTP/2 handshake and the response headers too, which the endpoint's own connect
            // timeout does not.
            let attempt =
                tokio::time::timeout(self.config.connect_timeout.get(), self.watch(index)).await;
            let attempt = attempt.unwrap_or_else(|_| {
                Err(Failed {
                    reason: "timed out".to_owned(),
                    rejection: None,
                })
            });
            match attempt {
                Ok(stream) => {
                    self.rotation.served(index);

                    return Ok(grpc::Watching {
                        stream,
                        opened: Instant::now(),
                        first: grpc::First::Awaited,
                    });
                }
                Err(failed) => {
                    let endpoint = &self.endpoints[index].uri;
                    let last = format!("{endpoint}: {}", failed.reason);
                    let rejected = failed.rejection.map(|rejection| {
                        tracing::warn!(
                            // The gRPC waker's module target, not this submodule's: log filters match on it.
                            target: "pges_subscribe::waker::grpc",
                            store = self.store.get(),
                            endpoint,
                            reason = failed.reason,
                            "a gRPC watch endpoint refused the waker"
                        );
                        grpc::Rejected {
                            store: self.store,
                            endpoint: endpoint.clone(),
                            rejection,
                            reason: failed.reason,
                        }
                    });
                    self.rotation.failed(last, rejected);
                }
            }
        }

        Err(self.rotation.end())
    }

    async fn watch(
        &self,
        index: usize,
    ) -> Result<tonic::codec::Streaming<v1::WatchResponse>, Failed> {
        let endpoint = match &self.endpoints[index].endpoint {
            Ok(endpoint) => endpoint,
            Err(reason) => {
                return Err(Failed {
                    reason: reason.clone(),
                    rejection: Some(grpc::Rejection::FailedPrecondition),
                });
            }
        };
        let channel = endpoint.connect().await.map_err(|error| Failed {
            reason: chain(&error),
            rejection: grpc::tls::tls_rejection(&error),
        })?;
        let mut client = v1::watch_client::WatchClient::new(channel);
        let response = client
            .watch(v1::WatchRequest {
                store_id: self.store.get(),
            })
            .await
            .map_err(|status| Failed {
                reason: chain(&status),
                rejection: grpc::Rejection::of(&status),
            })?;

        Ok(response.into_inner())
    }
}

impl grpc::Endpoint {
    pub(super) fn configured(self, config: &grpc::GrpcConfig) -> Target {
        let uri = self.0.uri().to_string();
        let endpoint = self
            .0
            .connect_timeout(config.connect_timeout.get())
            .http2_keep_alive_interval(config.keepalive_interval.get())
            .keep_alive_timeout(config.keepalive_timeout.get())
            .keep_alive_while_idle(true)
            .tcp_nodelay(true);
        // The handshake gets the attempt's whole connect timeout, which bounds the attempt anyway.
        #[cfg(feature = "wake-grpc-tls")]
        let endpoint = match endpoint.uri().scheme_str() {
            Some("https") => endpoint
                .tls_config(
                    config
                        .tls
                        .config
                        .clone()
                        .timeout(config.connect_timeout.get()),
                )
                .map_err(|error| format!("TLS cannot be set up: {}", chain(&error))),
            _ => Ok(endpoint),
        };
        #[cfg(not(feature = "wake-grpc-tls"))]
        let endpoint = Ok(endpoint);

        Target { uri, endpoint }
    }
}

impl grpc::Rejection {
    /// The rejection a gRPC status means, if retrying does not fix it.
    pub(super) fn of(status: &tonic::Status) -> Option<Self> {
        match status.code() {
            tonic::Code::Unimplemented => Some(Self::Unimplemented),
            tonic::Code::InvalidArgument => Some(Self::InvalidArgument),
            tonic::Code::PermissionDenied => Some(Self::PermissionDenied),
            tonic::Code::Unauthenticated => Some(Self::Unauthenticated),
            tonic::Code::FailedPrecondition => Some(Self::FailedPrecondition),
            _ => grpc::tls::tls_rejection(status),
        }
    }
}

/// An endpoint, ready to connect, or why it cannot be.
pub(super) struct Target {
    pub(super) uri: String,
    pub(super) endpoint: Result<tonic::transport::Endpoint, String>,
}

/// An error with its sources, `: `-separated: tonic's transport errors say little on their own.
pub(super) fn chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.ends_with(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }

    text
}

/// Which endpoint the waker tries next, and what the attempts since the last stream opened came to.
///
/// A round tries each endpoint once, starting with the one that served last. Every attempt counts as failed
/// from the moment it starts, so a round ends even when each attempt is cut short.
#[derive(Debug)]
pub(super) struct Rotation {
    endpoints: NonZeroUsize,
    next: usize,
    round: Round,
    /// When the first attempt since the last stream opened started.
    unreachable_since: Option<Instant>,
}

impl Rotation {
    pub(super) fn new(endpoints: NonZeroUsize) -> Self {
        Self {
            endpoints,
            next: 0,
            round: Round::default(),
            unreachable_since: None,
        }
    }

    /// The endpoint to try next, counted as a failed attempt until [`Rotation::served`]; `None` once every
    /// endpoint has failed in this round.
    pub(super) fn attempt(&mut self, now: Instant) -> Option<usize> {
        if self.round.attempts >= self.endpoints.get() {
            return None;
        }

        let index = self.next % self.endpoints;
        self.next = index + 1;
        self.round.attempts += 1;
        self.unreachable_since.get_or_insert(now);

        Some(index)
    }

    /// Records why the current attempt failed; `rejected` if retrying does not fix it.
    pub(super) fn failed(&mut self, last: String, rejected: Option<grpc::Rejected>) {
        self.round.last = last;
        if rejected.is_some() {
            self.round.rejected = rejected;
        }
    }

    /// The endpoint at `index` opened a stream: the next round starts with it.
    pub(super) fn served(&mut self, index: usize) {
        self.next = index;
        self.round = Round::default();
        self.unreachable_since = None;
    }

    /// Ends a round in which every endpoint failed: with the last refusal retrying does not fix, if any,
    /// otherwise with the last failure.
    pub(super) fn end(&mut self) -> RoundFailed {
        let round = std::mem::take(&mut self.round);

        match round.rejected {
            Some(rejected) => RoundFailed::Rejected(rejected),
            None => RoundFailed::Unreachable(round.last),
        }
    }

    /// How long no endpoint has served, as of `now`.
    pub(super) fn unreachable_for(&mut self, now: Instant) -> Duration {
        let since = *self.unreachable_since.get_or_insert(now);

        now.saturating_duration_since(since)
    }

    /// The endpoint tried last, or serving now.
    pub(super) fn current(&self) -> usize {
        self.next % self.endpoints
    }
}

/// The attempts since the last stream opened.
#[derive(Debug, Default)]
struct Round {
    attempts: usize,
    last: String,
    /// The last refusal that retrying does not fix.
    rejected: Option<grpc::Rejected>,
}

/// Why a round ended without a stream.
pub(super) enum RoundFailed {
    /// An endpoint refused in a way retrying does not fix.
    Rejected(grpc::Rejected),
    /// Every endpoint failed for reasons that may pass; the last one.
    Unreachable(String),
}

/// One attempt's failure.
struct Failed {
    reason: String,
    rejection: Option<grpc::Rejection>,
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use pges_core::store;

    use super::*;

    /// A TLS handshake the server never answers ends with the configured connect timeout, not a fixed one.
    #[cfg(feature = "wake-grpc-tls")]
    #[tokio::test]
    async fn a_stalled_tls_handshake_ends_with_the_connect_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let holding = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let pki = pges_testing::tls::Pki::generate().unwrap();
        let config = grpc::GrpcConfig {
            connect_timeout: pges_core::interval!(1 s),
            tls: grpc::ClientTls::ca(&pki.ca).unwrap(),
            ..grpc::GrpcConfig::default()
        };
        let endpoint: grpc::Endpoint = format!("https://localhost:{port}").parse().unwrap();
        let target = endpoint.configured(&config).endpoint.unwrap();

        let started = Instant::now();
        let connected = target.connect().await;

        assert!(connected.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        holding.abort();
    }

    fn rejected(endpoint: usize) -> grpc::Rejected {
        grpc::Rejected {
            store: store::StoreId::new(1),
            endpoint: endpoint.to_string(),
            rejection: grpc::Rejection::Unimplemented,
            reason: "refused".to_owned(),
        }
    }

    /// One round: the attempt that serves (`None` if none does), and which failed attempts were refusals
    /// retrying does not fix.
    type Planned = (Option<usize>, Vec<bool>);

    /// A number of endpoints, and the rounds to run against them.
    fn rounds() -> impl Strategy<Value = (usize, Vec<Planned>)> {
        (1_usize..5).prop_flat_map(|endpoints| {
            let round = (
                prop::option::of(0..endpoints),
                prop::collection::vec(any::<bool>(), endpoints),
            );
            (Just(endpoints), prop::collection::vec(round, 1..8))
        })
    }

    proptest! {
        /// Each round tries every endpoint once, starting with the one that served last, and ends with the
        /// last refusal retrying does not fix, or else the last failure.
        #[test]
        fn each_round_tries_every_endpoint_once_from_the_last_that_served(
            (endpoints, rounds) in rounds()
        ) {
            let count = NonZeroUsize::new(endpoints).unwrap();
            let mut rotation = Rotation::new(count);
            let mut start = 0;
            let now = Instant::now();

            for (serves, refusals) in rounds {
                prop_assert_eq!(rotation.current(), start);
                let mut tried = Vec::new();
                let mut last_refusal = None;
                let mut served = None;
                while let Some(index) = rotation.attempt(now) {
                    tried.push(index);
                    if serves == Some(tried.len() - 1) {
                        rotation.served(index);
                        served = Some(index);
                        break;
                    }
                    let refused = refusals[tried.len() - 1];
                    if refused {
                        last_refusal = Some(index);
                    }
                    rotation.failed(index.to_string(), refused.then(|| rejected(index)));
                }

                let expected: Vec<usize> = (0..tried.len()).map(|i| (start + i) % endpoints).collect();
                prop_assert_eq!(&tried, &expected);
                match served {
                    Some(index) => {
                        prop_assert_eq!(rotation.current(), index);
                        prop_assert_eq!(rotation.unreachable_for(now), Duration::ZERO);
                        start = index;
                    }
                    None => {
                        prop_assert_eq!(tried.len(), endpoints);
                        prop_assert_eq!(rotation.attempt(now), None);
                        match (rotation.end(), last_refusal) {
                            (RoundFailed::Rejected(rejected), Some(index)) => {
                                prop_assert_eq!(rejected.endpoint(), index.to_string());
                            }
                            (RoundFailed::Unreachable(last), None) => {
                                prop_assert_eq!(last, tried[endpoints - 1].to_string());
                            }
                            (_, refusal) => prop_assert!(false, "wrong end; last refusal {:?}", refusal),
                        }
                    }
                }
            }
        }
    }

    /// Unreachability is measured from the first attempt after a stream, and ends when one opens.
    #[test]
    fn unreachable_counts_from_the_first_failed_attempt() {
        let mut rotation = Rotation::new(NonZeroUsize::new(2).unwrap());
        let start = Instant::now();
        let later = start + Duration::from_secs(3);

        assert_eq!(rotation.attempt(start), Some(0));
        assert_eq!(rotation.attempt(later), Some(1));
        assert_eq!(rotation.attempt(later), None);
        assert!(matches!(rotation.end(), RoundFailed::Unreachable(_)));
        assert_eq!(rotation.unreachable_for(later), Duration::from_secs(3));

        assert_eq!(rotation.attempt(later), Some(0));
        rotation.served(0);
        assert_eq!(rotation.unreachable_for(later), Duration::ZERO);
    }
}

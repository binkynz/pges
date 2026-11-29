//! Connecting to the endpoints in turn, one round at a time.

use tokio::time::Instant;

use pges_watch_proto::v1;

use crate::waker::grpc;

impl grpc::GrpcWaker {
    /// Opens a stream on the first endpoint that serves one, starting with the one that served last. Fails
    /// once every endpoint has failed since the last stream opened: with a [`Rejected`] if an endpoint
    /// refused in a way retrying does not fix, otherwise with the last failure.
    ///
    /// Every attempt is recorded before it is awaited, and a dropped attempt counts as failed: a round of
    /// slow endpoints ends even when the subscriber drops each call before an attempt completes.
    pub(super) async fn connect(&mut self) -> Result<grpc::Watching, RoundFailed> {
        while self.round.failed < self.endpoints.len() {
            let index = self.next_endpoint % self.endpoints.len();
            self.next_endpoint = index + 1;
            self.round.failed += 1;
            self.round.last = format!("{}: the attempt was interrupted", self.endpoints[index].uri);
            self.unreachable_since.get_or_insert_with(Instant::now);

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
                    self.next_endpoint = index;
                    self.round = Round::default();
                    self.unreachable_since = None;

                    return Ok(grpc::Watching {
                        stream,
                        opened: Instant::now(),
                        first: grpc::First::Awaited,
                    });
                }
                Err(failed) => {
                    let endpoint = &self.endpoints[index].uri;
                    self.round.last = format!("{endpoint}: {}", failed.reason);
                    if let Some(rejection) = failed.rejection {
                        tracing::warn!(
                            store = self.store.get(),
                            endpoint,
                            reason = failed.reason,
                            "a gRPC watch endpoint refused the waker"
                        );
                        self.round.rejected = Some(grpc::Rejected {
                            store: self.store,
                            endpoint: endpoint.clone(),
                            rejection,
                            reason: failed.reason,
                        });
                    }
                }
            }
        }

        let round = std::mem::take(&mut self.round);
        Err(match round.rejected {
            Some(rejected) => RoundFailed::Rejected(rejected),
            None => RoundFailed::Unreachable(round.last),
        })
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
        #[cfg(feature = "wake-grpc-tls")]
        let endpoint = match endpoint.uri().scheme_str() {
            Some("https") => endpoint
                .tls_config(config.tls.config.clone())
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

/// The connection attempts since the last stream opened.
#[derive(Debug, Default)]
pub(super) struct Round {
    failed: usize,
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

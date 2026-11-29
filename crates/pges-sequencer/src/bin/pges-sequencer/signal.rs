//! The shutdown signals.

/// The shutdown signals: SIGINT and, on Unix, SIGTERM. Listening replaces a signal's default action, which
/// ends the process, for the rest of the run, so a signal that arrives once shutdown has begun must be
/// handled too ([`exit_on_next_signal`]).
pub(crate) struct Signals {
    #[cfg(unix)]
    pub(crate) interrupt: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    pub(crate) terminate: Option<tokio::signal::unix::Signal>,
}

/// A shutdown signal that arrived.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Received {
    Sigint,
    #[cfg(unix)]
    Sigterm,
}

impl Signals {
    /// Starts listening. A signal that cannot be listened for keeps its default action, with a warning.
    pub(crate) fn listen() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};

            let listen = |kind: SignalKind, name: &str| match signal(kind) {
                Ok(listener) => Some(listener),
                Err(error) => {
                    tracing::warn!(%error, signal = name, "cannot listen for the signal");
                    None
                }
            };
            Self {
                interrupt: listen(SignalKind::interrupt(), "SIGINT"),
                terminate: listen(SignalKind::terminate(), "SIGTERM"),
            }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }

    /// Waits for the next signal. One that arrived since [`Signals::listen`] and was not yet returned is
    /// returned at once.
    pub(crate) async fn recv(&mut self) -> Received {
        #[cfg(unix)]
        {
            tokio::select! {
                () = next(&mut self.interrupt) => Received::Sigint,
                () = next(&mut self.terminate) => Received::Sigterm,
            }
        }
        #[cfg(not(unix))]
        {
            match tokio::signal::ctrl_c().await {
                Ok(()) => Received::Sigint,
                Err(_) => std::future::pending().await,
            }
        }
    }
}

impl Received {
    /// The status a shell gives a process this signal ended: 128 plus the signal's number.
    fn exit_code(self) -> i32 {
        match self {
            Self::Sigint => 130,
            #[cfg(unix)]
            Self::Sigterm => 143,
        }
    }
}

pub(crate) fn log_shutdown(signal: Received) {
    tracing::info!(
        ?signal,
        "shutting down; a second SIGINT or SIGTERM exits at once"
    );
}

/// Once shutdown has begun, the next SIGINT or SIGTERM exits the process at once with
/// [`Received::exit_code`]. It does not wait for the batch, the token or the lease release; a statement
/// already sent may still complete on the server, and otherwise a standby takes over once the lease expires.
/// This ends a shutdown that hangs, such as releasing the lease while the database is unreachable.
pub(crate) fn exit_on_next_signal(mut signals: Signals) {
    tokio::spawn(async move {
        let signal = signals.recv().await;
        tracing::error!(
            ?signal,
            "shutdown forced by a second signal; exiting without waiting to release the lease"
        );
        std::process::exit(signal.exit_code());
    });
}

/// Resolves on the listener's next signal, or never without a listener.
#[cfg(unix)]
pub(crate) async fn next(listener: &mut Option<tokio::signal::unix::Signal>) {
    let received = match listener {
        Some(listener) => listener.recv().await,
        None => None,
    };
    if received.is_none() {
        std::future::pending::<()>().await;
    }
}

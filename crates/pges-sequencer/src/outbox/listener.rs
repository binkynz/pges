//! The connection the outbox source listens on, kept or replaced across calls, and the recheck that shows it
//! still answers.

use std::fmt;

use futures_util::future::BoxFuture;
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgListener, PgNotification, PgPoolOptions},
};
use tokio::time::Instant;

use pges_postgres::sql::typed;

use crate::{outbox, source, sql::statement};

/// The listening connection, or the one being made to replace it.
#[derive(Debug, Default)]
pub(super) struct Listening {
    listener: Option<Listener>,
    connecting: Option<Connecting>,
}

/// Whether [`Listening::ensure`] made a new connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Connected {
    Kept,
    /// Commits made while nobody listened notified no one.
    New,
}

impl Listening {
    /// Closes any connection and listens on a new one, made with `pool`'s connect options.
    pub(super) async fn restart(&mut self, pool: &PgPool) -> Result<(), sqlx::Error> {
        if let Some(listener) = self.listener.take() {
            listener.close().await;
        }

        self.connecting = None;
        self.listener = Some(listen(connect_options(pool)).await?);

        Ok(())
    }

    /// Listens on a new connection unless one listens already. Cancel safe: a connection being made is kept
    /// across calls, as the sequencer drops `ready` to renew its lease, perhaps more often than connecting
    /// takes.
    pub(super) async fn ensure(&mut self, pool: &PgPool) -> Result<Connected, sqlx::Error> {
        if self.listener.is_some() {
            return Ok(Connected::Kept);
        }

        let options = connect_options(pool);
        let connecting = self
            .connecting
            .get_or_insert_with(|| Connecting(Box::pin(listen(options))));
        let connected = (&mut connecting.0).await;
        self.connecting = None;
        self.listener = Some(connected?);

        Ok(Connected::New)
    }

    pub(super) fn listener_mut(&mut self) -> Option<&mut Listener> {
        self.listener.as_mut()
    }

    /// Forgets the listening connection: the next [`Listening::ensure`] makes a new one.
    pub(super) fn lost(&mut self) {
        self.listener = None;
    }

    /// Stops listening.
    pub(super) async fn close(&mut self) {
        self.connecting = None;
        if let Some(listener) = self.listener.take() {
            listener.close().await;
        }
    }
}

/// The connection listening on [`outbox::CHANNEL`], with the one-connection pool it came from.
#[derive(Debug)]
pub(super) struct Listener {
    pool: PgPool,
    listener: PgListener,
}

/// What a recheck found.
pub(super) enum Recheck {
    /// No outbox store has a pending commit.
    Empty,
    /// Some outbox store has a pending commit: a notification was lost.
    Pending,
    /// The listening connection failed or did not answer in time.
    ListenerLost,
}

impl Listener {
    /// The next notification. `Ok(None)` or an error: the connection is gone.
    pub(super) async fn recv(&mut self) -> Result<Option<PgNotification>, sqlx::Error> {
        self.listener.try_recv().await
    }

    /// A notification already received, without waiting.
    pub(super) fn buffered(&mut self) -> Option<PgNotification> {
        self.listener.next_buffered()
    }

    /// Runs `probe` on this connection, which also shows that it still answers by `answer_by`.
    pub(super) async fn probe(
        &mut self,
        probe: &typed::Rendered<statement::outbox_probe::Query>,
        answer_by: Instant,
    ) -> Recheck {
        let probed = tokio::time::timeout_at(
            answer_by,
            probe
                .bind(statement::outbox_probe::Params {})
                .fetch_optional(&mut self.listener),
        )
        .await;

        match probed {
            Ok(Ok(Some(_))) => Recheck::Pending,
            Ok(Ok(None)) => Recheck::Empty,
            // A real problem with the queues shows again in the drain that follows a new listener.
            Ok(Err(error)) => {
                tracing::debug!(
                    error = &error as &dyn std::error::Error,
                    "the outbox source's recheck failed"
                );
                Recheck::ListenerLost
            }
            Err(_) => {
                tracing::debug!(
                    "the outbox source's listening connection did not answer its recheck"
                );
                Recheck::ListenerLost
            }
        }
    }

    /// Closes the connection, waiting at most [`source::CLOSE_TIMEOUT`].
    async fn close(self) {
        let Self { pool, listener } = self;
        let closing = pool.close();
        // Dropping the listener runs `UNLISTEN *` and hands the connection back to the closed pool, which
        // closes it.
        drop(listener);
        let _ = tokio::time::timeout(source::CLOSE_TIMEOUT, closing).await;
    }
}

/// A connection being made by [`listen`], in flight while [`source::Source::ready`] is dropped and
/// called again.
struct Connecting(BoxFuture<'static, Result<Listener, sqlx::Error>>);

impl fmt::Debug for Connecting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Connecting")
    }
}

fn connect_options(pool: &PgPool) -> PgConnectOptions {
    (*pool.connect_options()).clone()
}

/// Opens a connection with `options` and listens on [`outbox::CHANNEL`].
async fn listen(options: PgConnectOptions) -> Result<Listener, sqlx::Error> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .min_connections(0)
        .max_lifetime(None)
        .idle_timeout(None)
        .connect_lazy_with(options);
    let mut listener = PgListener::connect_with(&pool).await?;
    listener.eager_reconnect(false);
    listener.listen(outbox::CHANNEL).await?;

    Ok(Listener { pool, listener })
}

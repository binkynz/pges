//! The outbox source: commits queued in each outbox store's `pending` table.

use std::num::NonZeroUsize;

use sqlx::{PgConnection, PgPool, postgres::PgNotification};
use tokio::time::Instant;

use pges_core::interval;

use crate::{source, source_kind};

mod listener;
mod store;
mod wake;

/// The channel outbox stores notify on: `pges__outbox`, shared by all outbox stores of a database.
///
/// A transaction that queued commits in a store's `pending` table notifies once per store when it commits,
/// however many commits it queued there. The payload is the store's schema name. An append that queued
/// nothing does not notify.
///
/// [`OutboxSource`] listens on it. Listen on it yourself to observe outbox commits as the source sees them.
pub const CHANNEL: &str = "pges__outbox";

/// Sequences the stores created with the outbox option (`pges.stores.outbox`).
///
/// Appends to such a store also insert a row into its `pending` table, numbered by an uncached sequence at
/// the end of the append, so if one append saw another's commit, its number is higher. The source drains
/// `pending` inside the sequencer's batch transaction (`DELETE … RETURNING`, then sorted by number), so the
/// rows disappear exactly when their log rows commit, and a rolled-back batch leaves them in place. It needs
/// no token and no replication; its costs are an extra insert and delete per commit, vacuum churn on
/// `pending`, and a notification per committing transaction.
///
/// # Wake-ups
///
/// The source does not poll. A trigger on `pending` sends a notification on the channel [`CHANNEL`]
/// when an append commits, and the source listens on a connection of its own, opened with the pool's
/// connect options; it does not hold one of the pool's connections. On a notification it drains until a
/// drain returns less than its budget, then waits for the next one. It listens before its first drain after
/// opening, and after it lost the listening connection it listens again and drains at once, so no commit
/// falls between a drain and the notifications. While the sequencer stands by, nothing listens.
///
/// [`OutboxConfig::recheck_interval`] is a fallback, not the live path: after that long without a
/// notification the source checks the queues with one small query, in case a notification was lost. The
/// query runs on the listening connection, so one that died silently (no reset reached the source, as when
/// a firewall drops an idle connection) is found and replaced: if the query fails or takes longer than the
/// recheck interval (at least a second), the source listens again and drains.
///
/// A notification from a store the source does not know yet reads the list of outbox stores again; the
/// list is also read every [`OutboxConfig::store_refresh`].
///
/// `LISTEN` needs a session of its own, so the pool's connect options must not point at a pooler in
/// transaction mode.
///
/// # Cost at high write rates
///
/// PostgreSQL serialises the commits of transactions that sent a notification: each takes a lock shared by
/// the whole server at commit and holds it until the commit is done, WAL flush included. Appends to outbox
/// stores therefore commit one at a time, which caps their rate well below what the server sustains
/// otherwise. At high write rates use the logical source (`logical::LogicalSource`, the default, with the
/// `source-logical` feature), which adds nothing to the appends' commits.
///
/// A database should be sequenced by one kind of source. Stores without the outbox option are not drained
/// by this source.
#[derive(Debug)]
pub struct OutboxSource {
    pool: PgPool,
    config: OutboxConfig,
    stores: store::Stores,
    schedule: wake::Schedule,
    listening: listener::Listening,
}

impl OutboxSource {
    /// An outbox source reading through `pool`. It listens for wake-ups on a connection of its own, made
    /// with the pool's connect options.
    pub fn new(pool: PgPool, config: OutboxConfig) -> Self {
        Self {
            pool,
            config,
            stores: store::Stores::new(),
            schedule: wake::Schedule::new(),
            listening: listener::Listening::default(),
        }
    }

    async fn refresh_stores(&mut self) -> Result<(), source::SourceError> {
        if self.stores.refresh(&self.pool).await? == store::Refreshed::NewStore {
            self.schedule.missed();
        }

        Ok(())
    }

    /// Probes the queue heads through the listening connection, which also shows that it still answers.
    async fn recheck(&mut self) -> listener::Recheck {
        let Some(connection) = self.listening.listener_mut() else {
            return listener::Recheck::ListenerLost;
        };
        let answer_by = self
            .schedule
            .answer_by(self.config.recheck_interval.get(), Instant::now());

        let recheck = connection.probe(self.stores.probe(), answer_by).await;
        self.schedule.answered();
        recheck
    }

    /// Records a notification. Its payload names the store; an unknown one reads the store list again.
    fn notified(&mut self, notification: &PgNotification) {
        self.schedule.missed();
        if !self.stores.knows(notification.payload()) {
            self.stores.refresh_soon();
        }
    }
}

impl source::Source for OutboxSource {
    fn kind(&self) -> source::SourceKind {
        source_kind!("outbox")
    }

    async fn open(&mut self, _token: Option<&[u8]>) -> Result<(), source::SourceError> {
        self.schedule = wake::Schedule::new();

        // Before the first drain: a commit after this point is notified, one before it is drained.
        self.listening.restart(&self.pool).await?;
        self.refresh_stores().await
    }

    async fn ready(&mut self) -> Result<(), source::SourceError> {
        // Cancel safety: each await's outcome is stored before the next await, and repeating one is harmless.
        loop {
            if self.listening.ensure(&self.pool).await? == listener::Connected::New {
                self.schedule.missed();
            }
            if self.stores.refresh_due(self.config.store_refresh.get()) {
                self.refresh_stores().await?;
            }
            if self.schedule.drain_now() {
                return Ok(());
            }

            let now = Instant::now();
            let recheck_at = self
                .schedule
                .recheck_at(self.config.recheck_interval.get(), now);
            let refresh_at = self.stores.refresh_at(self.config.store_refresh.get(), now);
            let Some(connection) = self.listening.listener_mut() else {
                continue;
            };

            let woke = tokio::select! {
                received = connection.recv() => Woke::Received(received),
                () = tokio::time::sleep_until(recheck_at.min(refresh_at)) => Woke::Timer,
            };
            match woke {
                Woke::Received(Ok(Some(notification))) => {
                    let mut notifications = vec![notification];
                    notifications.extend(std::iter::from_fn(|| connection.buffered()));
                    for notification in &notifications {
                        self.notified(notification);
                    }
                }
                // The connection is gone (`None`), or broken in a way the listener does not recognise as
                // lost. Either way notifications may have been missed: listen on a new one, then drain.
                Woke::Received(Ok(None) | Err(_)) => {
                    tracing::debug!("the outbox source lost its listening connection");
                    self.listening.lost();
                }
                Woke::Timer if self.schedule.recheck_due(Instant::now()) => {
                    match self.recheck().await {
                        listener::Recheck::Empty => {}
                        listener::Recheck::Pending => self.schedule.missed(),
                        // A connection that died silently (no reset reaches us) delivers nothing, and only
                        // a query on it shows that. The next turn listens again and drains.
                        listener::Recheck::ListenerLost => self.listening.lost(),
                    }
                    self.schedule.rechecked();
                }
                // The store list is due; it is read at the top of the loop.
                Woke::Timer => {}
            }
        }
    }

    async fn next(
        &mut self,
        tx: &mut PgConnection,
        limit: NonZeroUsize,
    ) -> Result<source::SourceBatch, source::SourceError> {
        let (commits, backlog) = self.stores.drain(tx, limit).await?;
        self.schedule.drained(backlog);

        Ok(source::SourceBatch::new(commits, Vec::new()))
    }

    async fn ack(&mut self, _token: &[u8]) -> Result<(), source::SourceError> {
        Ok(())
    }

    /// Stops listening, so a standby holds no connection and buffers no notifications.
    async fn close(&mut self) {
        self.listening.close().await;
    }
}

/// How the [`OutboxSource`] waits for work.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutboxConfig {
    /// A fallback for lost notifications, not the live path: after this long without one, the source checks
    /// the queues with one small query on its listening connection. It bounds how long a commit whose
    /// notification was lost waits, and how soon a listening connection that died silently is replaced.
    /// Default 1 s.
    pub recheck_interval: interval::Interval,
    /// How often the list of outbox stores is read again. A notification from a store the source does not
    /// know reads it at once. Default 10 s.
    pub store_refresh: interval::Interval,
}

impl Default for OutboxConfig {
    fn default() -> Self {
        Self {
            recheck_interval: interval!(1 s),
            store_refresh: interval!(10 s),
        }
    }
}

enum Woke {
    Received(Result<Option<PgNotification>, sqlx::Error>),
    Timer,
}

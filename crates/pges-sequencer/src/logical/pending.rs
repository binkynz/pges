//! Decoded transactions waiting to be handed out, and the gate that holds each back until it is visible on
//! the primary.

use std::{collections::VecDeque, num::NonZeroUsize, time::Duration};

use sqlx::PgPool;
use tokio::time::Instant;

use pges_core::lsn;
use pges_postgres::sql::typed::Query as _;
use pges_replication::pgoutput;

use crate::{source, sql::statement};

use super::decoder;

/// The first pause between checks that a decoded transaction is visible: most writers finish their
/// synchronous-commit wait within a millisecond or two.
pub(super) const VISIBILITY_POLL_MIN: Duration = Duration::from_millis(1);
/// The longest pause between those checks, so a slow standby adds at most this much latency once it answers.
pub(super) const VISIBILITY_POLL_MAX: Duration = Duration::from_millis(50);
/// How often a wait for a decoded transaction to become visible logs a warning.
const VISIBILITY_WARN_EVERY: Duration = Duration::from_secs(10);

/// Whole transactions in WAL order. Only a prefix known to be visible is handed out.
#[derive(Debug, Default)]
pub(super) struct Pending {
    buffer: VecDeque<decoder::Transaction>,
    /// The commits in `buffer`.
    commits: usize,
    /// How many transactions at the front of `buffer` are visible on the primary.
    visible: usize,
    /// When the wait for the front transaction to become visible began, and when it last warned.
    invisible: Option<Invisible>,
}

/// What [`Pending::take`] handed out.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Taken {
    pub(super) commits: Vec<source::CommitRef>,
    /// The newest end LSN among the transactions taken.
    pub(super) end: Option<lsn::Lsn>,
}

/// A wait for the front transaction of the buffer to become visible.
#[derive(Debug)]
struct Invisible {
    xid: pgoutput::TransactionId,
    since: Instant,
    warned: Instant,
}

impl Pending {
    pub(super) fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// How many commits are buffered.
    pub(super) fn commits(&self) -> usize {
        self.commits
    }

    pub(super) fn push(&mut self, transaction: decoder::Transaction) {
        self.commits += transaction.commits.len();
        self.buffer.push_back(transaction);
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    /// Whether the front transaction is known to be visible, so [`Pending::take`] hands something out.
    pub(super) fn has_visible(&self) -> bool {
        self.visible > 0
    }

    /// The transaction ids not yet known to be visible, in buffer order.
    pub(super) fn unknown_xids(&self) -> Vec<i64> {
        self.buffer
            .iter()
            .skip(self.visible)
            .map(|transaction| i64::from(transaction.xid.0))
            .collect()
    }

    /// Marks visible the transactions after the visible prefix up to the first one still `running`. A
    /// transaction is never handed out before one that precedes it in the WAL.
    pub(super) fn mark_visible(&mut self, running: &[i64]) {
        let newly = self
            .buffer
            .iter()
            .skip(self.visible)
            .take_while(|transaction| !running.contains(&i64::from(transaction.xid.0)))
            .count();
        self.visible += newly;
    }

    /// Ends the wait for the front transaction.
    pub(super) fn waited(&mut self) {
        self.invisible = None;
    }

    /// Logs the wait for the front transaction: when it starts, and every [`VISIBILITY_WARN_EVERY`].
    pub(super) fn note_invisible(&mut self, now: Instant) {
        let Some(front) = self.buffer.front() else {
            return;
        };
        match &mut self.invisible {
            Some(invisible) if invisible.xid == front.xid => {
                if now.saturating_duration_since(invisible.warned) >= VISIBILITY_WARN_EVERY {
                    invisible.warned = now;
                    tracing::warn!(
                        xid = front.xid.0,
                        waited = ?now.saturating_duration_since(invisible.since),
                        "a decoded transaction is still not visible on the primary; its writer may wait for a synchronous standby"
                    );
                }
            }
            _ => {
                tracing::debug!(
                    xid = front.xid.0,
                    "waiting for a decoded transaction to become visible on the primary"
                );
                self.invisible = Some(Invisible {
                    xid: front.xid,
                    since: now,
                    warned: now,
                });
            }
        }
    }

    /// Hands out visible transactions from the front, whole, until the next would pass `limit` commits. While
    /// no commit is taken yet, a transaction is taken even if it alone passes `limit`.
    pub(super) fn take(&mut self, limit: NonZeroUsize) -> Taken {
        let mut taken = Taken::default();
        while self.visible > 0
            && let Some(front) = self.buffer.front()
        {
            if !taken.commits.is_empty() && taken.commits.len() + front.commits.len() > limit.get()
            {
                break;
            }
            let Some(transaction) = self.buffer.pop_front() else {
                break;
            };
            self.visible -= 1;
            self.commits -= transaction.commits.len();
            taken.commits.extend(transaction.commits);
            taken.end = taken.end.max(Some(transaction.end));
        }

        taken
    }
}

/// The transactions among `xids` that are still running on the primary.
pub(super) async fn running(pool: &PgPool, xids: &[i64]) -> Result<Vec<i64>, source::SourceError> {
    let running = statement::logical_running::Query::fixed()
        .bind(statement::logical_running::Params { xids })
        .fetch_one(pool)
        .await?
        .running
        .unwrap_or_default();

    Ok(running)
}

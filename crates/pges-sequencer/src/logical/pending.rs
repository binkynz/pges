//! Decoded transactions waiting to be handed out, and the gate that holds each back until it is visible on
//! the primary.

use std::{collections::VecDeque, num::NonZeroUsize, time::Duration};

use sqlx::PgPool;
use tokio::time::Instant;

use pges_core::lsn;
use pges_postgres::sql::typed::Query as _;
use pges_replication::pgoutput;

use crate::{backoff, source, sql::statement};

use super::decoder;

/// The first pause between checks that a decoded transaction is visible: most writers finish their
/// synchronous-commit wait within a millisecond or two.
const VISIBILITY_POLL_MIN: Duration = Duration::from_millis(1);
/// The longest pause between those checks, so a slow standby adds at most this much latency once it answers.
const VISIBILITY_POLL_MAX: Duration = Duration::from_millis(50);
/// The pauses between those checks.
pub(super) const VISIBILITY_POLL: backoff::Doubling =
    backoff::Doubling::new(VISIBILITY_POLL_MIN, VISIBILITY_POLL_MAX);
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
        debug_assert!(
            self.buffer
                .back()
                .is_none_or(|last| last.end <= transaction.end),
            "a transaction decoded out of commit order"
        );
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
            .map(|transaction| i64::from(transaction.xid.get()))
            .collect()
    }

    /// Marks visible the transactions after the visible prefix up to the first one still `running`. A
    /// transaction is never handed out before one that precedes it in the WAL.
    pub(super) fn mark_visible(&mut self, running: &[i64]) {
        let newly = self
            .buffer
            .iter()
            .skip(self.visible)
            .take_while(|transaction| !running.contains(&i64::from(transaction.xid.get())))
            .count();
        self.visible += newly;
        debug_assert!(self.visible <= self.buffer.len());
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
                        xid = front.xid.get(),
                        waited = ?now.saturating_duration_since(invisible.since),
                        "a decoded transaction is still not visible on the primary; its writer may wait for a synchronous standby"
                    );
                }
            }
            _ => {
                tracing::debug!(
                    xid = front.xid.get(),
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

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use pges_core::{category, commit, store};

    use super::*;

    #[test]
    fn visibility_checks_pause_from_1_ms_doubling_up_to_50_ms() {
        let mut poll = VISIBILITY_POLL;
        let pauses: Vec<_> = std::iter::repeat_with(|| poll.pause()).take(8).collect();

        let ms = Duration::from_millis;
        assert_eq!(
            pauses,
            [ms(1), ms(2), ms(4), ms(8), ms(16), ms(32), ms(50), ms(50)]
        );
    }

    fn commit_ref(n: u64) -> source::CommitRef {
        source::CommitRef::new(
            store::StoreId::new(1),
            commit::CommitId::from_uuid(uuid::Uuid::from_u128(
                0x0190_0000_0000_7000_8000_0000_0000_0000 | u128::from(n),
            ))
            .unwrap(),
            category::CategoryId::new(1),
            commit::EventCount::new(1).unwrap(),
        )
    }

    /// A transaction with xid `xid`, ending at `xid * 100`, holding `commits` commits numbered after
    /// `xid * 1000`.
    fn transaction(xid: u32, commits: usize) -> decoder::Transaction {
        decoder::Transaction {
            xid: pgoutput::TransactionId::new(xid),
            commits: (0..commits)
                .map(|n| commit_ref(u64::from(xid) * 1000 + n as u64))
                .collect(),
            end: lsn::Lsn::new(u64::from(xid) * 100),
        }
    }

    fn limit(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    #[test]
    fn nothing_is_taken_before_it_is_visible() {
        let mut pending = Pending::default();
        pending.push(transaction(1, 2));

        assert_eq!(pending.take(limit(10)), Taken::default());
        assert_eq!(pending.commits(), 2);
        assert_eq!(pending.unknown_xids(), vec![1]);
    }

    #[test]
    fn visibility_stops_at_the_first_running_transaction() {
        let mut pending = Pending::default();
        for xid in 1..=3 {
            pending.push(transaction(xid, 1));
        }

        pending.mark_visible(&[2]);
        assert_eq!(pending.unknown_xids(), vec![2, 3]);
        let taken = pending.take(limit(10));
        assert_eq!(taken.commits, transaction(1, 1).commits);
        assert_eq!(taken.end, Some(lsn::Lsn::new(100)));
        assert!(!pending.has_visible());

        pending.mark_visible(&[]);
        assert_eq!(pending.take(limit(10)).end, Some(lsn::Lsn::new(300)));
        assert!(pending.is_empty());
        assert_eq!(pending.commits(), 0);
    }

    #[test]
    fn a_transaction_is_taken_whole_even_past_the_limit() {
        let mut pending = Pending::default();
        pending.push(transaction(1, 3));
        pending.push(transaction(2, 1));
        pending.mark_visible(&[]);

        let taken = pending.take(limit(2));
        assert_eq!(taken.commits.len(), 3);
        assert_eq!(taken.end, Some(lsn::Lsn::new(100)));
        assert_eq!(pending.commits(), 1);
        assert!(pending.has_visible());
    }

    #[test]
    fn clear_forgets_everything() {
        let mut pending = Pending::default();
        assert!(pending.is_empty());
        pending.push(transaction(1, 1));
        assert!(!pending.is_empty());
        pending.mark_visible(&[]);
        pending.note_invisible(Instant::now());
        pending.clear();

        assert!(pending.is_empty());
        assert!(!pending.has_visible());
        assert_eq!(pending.commits(), 0);
    }

    proptest! {
        /// Taking hands out visible transactions whole and in order, within the limit unless the commits
        /// of one transaction alone pass it, and keeps the commit count right.
        #[test]
        fn take_keeps_order_and_wholeness(
            sizes in prop::collection::vec(0usize..5, 0..20),
            running in prop::collection::vec(1u32..21, 0..5),
            limit_n in 1usize..8,
        ) {
            let mut pending = Pending::default();
            for (at, size) in sizes.iter().enumerate() {
                pending.push(transaction(u32::try_from(at).unwrap() + 1, *size));
            }
            let running: Vec<i64> = running.into_iter().map(i64::from).collect();
            pending.mark_visible(&running);
            let visible_prefix = sizes
                .iter()
                .enumerate()
                .take_while(|(at, _)| !running.contains(&(i64::try_from(*at).unwrap() + 1)))
                .count();

            let mut expected = Vec::new();
            let mut taken_n = 0;
            let mut non_empty = 0;
            for (at, size) in sizes.iter().enumerate().take(visible_prefix) {
                if !expected.is_empty() && expected.len() + size > limit_n {
                    break;
                }
                expected.extend(transaction(u32::try_from(at).unwrap() + 1, *size).commits);
                taken_n += 1;
                non_empty += usize::from(*size > 0);
            }

            let taken = pending.take(limit(limit_n));
            prop_assert_eq!(&taken.commits, &expected);
            prop_assert!(taken.commits.len() <= limit_n || non_empty == 1);
            prop_assert_eq!(
                taken.end,
                (taken_n > 0).then(|| lsn::Lsn::new(u64::try_from(taken_n).unwrap() * 100))
            );
            prop_assert_eq!(pending.commits(), sizes.iter().skip(taken_n).sum::<usize>());
            prop_assert_eq!(pending.has_visible(), taken_n < visible_prefix);
        }
    }
}

//! Taking, renewing and releasing a shard's lease, and the term it opens.

use std::{future::Future, time::Duration};

use sqlx::postgres::types::PgInterval;
use tokio::time::Instant;

use pges_core::{category, position};
use pges_postgres::error::DbResult as _;
use pges_postgres::migrate;

use crate::{sql, subscription};

use super::{checkpoint, ctx, runner};

/// A failed side renewal is tried again after the lease divided by this: several tries fit in the half of
/// the lease left when renewal is due, without hammering a database that just failed.
pub(super) const RENEW_RETRY_FRACTION: u32 = 8;

/// TCP keepalive settings for the session that holds a subscription's row or a backfill's lane, so the
/// server drops a vanished client's backend, and with it the lock, within about one lease. No
/// `tcp_user_timeout`: on Linux it also bounds a full receive window, and would drop a healthy handler that
/// reads a large result slowly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Keepalive {
    /// `tcp_keepalives_idle`, in seconds.
    pub(crate) idle: i32,
    /// `tcp_keepalives_interval`, in seconds.
    pub(crate) interval: i32,
    /// `tcp_keepalives_count`.
    pub(crate) count: i32,
}

impl Keepalive {
    /// Probes after a third of the lease idle, then every sixth, and gives up after [`KEEPALIVE_PROBES`]
    /// unanswered probes: about 5/6 of the lease, at least 4 s, since the settings count whole seconds.
    pub(crate) const fn for_lease(lease: Duration) -> Self {
        let seconds = lease.as_secs();

        Self {
            idle: whole_seconds(seconds / 3),
            interval: whole_seconds(seconds / 6),
            count: KEEPALIVE_PROBES,
        }
    }
}

/// Unanswered keepalive probes before the server drops the connection. With a probe every sixth of the
/// lease after a third of it idle, three end the connection at about 5/6 of the lease, inside it.
const KEEPALIVE_PROBES: i32 = 3;

/// `seconds` as a keepalive setting: at least 1, since 0 means the system default, and at most `i32::MAX`.
const fn whole_seconds(seconds: u64) -> i32 {
    if seconds == 0 {
        1
    } else if seconds > i32::MAX.unsigned_abs() as u64 {
        i32::MAX
    } else {
        seconds as i32
    }
}

/// A lease's length, as the engine waits on it and as the statements take it.
#[derive(Clone, Copy)]
pub(super) struct Timing {
    pub(super) length: Duration,
    pub(super) interval: PgInterval,
    /// The TCP settings of a `run_pg` batch's session, from the lease ([`Keepalive::for_lease`]).
    pub(super) keepalive: Keepalive,
}

impl Timing {
    pub(super) fn new(length: Duration) -> Self {
        Self {
            length,
            interval: interval(length),
            keepalive: Keepalive::for_lease(length),
        }
    }
}

fn interval(duration: Duration) -> PgInterval {
    PgInterval {
        months: 0,
        days: 0,
        microseconds: i64::try_from(duration.as_micros()).unwrap_or(i64::MAX),
    }
}

/// One leadership term of one shard: from taking its lease to losing or releasing it.
pub(super) struct Term {
    pub(super) shard: i16,
    pub(super) fence: i64,
    pub(super) cursor: position::Position,
    /// The stored `skip_through`: the reader skips commits retention dropped from categories whose horizon
    /// is at or below it.
    pub(super) skip_through: position::Position,
    /// When the lease expires, measured from before the statement that set it was sent.
    pub(super) deadline: Instant,
    pub(super) stored: Vec<category::CategoryId>,
    pub(super) stored_shards: i16,
    pub(super) cursor_state: checkpoint::CursorState,
}

impl Term {
    /// The term an acquire's `row` opened, with its lease lasting until `deadline`; `None` if the row took
    /// no shard. A taken shard with a NULL column or a negative position is
    /// [`Corrupt`](subscription::SubscribeError::Corrupt).
    pub(super) fn taken(
        row: sql::statement::acquire::Row,
        deadline: Instant,
    ) -> Result<Option<Self>, subscription::SubscribeError> {
        let Some(shard) = row.shard else {
            return Ok(None);
        };
        let (Some(fence), Some(position), Some(skip_through), Some(shards), Some(category_ids)) = (
            row.fence,
            row.position,
            row.skip_through,
            row.shards,
            row.category_ids,
        ) else {
            return Err(subscription::SubscribeError::Corrupt {
                position: position::Position::BEGINNING,
                reason: "a taken subscription lease came back with a NULL column",
            });
        };

        let (Some(cursor), Some(skip_through)) = (
            position::Position::from_i64(position),
            position::Position::from_i64(skip_through),
        ) else {
            return Err(subscription::SubscribeError::Corrupt {
                position: position::Position::BEGINNING,
                reason: "a taken subscription lease came back with a negative position",
            });
        };
        let mut stored: Vec<category::CategoryId> = category_ids
            .into_iter()
            .map(category::CategoryId::new)
            .collect();
        stored.sort_unstable();

        Ok(Some(Self {
            shard,
            fence,
            cursor,
            skip_through,
            deadline,
            stored,
            stored_shards: shards,
            cursor_state: checkpoint::CursorState::Confirmed,
        }))
    }

    /// When the lease is due for renewal: once less than half of `lease` is left.
    pub(super) fn renew_at(&self, lease: Duration) -> Instant {
        self.deadline
            .checked_sub(lease / 2)
            .unwrap_or_else(Instant::now)
    }
}

/// Whether the lease was still held after renewals on the side connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lease {
    Held,
    /// A renewal found the fence moved on: another instance took over.
    Lost,
}

impl ctx::Ctx {
    /// Takes the lease of the lowest shard whose lease is free or lapsed. `None`: every shard is leased.
    /// Fails with [`subscription::SubscribeError::CrateTooOld`], taking nothing, once a migration dropped
    /// support for this crate, and with [`subscription::SubscribeError::SchemaBehind`] while the release's
    /// migrations have not run.
    pub(super) async fn acquire(&self) -> Result<Option<Term>, subscription::SubscribeError> {
        let sent = Instant::now();
        let row = self
            .sql
            .lease
            .acquire
            .bind(sql::statement::acquire::Params {
                name: &self.id.name,
                owner: self.id.owner,
                lease: self.lease.interval,
                shards: self.id.shards,
                shared_version: migrate::latest_version(migrate::SHARED).get(),
                store: self.id.store.as_str(),
                store_version: migrate::latest_version(migrate::STORE).get(),
                outbox_version: migrate::latest_version(migrate::OUTBOX).get(),
            })
            .fetch_one(&self.pool)
            .await
            .db()?;
        if row.incompatible == Some(true) {
            return match self.incompatible().await? {
                Some(error) => Err(error),
                None => Ok(None),
            };
        }

        Term::taken(row, sent + self.lease.length)
    }

    /// Renews the lease in autocommit on a pool connection. Returns the new deadline, or `None` if the fence
    /// moved on.
    pub(super) async fn renew(
        &self,
        shard: i16,
        fence: i64,
    ) -> Result<Option<Instant>, sqlx::Error> {
        fail_point!("subscribe-renew");
        let sent = Instant::now();
        let updated = self
            .sql
            .lease
            .renew
            .bind(sql::statement::renew::Params {
                name: &self.id.name,
                shard,
                fence,
                lease: self.lease.interval,
                shared_version: migrate::latest_version(migrate::SHARED).get(),
                store: self.id.store.as_str(),
                store_version: migrate::latest_version(migrate::STORE).get(),
                outbox_version: migrate::latest_version(migrate::OUTBOX).get(),
            })
            .execute(&self.pool)
            .await?;
        if updated.rows_affected() == 0 {
            return Ok(None);
        }

        Ok(Some(sent + self.lease.length))
    }

    /// When the lease is due for renewal: once less than half of it is left.
    pub(super) fn renew_at(&self, term: &Term) -> Instant {
        term.renew_at(self.lease.length)
    }

    /// Ends a term whose lease renewal or fenced checkpoint was refused. Renewals are also refused once a
    /// migration dropped support for this crate, or while the release's migrations have not run; that stops
    /// the subscription with [`subscription::SubscribeError::CrateTooOld`] or
    /// [`subscription::SubscribeError::SchemaBehind`] instead of standing by. If the check itself fails, the
    /// term ends as a lost lease and the next renewal checks again.
    pub(super) async fn lost_lease(
        &self,
        term: &Term,
    ) -> Result<runner::Ended, subscription::SubscribeError> {
        let Ok(Some(error)) = self.incompatible().await else {
            return Ok(runner::Ended::LostLease);
        };

        self.release(term).await;
        Err(error)
    }

    /// After a refused renewal or acquire: why the database does not support this crate, if that is why.
    /// Reads the shared scope and the store's scopes, the ones the renewal and acquire statements check.
    pub(super) async fn incompatible(
        &self,
    ) -> Result<Option<subscription::SubscribeError>, subscription::SubscribeError> {
        let mut conn = self.pool.acquire().await.db()?;
        let scopes = migrate::Scopes::OneStore(&self.id.store);

        if let Some(too_old) = migrate::crate_too_old(&mut conn, scopes)
            .await
            .map_err(subscription::SubscribeError::Database)?
        {
            return Ok(Some(subscription::SubscribeError::CrateTooOld {
                scope: too_old.scope,
                min_compatible: too_old.min_compatible,
                crate_version: too_old.crate_version,
            }));
        }
        let behind = migrate::schema_behind(&mut conn, scopes)
            .await
            .map_err(subscription::SubscribeError::Database)?;

        Ok(
            behind.map(|behind| subscription::SubscribeError::SchemaBehind {
                scope: behind.scope,
                database: behind.database,
                required: behind.required,
            }),
        )
    }

    /// Gives the lease up, so a standby takes over at once. Best effort: if it fails, the lease lapses.
    pub(super) async fn release(&self, term: &Term) {
        let released = self
            .sql
            .lease
            .release
            .bind(sql::statement::release::Params {
                name: &self.id.name,
                shard: term.shard,
                fence: term.fence,
            })
            .execute(&self.pool)
            .await;
        if let Err(error) = released {
            tracing::warn!(
                subscription = %self.id.name,
                shard = term.shard,
                error = &error as &dyn std::error::Error,
                "releasing the lease failed; a standby takes over once it lapses"
            );
        }
    }
}

/// Runs `work` while renewing the lease on another pool connection whenever less than half of it is left,
/// so a slow `run` handler or a long retry backoff does not hand the lease to a standby. Never around a
/// `run_pg` handler: its transaction holds the row, and a renewal would wait for it.
///
/// A renewal still in flight when `work` finishes is dropped: the deadline then stays the earlier one, which
/// only makes the next renewal come sooner. Dropping it also keeps a pool of one connection from waiting on
/// itself. After a renewal finds the fence moved, `work` runs to the end without further renewals and the
/// result says [`Lease::Lost`].
pub(super) async fn renewing<T>(
    ctx: &ctx::Ctx,
    term: &mut Term,
    work: impl Future<Output = T>,
) -> (T, Lease) {
    let mut work = std::pin::pin!(work);
    let (shard, fence) = (term.shard, term.fence);
    let mut retry_at = None;

    loop {
        let due = match retry_at {
            Some(retry_at) => ctx.renew_at(term).max(retry_at),
            None => ctx.renew_at(term),
        };
        let renewal = async {
            tokio::time::sleep_until(due).await;
            ctx.renew(shard, fence).await
        };

        tokio::select! {
            output = &mut work => return (output, Lease::Held),
            renewed = renewal => match renewed {
                Ok(Some(deadline)) => {
                    term.deadline = deadline;
                    retry_at = None;
                }
                Ok(None) => return (work.await, Lease::Lost),
                // Tried again soon; if the lease lapses meanwhile, the fenced checkpoint keeps it safe.
                Err(_) => retry_at = Some(Instant::now() + ctx.lease.length / RENEW_RETRY_FRACTION),
            },
        }
    }
}

pub(super) fn renew(term: &mut Term, renewed: Option<Instant>) {
    if let Some(deadline) = renewed {
        term.deadline = deadline;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use proptest::prelude::*;

    use super::*;

    fn taken_row(shard: Option<i16>) -> sql::statement::acquire::Row {
        sql::statement::acquire::Row {
            incompatible: Some(false),
            shard,
            fence: Some(7),
            position: Some(42),
            skip_through: Some(0),
            shards: Some(2),
            category_ids: Some(vec![3, 1, 2]),
        }
    }

    #[test]
    fn a_row_without_a_shard_takes_no_term() {
        let taken = Term::taken(taken_row(None), Instant::now()).unwrap();

        assert!(taken.is_none());
    }

    #[test]
    fn a_taken_row_opens_a_term_with_sorted_categories() {
        let deadline = Instant::now();

        let term = Term::taken(taken_row(Some(1)), deadline).unwrap().unwrap();

        assert_eq!((term.shard, term.fence, term.stored_shards), (1, 7, 2));
        assert_eq!(term.cursor, pges_core::position!(42));
        assert_eq!(term.skip_through, position::Position::BEGINNING);
        assert_eq!(term.deadline, deadline);
        assert_eq!(
            term.stored,
            [1, 2, 3].map(category::CategoryId::new).to_vec()
        );
        assert_eq!(term.cursor_state, checkpoint::CursorState::Confirmed);
    }

    #[test]
    fn a_taken_row_with_a_null_column_is_corrupt() {
        let mut row = taken_row(Some(0));
        row.category_ids = None;

        let taken = Term::taken(row, Instant::now());

        assert!(matches!(
            taken,
            Err(subscription::SubscribeError::Corrupt { .. })
        ));
    }

    #[test]
    fn a_taken_row_with_a_negative_position_is_corrupt() {
        for (position, skip_through) in [(-1, 0), (42, -1)] {
            let mut row = taken_row(Some(0));
            row.position = Some(position);
            row.skip_through = Some(skip_through);

            let taken = Term::taken(row, Instant::now());

            assert!(
                matches!(taken, Err(subscription::SubscribeError::Corrupt { .. })),
                "{position} {skip_through}"
            );
        }
    }

    #[test]
    fn renewal_is_due_at_half_the_lease() {
        let now = Instant::now();
        let mut term = Term::taken(taken_row(Some(0)), now + Duration::from_secs(15))
            .unwrap()
            .unwrap();

        assert_eq!(
            term.renew_at(Duration::from_secs(15)),
            now + Duration::from_millis(7_500)
        );

        term.deadline = now;
        assert!(term.renew_at(Duration::from_secs(15)) <= Instant::now());
    }

    #[test]
    fn keepalives_follow_the_lease() {
        assert_eq!(
            Keepalive::for_lease(Duration::from_secs(15)),
            Keepalive {
                idle: 5,
                interval: 2,
                count: 3
            }
        );
        assert_eq!(
            Keepalive::for_lease(Duration::from_millis(1)),
            Keepalive {
                idle: 1,
                interval: 1,
                count: 3
            }
        );
        assert_eq!(Keepalive::for_lease(Duration::MAX).idle, i32::MAX);
    }

    proptest! {
        /// Whole seconds of a fraction of the lease are the fraction of its whole seconds.
        #[test]
        fn keepalives_count_whole_seconds_of_the_lease(secs in 0..100_000_u64, nanos in 0..1_000_000_000_u32) {
            let lease = Duration::new(secs, nanos);
            let seconds = |d: Duration| i32::try_from(d.as_secs()).unwrap_or(i32::MAX).max(1);

            let keepalive = Keepalive::for_lease(lease);

            prop_assert_eq!(keepalive.idle, seconds(lease / 3));
            prop_assert_eq!(keepalive.interval, seconds(lease / 6));
        }
    }
}

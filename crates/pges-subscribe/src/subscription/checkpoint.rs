//! Moving a shard's cursor: in autocommit after a `run` batch, or in a `run_pg` batch's transaction, which
//! locks the shard's row first.

use std::time::Duration;

use sqlx::PgConnection;
use tokio::time::Instant;

use pges_core::position;
use pges_postgres::error::DbResult as _;
use pges_postgres::migrate;

use crate::{read, sql, subscription};

use super::{ctx, lease};

/// Whether `lease::Term::cursor` is known to match the stored cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CursorState {
    Confirmed,
    /// A statement failed after it may have committed (a COMMIT whose reply was lost moved the stored
    /// cursor). Read it again before the next batch, or that batch would be delivered twice.
    Unconfirmed,
}

/// The outcome of one checkpoint statement.
pub(super) enum Checkpoint {
    /// The cursor moved; the lease was renewed if a new deadline is given.
    Moved(Option<Instant>),
    /// No row matched: the fence moved on (another instance took the lease), or the stored cursor is not
    /// `lease::Term::cursor` (a COMMIT whose reply was lost moved it). Read the stored cursor to tell which.
    Refused,
}

/// The outcome of locking the shard's row for a `run_pg` batch.
pub(super) enum Held {
    /// The row is locked until the batch's transaction ends, whose id this is.
    Locked(i64),
    /// The fence moved on (another instance took the lease), or the database no longer supports this crate.
    Fenced,
}

/// The outcome of the checkpoint at the end of a `run_pg` batch.
pub(super) enum HeldCheckpoint {
    /// The cursor moved and the lease was renewed until this deadline, once the transaction commits.
    Moved(Instant),
    /// No row matched: the fence moved on (another instance took the lease), or the stored cursor is not
    /// `lease::Term::cursor` (a COMMIT whose reply was lost moved it), as [`Checkpoint::Refused`].
    Refused,
    /// The checkpoint ran outside the batch's transaction, which the handler ended itself; nothing moved.
    OutsideBatch,
}

impl ctx::Ctx {
    /// The stored cursor, or `None` if the fence moved on.
    pub(super) async fn stored_cursor(
        &self,
        term: &lease::Term,
    ) -> Result<Option<position::Position>, subscription::SubscribeError> {
        let row = self
            .sql
            .checkpoint
            .cursor
            .bind(sql::statement::cursor::Params {
                name: &self.id.name,
                shard: term.shard,
                fence: term.fence,
            })
            .fetch_optional(&self.pool)
            .await
            .db()?;
        let Some(row) = row else {
            return Ok(None);
        };

        Ok(Some(read::to_position(row.position)?))
    }

    /// Moves the cursor to `to` in autocommit on `conn`, renewing the lease when [`renewal`] says so.
    pub(super) async fn checkpoint(
        &self,
        conn: &mut PgConnection,
        term: &lease::Term,
        to: position::Position,
    ) -> Result<Checkpoint, sqlx::Error> {
        debug_assert!(to >= term.cursor, "a checkpoint would move the cursor back");
        let renewal = renewal(term.deadline, Instant::now(), self.lease.length);
        let updated = if renewal.is_some() {
            self.sql
                .checkpoint
                .move_and_renew
                .bind(sql::statement::checkpoint_renew::Params {
                    name: &self.id.name,
                    shard: term.shard,
                    position: read::to_i64(to),
                    fence: term.fence,
                    lease: self.lease.interval,
                    shared_version: migrate::latest_version(migrate::SHARED).get(),
                    store: self.id.store.as_str(),
                    store_version: migrate::latest_version(migrate::STORE).get(),
                    outbox_version: migrate::latest_version(migrate::OUTBOX).get(),
                    from: read::to_i64(term.cursor),
                })
                .execute(&mut *conn)
                .await?
        } else {
            self.sql
                .checkpoint
                .move_cursor
                .bind(sql::statement::checkpoint::Params {
                    name: &self.id.name,
                    shard: term.shard,
                    position: read::to_i64(to),
                    fence: term.fence,
                    from: read::to_i64(term.cursor),
                })
                .execute(&mut *conn)
                .await?
        };
        if updated.rows_affected() == 0 {
            return Ok(Checkpoint::Refused);
        }

        Ok(Checkpoint::Moved(renewal))
    }

    /// Locks the shard's row in a `run_pg` batch's transaction, before the handler runs, while the database
    /// still supports this crate.
    pub(super) async fn hold(
        &self,
        tx: &mut PgConnection,
        term: &lease::Term,
    ) -> Result<Held, sqlx::Error> {
        let held = self
            .sql
            .checkpoint
            .hold
            .bind(sql::statement::hold::Params {
                name: &self.id.name,
                shard: term.shard,
                fence: term.fence,
                shared_version: migrate::latest_version(migrate::SHARED).get(),
                store: self.id.store.as_str(),
                store_version: migrate::latest_version(migrate::STORE).get(),
                outbox_version: migrate::latest_version(migrate::OUTBOX).get(),
                keepalives_idle: self.lease.keepalive.idle,
                keepalives_interval: self.lease.keepalive.interval,
                keepalives_count: self.lease.keepalive.count,
            })
            .fetch_optional(&mut *tx)
            .await?;

        let Some(row) = held else {
            return Ok(Held::Fenced);
        };
        let xact = row.xact.ok_or_else(|| {
            sqlx::Error::Protocol("a held subscription row had no transaction id".into())
        })?;

        Ok(Held::Locked(xact))
    }

    /// Moves the cursor to `to` at the end of a `run_pg` batch and renews the lease from now, if the stored
    /// cursor is still `term.cursor` and it runs in the batch's transaction `xact`, which holds the row.
    pub(super) async fn checkpoint_held(
        &self,
        tx: &mut PgConnection,
        term: &lease::Term,
        to: position::Position,
        xact: i64,
    ) -> Result<HeldCheckpoint, sqlx::Error> {
        debug_assert!(to >= term.cursor, "a checkpoint would move the cursor back");
        let sent = Instant::now();
        let row = self
            .sql
            .checkpoint
            .move_held
            .bind(sql::statement::checkpoint_held::Params {
                name: &self.id.name,
                shard: term.shard,
                position: read::to_i64(to),
                fence: term.fence,
                xact,
                lease: self.lease.interval,
                from: read::to_i64(term.cursor),
            })
            .fetch_one(&mut *tx)
            .await?;
        let (Some(in_batch), Some(moved)) = (row.in_batch, row.moved) else {
            return Err(sqlx::Error::Protocol(
                "the run_pg checkpoint came back with a NULL column".into(),
            ));
        };

        Ok(HeldCheckpoint::of(
            in_batch,
            moved,
            sent + self.lease.length,
        ))
    }
}

impl HeldCheckpoint {
    /// The outcome of a `run_pg` checkpoint that ran `in_batch` or not, and `moved` the cursor or not; a
    /// moved cursor's lease lasts until `deadline`.
    fn of(in_batch: bool, moved: bool, deadline: Instant) -> Self {
        match (in_batch, moved) {
            (false, _) => Self::OutsideBatch,
            (true, false) => Self::Refused,
            (true, true) => Self::Moved(deadline),
        }
    }
}

/// The deadline a checkpoint sent at `now` renews the lease to, if it renews: only once less than half of
/// `lease` is left before `deadline`, and only if that moves the deadline (a side renewal may have gone
/// further), so a checkpoint never shortens the lease.
fn renewal(deadline: Instant, now: Instant, lease: Duration) -> Option<Instant> {
    let renewed = now + lease;
    let due = deadline.saturating_duration_since(now) < lease / 2 && renewed > deadline;

    due.then_some(renewed)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_secs(10);

    #[test]
    fn a_checkpoint_renews_once_half_the_lease_is_gone() {
        let now = Instant::now();

        assert_eq!(renewal(now + Duration::from_secs(6), now, LEASE), None);
        assert_eq!(renewal(now + Duration::from_secs(5), now, LEASE), None);
        assert_eq!(
            renewal(now + Duration::from_secs(4), now, LEASE),
            Some(now + LEASE)
        );
        assert_eq!(renewal(now, now, LEASE), Some(now + LEASE));
    }

    #[test]
    fn a_lapsed_lease_is_renewed_from_now() {
        let now = Instant::now() + LEASE;

        assert_eq!(renewal(now - LEASE, now, LEASE), Some(now + LEASE));
    }

    #[test]
    fn a_checkpoint_never_shortens_the_lease() {
        let now = Instant::now();
        let short = Duration::from_secs(1);

        assert_eq!(renewal(now + LEASE, now, short), None);
    }

    #[test]
    fn a_held_checkpoint_outside_the_batch_moves_nothing() {
        let deadline = Instant::now();

        assert!(matches!(
            HeldCheckpoint::of(false, true, deadline),
            HeldCheckpoint::OutsideBatch
        ));
        assert!(matches!(
            HeldCheckpoint::of(false, false, deadline),
            HeldCheckpoint::OutsideBatch
        ));
        assert!(matches!(
            HeldCheckpoint::of(true, false, deadline),
            HeldCheckpoint::Refused
        ));
        assert!(matches!(
            HeldCheckpoint::of(true, true, deadline),
            HeldCheckpoint::Moved(at) if at == deadline
        ));
    }
}

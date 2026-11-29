//! Taking, renewing and releasing a shard's lease, and the term it opens.

use std::{future::Future, time::Duration};

use tokio::time::Instant;

use pges_core::{category, position};
use pges_postgres::migrate;

use crate::{sql, subscription};

use super::{checkpoint, ctx, runner};

/// A failed side renewal is tried again after the lease divided by this.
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
    /// Probes after a third of the lease idle, then every sixth, and gives up after 3 unanswered probes:
    /// about 5/6 of the lease, at least 4 s, since the settings count whole seconds.
    pub(crate) fn for_lease(lease: Duration) -> Self {
        let seconds = |d: Duration| i32::try_from(d.as_secs()).unwrap_or(i32::MAX).max(1);
        Self {
            idle: seconds(lease / 3),
            interval: seconds(lease / 6),
            count: 3,
        }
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
            .acquire
            .bind(sql::statement::acquire::Params {
                name: &self.name,
                owner: self.owner,
                lease: self.interval,
                shards: self.shards,
                shared_version: migrate::latest_version(migrate::SHARED).get(),
                store: self.store.as_str(),
                store_version: migrate::latest_version(migrate::STORE).get(),
                outbox_version: migrate::latest_version(migrate::OUTBOX).get(),
            })
            .fetch_one(&self.pool)
            .await?;
        if row.incompatible == Some(true) {
            return match self.incompatible().await? {
                Some(error) => Err(error),
                None => Ok(None),
            };
        }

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

        let mut stored: Vec<category::CategoryId> = category_ids
            .into_iter()
            .map(category::CategoryId::new)
            .collect();
        stored.sort_unstable();

        Ok(Some(Term {
            shard,
            fence,
            cursor: position::Position::from_i64(position).unwrap_or(position::Position::BEGINNING),
            skip_through: position::Position::from_i64(skip_through)
                .unwrap_or(position::Position::BEGINNING),
            deadline: sent + self.lease,
            stored,
            stored_shards: shards,
            cursor_state: checkpoint::CursorState::Confirmed,
        }))
    }

    /// Renews the lease in autocommit on a pool connection. Returns the new deadline, or `None` if the fence
    /// moved on.
    pub(super) async fn renew(
        &self,
        shard: i16,
        fence: i64,
    ) -> Result<Option<Instant>, sqlx::Error> {
        let sent = Instant::now();
        let updated = self
            .sql
            .renew
            .bind(sql::statement::renew::Params {
                name: &self.name,
                shard,
                fence,
                lease: self.interval,
                shared_version: migrate::latest_version(migrate::SHARED).get(),
                store: self.store.as_str(),
                store_version: migrate::latest_version(migrate::STORE).get(),
                outbox_version: migrate::latest_version(migrate::OUTBOX).get(),
            })
            .execute(&self.pool)
            .await?;
        if updated.rows_affected() == 0 {
            return Ok(None);
        }

        Ok(Some(sent + self.lease))
    }

    /// When the lease is due for renewal: once less than half of it is left.
    pub(super) fn renew_at(&self, term: &Term) -> Instant {
        term.deadline
            .checked_sub(self.lease / 2)
            .unwrap_or_else(Instant::now)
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
        let mut conn = self.pool.acquire().await?;
        let scopes = migrate::Scopes::OneStore(&self.store);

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
        let _ = self
            .sql
            .release
            .bind(sql::statement::release::Params {
                name: &self.name,
                shard: term.shard,
                fence: term.fence,
            })
            .execute(&self.pool)
            .await;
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
                Err(_) => retry_at = Some(Instant::now() + ctx.lease / RENEW_RETRY_FRACTION),
            },
        }
    }
}

pub(super) fn renew(term: &mut Term, renewed: Option<Instant>) {
    if let Some(deadline) = renewed {
        term.deadline = deadline;
    }
}

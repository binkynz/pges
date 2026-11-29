//! The term loop of an unsharded subscription, or of one shard: take the lease, then read, deliver and
//! checkpoint until shutdown, a lost lease or a fatal error.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use futures_util::FutureExt;
use tokio::{sync::watch, time::Instant};

use pges_core::{category, high_water, position};
use pges_postgres::error::DbResult as _;

use crate::{batch, handler, read, replica, subscription, waker};

use super::{checkpoint, ctx, definition, deliver, lease, setup, shard};

/// Runs `configured` until `shutdown` resolves or a fatal error occurs; see
/// [`subscription::Subscription::run_until`].
pub(super) async fn run(
    configured: subscription::Subscription,
    shutdown: &mut Shutdown,
) -> Result<(), subscription::SubscribeError> {
    let subscription::Subscription {
        setup,
        delivery,
        waker,
        status,
    } = configured;
    if setup.target.shards > subscription::Shards::ONE {
        return shard::run(setup, delivery, waker, status, shutdown).await;
    }

    let mut runner = Runner {
        ctx: ctx::Ctx::new(&setup.target, setup.leasing.lease),
        delivery,
        waker,
        status,
        pacing: setup.pacing,
        replica: setup.connections.replica(),
    };

    let (mut reader, requested) = loop {
        match definition::prepare(&runner.ctx, &setup).await {
            Ok(prepared) => break prepared,
            Err(error) if error.is_retried() => {
                runner.recovering(error);
                if sleep_or_shutdown(setup.pacing.retry_interval, shutdown).await == Wait::Shutdown
                {
                    return Ok(());
                }
            }
            Err(error) => return Err(error),
        }
    };

    loop {
        let mut term = match runner.ctx.acquire().await {
            Ok(Some(term)) => term,
            Ok(None) => {
                runner.set_state(subscription::State::Standby);
                if sleep_or_shutdown(setup.leasing.acquire_interval, shutdown).await
                    == Wait::Shutdown
                {
                    return Ok(());
                }
                continue;
            }
            Err(error) if error.is_retried() => {
                runner.recovering(error);
                if sleep_or_shutdown(setup.pacing.retry_interval, shutdown).await == Wait::Shutdown
                {
                    return Ok(());
                }
                continue;
            }
            Err(error) => return Err(error),
        };

        match runner
            .lead(
                setup.starting.redefine,
                &mut term,
                &mut reader,
                &requested,
                shutdown,
            )
            .await?
        {
            Ended::Shutdown => return Ok(()),
            Ended::LostLease => runner.set_state(subscription::State::Standby),
            Ended::Retry | Ended::Redefined => {}
        }
    }
}

pub(super) type Shutdown = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(super) enum Ended {
    Shutdown,
    LostLease,
    /// A retried error before the term started; the lease was released.
    Retry,
    /// The definition was replaced, which released every lease; take one again.
    Redefined,
}

pub(super) enum Step {
    More,
    CaughtUp(high_water::HighWater),
    LostLease,
    Shutdown,
}

pub(super) enum Waited {
    Woken,
    LostLease,
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Wait {
    Elapsed,
    Shutdown,
}

pub(super) struct Runner {
    pub(super) ctx: ctx::Ctx,
    pub(super) delivery: setup::Delivery,
    pub(super) waker: Box<dyn waker::DynWaker>,
    pub(super) status: watch::Sender<subscription::Status>,
    pub(super) pacing: setup::Pacing,
    pub(super) replica: Option<replica::Reader>,
}

impl Runner {
    /// Leads one term: reads, delivers and checkpoints until shutdown, a lost lease or a fatal error.
    pub(super) async fn lead(
        &mut self,
        redefine: Option<subscription::Start>,
        term: &mut lease::Term,
        reader: &mut read::Reader,
        requested: &[category::CategoryId],
        shutdown: &mut Shutdown,
    ) -> Result<Ended, subscription::SubscribeError> {
        let stored = definition::Stored {
            categories: &term.stored,
            shards: term.stored_shards,
        };
        match definition::compare(stored, requested, self.ctx.id.shards, redefine) {
            definition::Compared::Same => {}
            definition::Compared::Redefine(start) => {
                match self.ctx.redefine(start, requested).await {
                    Ok(()) => return Ok(Ended::Redefined),
                    Err(error) if error.is_retried() => {
                        self.ctx.release(term).await;
                        self.recovering(error);
                        if sleep_or_shutdown(self.pacing.retry_interval, shutdown).await
                            == Wait::Shutdown
                        {
                            return Ok(Ended::Shutdown);
                        }
                        return Ok(Ended::Retry);
                    }
                    Err(error) => {
                        self.ctx.release(term).await;
                        return Err(error);
                    }
                }
            }
            definition::Compared::Changed(error) => {
                self.ctx.release(term).await;
                return Err(error);
            }
        }

        reader.skip_dropped_through(term.skip_through);
        self.status.send_modify(|status| {
            status.state = subscription::State::Running;
            status.position = term.cursor;
        });

        loop {
            if shutdown.as_mut().now_or_never().is_some() {
                self.ctx.release(term).await;
                return Ok(Ended::Shutdown);
            }

            let outcome = match self.step(term, reader, shutdown).await {
                Ok(Step::More) => Ok(Waited::Woken),
                Ok(Step::CaughtUp(known)) => {
                    self.running();
                    self.wait(term, &known, shutdown).await
                }
                Ok(Step::LostLease) => return self.ctx.lost_lease(term).await,
                Ok(Step::Shutdown) => Ok(Waited::Shutdown),
                Err(error) => Err(error),
            };

            match outcome {
                Ok(Waited::Woken) => self.running(),
                Ok(Waited::LostLease) => return self.ctx.lost_lease(term).await,
                Ok(Waited::Shutdown) => {
                    self.ctx.release(term).await;
                    return Ok(Ended::Shutdown);
                }
                Err(error) if error.is_retried() => {
                    term.cursor_state = checkpoint::CursorState::Unconfirmed;
                    if let Some(replica) = &mut self.replica {
                        replica.reset();
                    }
                    self.recovering(error);
                    if sleep_or_shutdown(self.pacing.retry_interval, shutdown).await
                        == Wait::Shutdown
                    {
                        self.ctx.release(term).await;
                        return Ok(Ended::Shutdown);
                    }
                }
                Err(error) => {
                    self.ctx.release(term).await;
                    return Err(error);
                }
            }
        }
    }

    /// Reads one page, delivers it, and checkpoints.
    pub(super) async fn step(
        &mut self,
        term: &mut lease::Term,
        reader: &mut read::Reader,
        shutdown: &mut Shutdown,
    ) -> Result<Step, subscription::SubscribeError> {
        if term.cursor_state == checkpoint::CursorState::Unconfirmed
            && let Step::LostLease = self.reread_cursor(term).await?
        {
            return Ok(Step::LostLease);
        }

        let page = match &mut self.replica {
            None => reader.read(term.cursor).await?,
            Some(replica) => {
                let (ready, lease) =
                    lease::renewing(&self.ctx, term, replica.ready(&self.ctx.pool, shutdown)).await;
                if lease == lease::Lease::Lost {
                    return Ok(Step::LostLease);
                }
                match ready? {
                    replica::Ready::Replica => {
                        reader.read_from(replica.pool(), term.cursor).await?
                    }
                    replica::Ready::Primary(_permit) => {
                        reader.read_from(&self.ctx.pool, term.cursor).await?
                    }
                    replica::Ready::Shutdown => return Ok(Step::Shutdown),
                }
            }
        };
        self.status
            .send_if_modified(|status| replace(&mut status.high_water, page.head));
        if let Some(pause) = page.pause {
            // A log row's commit is not visible yet: the page is empty, and the same page is read again.
            let (waited, lease) =
                lease::renewing(&self.ctx, term, sleep_or_shutdown(pause, shutdown)).await;
            return Ok(match (lease, waited) {
                (lease::Lease::Lost, _) => Step::LostLease,
                (lease::Lease::Held, Wait::Shutdown) => Step::Shutdown,
                (lease::Lease::Held, Wait::Elapsed) => Step::More,
            });
        }

        let cut = page.batch.last_position();
        if !page.batch.is_empty() {
            match self.deliver(term, &page.batch, shutdown).await? {
                deliver::Delivered::Checkpointed => {}
                deliver::Delivered::Refused => return self.refused(term).await,
                deliver::Delivered::LostLease => return Ok(Step::LostLease),
                deliver::Delivered::Shutdown => return Ok(Step::Shutdown),
            }
        } else if cut > term.cursor {
            let mut conn = self.ctx.pool.acquire().await.db()?;
            match self.ctx.checkpoint(&mut conn, term, cut).await.db()? {
                checkpoint::Checkpoint::Moved(renewed) => lease::renew(term, renewed),
                checkpoint::Checkpoint::Refused => return self.refused(term).await,
            }
        }

        if cut > term.cursor {
            term.cursor = cut;
            self.status
                .send_if_modified(|status| replace(&mut status.position, cut));
        }
        if !page.is_caught_up() {
            return Ok(Step::More);
        }

        // The cut, not `H`: a cursor can be ahead of `H` (Start::Position past the log), and a
        // level-triggered waker given `H` would fire again at once.
        Ok(Step::CaughtUp(reader.known(cut)))
    }

    /// After a refused checkpoint ([`checkpoint::Checkpoint::Refused`]), reads the stored cursor into `term`
    /// to read on from it ([`Step::More`]), if a COMMIT whose reply was lost moved it. If the fence moved on,
    /// or the cursor is still `term.cursor`, the lease is lost ([`Step::LostLease`]): with the fence and the
    /// cursor in place, a renewing checkpoint was refused because a migration dropped support for this
    /// crate, which [`ctx::Ctx::lost_lease`] reports. Reading on from the same cursor would read the same
    /// page and be refused again, forever.
    pub(super) async fn refused(
        &mut self,
        term: &mut lease::Term,
    ) -> Result<Step, subscription::SubscribeError> {
        let held = term.cursor;
        match self.reread_cursor(term).await? {
            Step::More if term.cursor == held => Ok(Step::LostLease),
            step => Ok(step),
        }
    }

    /// Reads the stored cursor into `term`: [`Step::More`] to read on from it, or [`Step::LostLease`] if the
    /// fence moved on.
    pub(super) async fn reread_cursor(
        &mut self,
        term: &mut lease::Term,
    ) -> Result<Step, subscription::SubscribeError> {
        let Some(stored) = self.ctx.stored_cursor(term).await? else {
            return Ok(Step::LostLease);
        };
        term.cursor = stored;
        term.cursor_state = checkpoint::CursorState::Confirmed;
        self.status
            .send_if_modified(|status| replace(&mut status.position, stored));
        Ok(Step::More)
    }

    /// Hands the batch to the handler and checkpoints, retrying transient handler errors. The lease is kept
    /// while the handler runs (renewed beside a `run` handler, held by `run_pg`'s row lock) and renewed while
    /// a retry waits; shutdown ends the wait.
    pub(super) async fn deliver(
        &mut self,
        term: &mut lease::Term,
        batch: &batch::Batch,
        shutdown: &mut Shutdown,
    ) -> Result<deliver::Delivered, subscription::SubscribeError> {
        let mut attempt = 1_u32;
        loop {
            let outcome = match &mut self.delivery {
                setup::Delivery::Pg(handler) => {
                    deliver::deliver_pg(&self.ctx, handler.as_mut(), term, batch).await
                }
                setup::Delivery::External(handler) => {
                    deliver::deliver_external(&self.ctx, handler.as_mut(), term, batch).await
                }
                setup::Delivery::Shared(setup::Shared::Pg(handler)) => {
                    let (mut handler, lease) =
                        lease::renewing(&self.ctx, term, handler.lock()).await;
                    match lease {
                        lease::Lease::Held => {
                            deliver::deliver_pg(&self.ctx, handler.as_mut(), term, batch).await
                        }
                        lease::Lease::Lost => Ok(deliver::Delivered::LostLease),
                    }
                }
                setup::Delivery::Shared(setup::Shared::External(handler)) => {
                    let (mut handler, lease) =
                        lease::renewing(&self.ctx, term, handler.lock()).await;
                    match lease {
                        lease::Lease::Held => {
                            deliver::deliver_external(&self.ctx, handler.as_mut(), term, batch)
                                .await
                        }
                        lease::Lease::Lost => Ok(deliver::Delivered::LostLease),
                    }
                }
            };

            let error = match outcome {
                Ok(delivered) => return Ok(delivered),
                Err(deliver::Failure::Database(error)) => {
                    return Err(subscription::SubscribeError::Database(error));
                }
                Err(deliver::Failure::Handler(handler::HandlerError::Transient(source)))
                    if attempt < self.pacing.retry.max_attempts.get() =>
                {
                    tracing::warn!(
                        subscription = %self.ctx.id.name,
                        shard = term.shard,
                        attempt,
                        error = &*source as &dyn std::error::Error,
                        "the handler failed on a batch; retrying it"
                    );
                    let backoff = sleep_or_shutdown(self.pacing.retry.wait(attempt), shutdown);
                    // Shutdown first: the shutdown future is fused, so a resolved one never fires again.
                    match lease::renewing(&self.ctx, term, backoff).await {
                        (Wait::Shutdown, _) => return Ok(deliver::Delivered::Shutdown),
                        (Wait::Elapsed, lease::Lease::Lost) => {
                            return Ok(deliver::Delivered::LostLease);
                        }
                        (Wait::Elapsed, lease::Lease::Held) => {}
                    }
                    attempt += 1;
                    continue;
                }
                Err(deliver::Failure::Handler(
                    handler::HandlerError::Transient(source) | handler::HandlerError::Fatal(source),
                )) => source,
            };

            return Err(subscription::SubscribeError::HandlerFailed {
                first: batch.first_position().unwrap_or(batch.last_position()),
                last: batch.last_position(),
                source: error,
            });
        }
    }

    /// Waits for the waker, renewing the lease when it is due, and for at most `max_idle`.
    pub(super) async fn wait(
        &mut self,
        term: &mut lease::Term,
        known: &high_water::HighWater,
        shutdown: &mut Shutdown,
    ) -> Result<Waited, subscription::SubscribeError> {
        let idle_until = Instant::now() + self.pacing.max_idle;

        loop {
            let renew_at = self.ctx.renew_at(term);

            let woken = tokio::select! {
                woken = waker::DynWaker::changed(&mut *self.waker, known) => Some(woken),
                () = tokio::time::sleep_until(renew_at) => None,
                () = tokio::time::sleep_until(idle_until) => {
                    if let Some(replica) = &mut self.replica {
                        replica.woken(None);
                    }
                    return Ok(Waited::Woken);
                }
                () = shutdown.as_mut() => return Ok(Waited::Shutdown),
            };

            match woken {
                Some(Ok(high)) => {
                    if let Some(replica) = &mut self.replica {
                        replica.woken(high.lsn());
                    }
                    return Ok(Waited::Woken);
                }
                Some(Err(error)) => return Err(subscription::SubscribeError::Wake(error)),
                None => match self.ctx.renew(term.shard, term.fence).await.db()? {
                    Some(deadline) => term.deadline = deadline,
                    None => return Ok(Waited::LostLease),
                },
            }
        }
    }

    pub(super) fn set_state(&self, state: subscription::State) {
        self.status.send_modify(|status| status.state = state);
    }

    pub(super) fn recovering(&self, error: subscription::SubscribeError) {
        tracing::warn!(
            subscription = %self.ctx.id.name,
            error = &error as &dyn std::error::Error,
            "the subscription is recovering"
        );
        self.set_state(subscription::State::Recovering(Arc::new(error)));
    }

    pub(super) fn running(&self) {
        self.status.send_if_modified(|status| {
            if matches!(status.state, subscription::State::Running) {
                return false;
            }

            status.state = subscription::State::Running;
            true
        });
    }
}

/// Sets the status to [`subscription::State::Stopped`] when the run ends, also when its future is dropped
/// mid-run.
pub(super) struct MarkStopped(pub(super) watch::Sender<subscription::Status>);

impl Drop for MarkStopped {
    fn drop(&mut self) {
        self.0
            .send_modify(|status| status.state = subscription::State::Stopped);
    }
}

pub(super) fn replace(slot: &mut position::Position, value: position::Position) -> bool {
    if *slot == value {
        return false;
    }

    *slot = value;
    true
}

pub(super) async fn sleep_or_shutdown(duration: Duration, shutdown: &mut Shutdown) -> Wait {
    tokio::select! {
        () = tokio::time::sleep(duration) => Wait::Elapsed,
        () = shutdown.as_mut() => Wait::Shutdown,
    }
}

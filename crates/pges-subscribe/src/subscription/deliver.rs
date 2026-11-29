//! Handing a batch to the handler and checkpointing it: exactly once for `run_pg`, at least once for `run`.

use sqlx::{
    Connection, PgConnection,
    postgres::{PgDatabaseError, PgSeverity},
};

use crate::{batch, handler};

use super::{checkpoint, ctx, lease};

/// A handler ended the batch's transaction itself, with a raw `COMMIT` or `ROLLBACK`.
#[derive(Debug, thiserror::Error)]
#[error(
    "the handler ended the batch's transaction itself (a raw COMMIT or ROLLBACK): its writes were committed \
     or rolled back without the checkpoint, which did not move"
)]
pub(crate) struct HandlerEndedTransaction {
    /// What the handler or the checkpoint reported afterwards, if anything.
    #[source]
    pub(crate) after: Option<handler::BoxError>,
}

/// The handler failure on a batch's failure path, before the batch is rolled back: `error`, or a fatal
/// [`HandlerEndedTransaction`] if the handler ended the batch's transaction itself
/// ([`handler::ended_by_handler`]). A retry would apply the writes it committed again.
pub(crate) async fn unless_ended(
    tx: &mut PgConnection,
    error: handler::HandlerError,
) -> Result<handler::HandlerError, sqlx::Error> {
    // sqlx ended it (a failed or dropped savepoint begin): no probe needed, and the error says so.
    let sqlx_ended = !tx.is_in_transaction();
    if !sqlx_ended && !handler::ended_by_handler(tx).await? {
        return Ok(error);
    }
    let (handler::HandlerError::Transient(after) | handler::HandlerError::Fatal(after)) = error;
    let after = Some(after);

    Ok(handler::HandlerError::Fatal(if sqlx_ended {
        Box::new(EndedTransaction { after })
    } else {
        Box::new(HandlerEndedTransaction { after })
    }))
}

pub(super) enum Delivered {
    Checkpointed,
    /// The checkpoint was refused ([`checkpoint::Checkpoint::Refused`]) and the batch rolled back, if it
    /// could be.
    Refused,
    LostLease,
    /// Shutdown came while a failed batch waited for its retry.
    Shutdown,
}

pub(super) enum Failure {
    Handler(handler::HandlerError),
    Database(pges_postgres::error::DbError),
}

/// A handler left its transaction aborted: a statement failed and the handler ignored the error.
#[derive(Debug, thiserror::Error)]
#[error("the handler left the transaction aborted (a statement failed and its error was ignored)")]
pub(crate) struct AbortedTransaction;

/// A handler's transaction ended under it: a savepoint begin on it failed or was dropped, and sqlx rolled
/// back the whole transaction. The handler's statements after it ran in autocommit, so this is fatal.
#[derive(Debug, thiserror::Error)]
#[error(
    "the handler's transaction ended (a savepoint begin on it failed or was dropped, which rolls back the \
     whole transaction; the handler's statements after it ran in autocommit)"
)]
pub(crate) struct EndedTransaction {
    /// What the handler reported afterwards, if anything.
    #[source]
    pub(crate) after: Option<handler::BoxError>,
}

/// Exactly once: the handler's writes and the checkpoint commit in one transaction.
///
/// The shard's row is locked first, and the lock is the lease while the handler runs: no other instance
/// can take the shard over, so nothing renews the lease on the side.
pub(super) async fn deliver_pg(
    ctx: &ctx::Ctx,
    handler: &mut dyn handler::DynPgHandler,
    term: &mut lease::Term,
    batch: &batch::Batch,
) -> Result<Delivered, Failure> {
    let mut conn = ctx.pool.acquire().await.map_err(database)?;
    let mut tx = handler::begin(&mut conn, handler.isolation())
        .await
        .map_err(database)?;
    let xact = match ctx.hold(&mut tx, term).await {
        Ok(checkpoint::Held::Locked(xact)) => xact,
        Ok(checkpoint::Held::Fenced) => {
            let _ = tx.rollback().await;
            return Ok(Delivered::LostLease);
        }
        // The handler has not run, so no error here counts against the retry policy. Under REPEATABLE READ or
        // SERIALIZABLE, another session's update of the row committed after the snapshot while the hold
        // waited on its lock (a renewal dropped in flight, an acquire racing a lapsed lease, a redefine)
        // fails it with 40001. Retried as a database error: after `retry_interval`, the stored cursor and
        // fence are read again, so a moved fence finds the lease lost and a moved cursor is read on from.
        Err(error) => {
            if is_refused(&error) {
                let _ = tx.rollback().await;
            }
            return Err(database(error));
        }
    };

    if let Err(error) = handler.handle(&mut tx, batch).await {
        let error = unless_ended(&mut tx, error).await.map_err(database)?;
        let _ = tx.rollback().await;
        return Err(Failure::Handler(error));
    }
    // Without this, the checkpoint would move in autocommit and the commit below do nothing. The handler's
    // statements after the rollback committed on their own: retrying could apply them twice.
    if !tx.is_in_transaction() {
        return Err(Failure::Handler(handler::HandlerError::Fatal(Box::new(
            EndedTransaction { after: None },
        ))));
    }

    // sqlx counts transactions itself and does not see a raw COMMIT or ROLLBACK the handler sent: the
    // checkpoint checks it runs in the transaction the hold began, or it would move the cursor in autocommit.
    let renewed = match ctx
        .checkpoint_held(&mut tx, term, batch.last_position(), xact)
        .await
    {
        Ok(checkpoint::HeldCheckpoint::Moved(renewed)) => renewed,
        Ok(checkpoint::HeldCheckpoint::Refused) => {
            let _ = tx.rollback().await;
            return Ok(Delivered::Refused);
        }
        // A bug in the handler, and its writes may have committed: retrying cannot make the batch exactly
        // once.
        Ok(checkpoint::HeldCheckpoint::OutsideBatch) => {
            let _ = tx.rollback().await;
            return Err(Failure::Handler(handler::HandlerError::Fatal(Box::new(
                HandlerEndedTransaction { after: None },
            ))));
        }
        // Also when the handler began another transaction after a raw COMMIT and left that one aborted.
        Err(error) if is_aborted_transaction(&error) => {
            let error = handler::HandlerError::Transient(Box::new(AbortedTransaction));
            let error = unless_ended(&mut tx, error).await.map_err(database)?;
            let _ = tx.rollback().await;
            return Err(Failure::Handler(error));
        }
        Err(error) if is_refused(&error) => {
            let error = unless_ended(&mut tx, refused(error))
                .await
                .map_err(database)?;
            let _ = tx.rollback().await;
            return Err(Failure::Handler(error));
        }
        Err(error) => return Err(database(error)),
    };
    // A refused COMMIT (a deferred constraint, a serialization failure) rolled the batch back for sure:
    // it follows the retry policy ([`refused`]). Any other error may hide a commit.
    if let Err(error) = tx.commit().await {
        return Err(if is_refused(&error) {
            Failure::Handler(refused(error))
        } else {
            database(error)
        });
    }
    term.deadline = renewed;

    Ok(Delivered::Checkpointed)
}

/// At least once: the checkpoint follows the handler in its own transaction.
pub(super) async fn deliver_external(
    ctx: &ctx::Ctx,
    handler: &mut dyn handler::DynHandler,
    term: &mut lease::Term,
    batch: &batch::Batch,
) -> Result<Delivered, Failure> {
    let (handled, lease) = lease::renewing(ctx, term, handler.handle(batch)).await;
    if lease == lease::Lease::Lost {
        return Ok(Delivered::LostLease);
    }
    handled.map_err(Failure::Handler)?;

    let mut conn = ctx.pool.acquire().await.map_err(database)?;
    match ctx
        .checkpoint(&mut conn, term, batch.last_position())
        .await
        .map_err(database)?
    {
        checkpoint::Checkpoint::Moved(renewed) => {
            lease::renew(term, renewed);
            Ok(Delivered::Checkpointed)
        }
        checkpoint::Checkpoint::Refused => Ok(Delivered::Refused),
    }
}

pub(super) fn database(error: sqlx::Error) -> Failure {
    Failure::Database(error.into())
}

pub(crate) fn is_aborted_transaction(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|code| code == "25P02")
}

/// Whether the server answered the statement with an ERROR: it failed, and in a transaction block the
/// transaction can only roll back, while the session goes on. A FATAL error or a lost connection is not
/// refused: a COMMIT may have taken effect before it.
pub(super) fn is_refused(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.try_downcast_ref::<PgDatabaseError>())
        .is_some_and(|error| matches!(error.severity(), PgSeverity::Error))
}

/// The handler failure for an ERROR the server returned for `run_pg`'s checkpoint or COMMIT, which rolled the
/// batch back. Transient, so the batch is retried and the [`subscription::RetryPolicy`](crate::subscription::RetryPolicy) still stops a batch
/// that can never commit once its attempts run out: most such errors are not the batch's fault and pass (a
/// lock or statement timeout behind a lost COMMIT's row lock, a serialization failure, a read-only
/// transaction during a failover). Fatal for an integrity constraint violation (class 23, such as a deferred
/// unique constraint) or a data exception (class 22, such as a deferred trigger's cast) at the COMMIT: the
/// same batch fails the same way on every attempt.
pub(super) fn refused(error: sqlx::Error) -> handler::HandlerError {
    let error = pges_postgres::error::DbError::from(error);
    let never_commits = error
        .code()
        .is_some_and(|code| code.starts_with("23") || code.starts_with("22"));
    if never_commits {
        handler::HandlerError::Fatal(Box::new(error))
    } else {
        handler::HandlerError::Transient(Box::new(error))
    }
}

use sqlx::{Connection, PgConnection, Postgres, pool::PoolConnection};

use crate::{error, load, sql::statement, store};

use super::{
    AppendError, AppendResult, Outcome,
    classify::{Decision, decide, is_commit_key},
    prepare::{Prepared, SnapshotWrite, expected_code, out_of_order, result_of},
    retry::{LockWait, Retried, Retry, take_retry},
    stream_row::{category_mismatch, classify, lock_for_retry},
    to_i64,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Each statement commits on its own, so a failed statement leaves the connection usable.
    Autocommit,
    /// Inside a transaction: a failed statement aborts it.
    Transaction,
}

/// Appends on a pooled connection, retrying once on a new connection if the first is lost.
pub(super) async fn append_pooled(
    store: &store::Store,
    prepared: &mut Prepared,
    snapshot: Option<&SnapshotWrite>,
) -> Result<AppendResult, AppendError> {
    let mut retried = Retried::No;

    loop {
        let mut conn = store.inner.pool.acquire().await?;
        let result = match snapshot {
            None => append_on(store, &mut conn, prepared).await,
            Some(snapshot) => append_with_snapshot(store, &mut conn, prepared, snapshot).await,
        };

        match result {
            Err(AppendError::Database(error))
                if error.is_connection_loss() && retried == Retried::No =>
            {
                conn.close_on_drop();
                retried = Retried::Yes;
            }
            other => return other,
        }
    }
}

/// Appends and writes the snapshot in one transaction, on a connection outside a transaction.
pub(super) async fn append_with_snapshot(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut Prepared,
    snapshot: &SnapshotWrite,
) -> Result<AppendResult, AppendError> {
    let mut tx = conn.begin().await?;
    let result = append_in_transaction(store, &mut tx, prepared, Some(snapshot)).await;

    match result {
        Ok(result) => {
            tx.commit().await?;
            Ok(result)
        }
        Err(error @ (AppendError::DuplicateCommit(_) | AppendError::CommitIdSkew(_))) => {
            tx.rollback().await?;
            // In autocommit these lead to a lookup: the id may belong to an append that already committed.
            match decide(&classify(store, conn, prepared).await?, prepared) {
                Decision::Done(last) => Ok(result_of(prepared, last, Outcome::Deduplicated)),
                _ => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

/// Appends inside the caller's transaction, then writes the snapshot if one is given and the events were
/// written now.
pub(crate) async fn append_in_transaction(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut Prepared,
    snapshot: Option<&SnapshotWrite>,
) -> Result<AppendResult, AppendError> {
    let result = match attempt(store, conn, Mode::Transaction, prepared).await? {
        Attempt::Finished(result) => result,
        // A transaction never asks for the lock: it takes it itself.
        Attempt::NeedsLock => return Err(out_of_order(prepared)),
    };

    if let (Some(snapshot), Outcome::Appended) = (snapshot, result.outcome) {
        write_snapshot(store, conn, prepared, &result, snapshot).await?;
    }

    Ok(result)
}

async fn write_snapshot(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &Prepared,
    result: &AppendResult,
    snapshot: &SnapshotWrite,
) -> Result<(), AppendError> {
    let state = match &snapshot.state {
        Ok(state) => state.as_slice(),
        Err(error) => return Err(AppendError::SnapshotEncode(error.to_string().into())),
    };

    // Not save_snapshot's statement: the append's own row lock already orders this against delete_stream, so
    // the upsert skips the deleted check and the lock on streams that check takes (snapshot/insert.sql).
    store
        .inner
        .sql
        .snapshot_upsert
        .bind(statement::snapshot_upsert::Params {
            version: to_i64(result.last_version()),
            stream_id: prepared.stream_id.as_uuid(),
            commit_id: result.commit_id.as_uuid(),
            category_id: prepared.category.id.get(),
            state_version: snapshot.state_version,
            format: load::SNAPSHOT_FORMAT_JSON,
            state,
            min_distance: snapshot.min_distance,
        })
        .execute(conn)
        .await?;

    Ok(())
}

/// Runs an autocommit append and classifies a "no row" outcome, retrying where the table says so.
///
/// An append whose generated commit id fell behind the stream's last one runs again in a transaction that
/// locks the stream before choosing the new id, so the new id cannot fall behind again.
async fn append_on(
    store: &store::Store,
    conn: &mut PoolConnection<Postgres>,
    prepared: &mut Prepared,
) -> Result<AppendResult, AppendError> {
    match attempt(store, conn, Mode::Autocommit, prepared).await? {
        Attempt::Finished(result) => Ok(result),
        Attempt::NeedsLock => append_locked(store, conn, prepared).await,
    }
}

enum Attempt {
    Finished(AppendResult),
    /// A generated commit id fell behind in autocommit: the next run needs a transaction holding the lock.
    NeedsLock,
}

/// The statement and its classification, run again while the table says so. Inside a transaction a
/// generated commit id that fell behind is replaced under the stream's row lock; in autocommit the caller
/// does that.
async fn attempt(
    store: &store::Store,
    conn: &mut PgConnection,
    mode: Mode,
    prepared: &mut Prepared,
) -> Result<Attempt, AppendError> {
    loop {
        match run_append(store, conn, prepared).await {
            Ok(Some(last)) => {
                return Ok(Attempt::Finished(result_of(
                    prepared,
                    last,
                    Outcome::Appended,
                )));
            }
            Ok(None) => {}
            Err(error) => {
                return statement_failed(store, conn, mode, prepared, error)
                    .await
                    .map(Attempt::Finished);
            }
        }

        let classified = classify(store, conn, prepared).await?;
        match decide(&classified, prepared) {
            Decision::Done(last) => {
                return Ok(Attempt::Finished(result_of(
                    prepared,
                    last,
                    Outcome::Deduplicated,
                )));
            }
            Decision::Fail(error) => return Err(error),
            Decision::CategoryMismatch(category_id) => {
                return Err(category_mismatch(store, prepared, category_id).await);
            }
            Decision::Retry(Retry::NewCommitId) if mode == Mode::Autocommit => {
                return Ok(Attempt::NeedsLock);
            }
            Decision::Retry(Retry::NewCommitId) => {
                take_retry(prepared, Retry::NewCommitId, classified.version)?;
                lock_for_retry(
                    store,
                    conn,
                    prepared,
                    Retry::NewCommitId,
                    classified.last_commit_id,
                    LockWait::Wait,
                )
                .await?;
            }
            Decision::Retry(Retry::Rerun) => {
                take_retry(prepared, Retry::Rerun, classified.version)?;
            }
        }
    }
}

/// Runs an autocommit append again in a transaction that first locks the stream and moves the generated
/// commit id above the stream's last one.
async fn append_locked(
    store: &store::Store,
    conn: &mut PoolConnection<Postgres>,
    prepared: &mut Prepared,
) -> Result<AppendResult, AppendError> {
    take_retry(prepared, Retry::NewCommitId, None)?;
    let mut tx = conn.begin().await?;
    lock_for_retry(
        store,
        &mut tx,
        prepared,
        Retry::NewCommitId,
        None,
        LockWait::Wait,
    )
    .await?;

    let result = match attempt(store, &mut tx, Mode::Transaction, prepared).await {
        Ok(Attempt::Finished(result)) => result,
        // A transaction never asks for the lock: it takes it itself.
        Ok(Attempt::NeedsLock) => return Err(out_of_order(prepared)),
        Err(error) => return Err(error),
    };
    tx.commit().await?;

    Ok(result)
}

/// Maps an error from the append statement. In autocommit the connection is still usable, so a skewed or
/// duplicate commit id is first looked up: it may belong to an append that already committed.
async fn statement_failed(
    store: &store::Store,
    conn: &mut PgConnection,
    mode: Mode,
    prepared: &Prepared,
    error: sqlx::Error,
) -> Result<AppendResult, AppendError> {
    let mapped = match error::sqlstate(&error).as_deref() {
        Some("PGE01") => AppendError::CommitIdSkew(prepared.commit_id),
        Some("23505") if is_commit_key(&error) => AppendError::DuplicateCommit(prepared.commit_id),
        _ => return Err(error.into()),
    };
    if mode == Mode::Transaction {
        return Err(mapped);
    }

    match decide(&classify(store, conn, prepared).await?, prepared) {
        Decision::Done(last) => Ok(result_of(prepared, last, Outcome::Deduplicated)),
        _ => Err(mapped),
    }
}

async fn run_append(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &Prepared,
) -> Result<Option<i64>, sqlx::Error> {
    let row = store
        .inner
        .sql
        .append(prepared.stream_id.as_uuid())
        .bind(statement::append::Params {
            stream_id: prepared.stream_id.as_uuid(),
            category_id: prepared.category.id.get(),
            expected: expected_code(prepared.expected),
            event_count: prepared.event_count,
            format: prepared.format.code(),
            payload: prepared.payload.as_slice(),
            key: prepared.key.as_deref(),
            commit_id: prepared.commit_id.as_uuid(),
            max_clock_skew: store.inner.max_clock_skew,
        })
        .fetch_optional(conn)
        .await?;

    Ok(row.map(|row| row.last_version))
}

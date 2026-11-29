//! Appending to one stream: on a pooled connection, on the caller's, with a snapshot.

use sqlx::{Connection, PgConnection, Postgres, pool::PoolConnection};

use crate::{
    append,
    append::{classify, prepare, retry, stream_row},
    error,
    error::DbResult as _,
    load,
    sql::statement,
    store,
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
    prepared: &mut prepare::Prepared,
    snapshot: Option<&prepare::SnapshotWrite>,
) -> Result<append::AppendResult, append::AppendError> {
    let mut reconnect = retry::Reconnect::new();

    loop {
        let mut conn = store.inner.pool.acquire().await.db()?;
        let result = match snapshot {
            None => append_on(store, &mut conn, prepared).await,
            Some(snapshot) => append_with_snapshot(store, &mut conn, prepared, snapshot).await,
        };

        match result {
            Err(error) if reconnect.after(&error) => conn.close_on_drop(),
            other => return other,
        }
    }
}

/// Appends and writes the snapshot in one transaction, on a connection outside a transaction.
pub(super) async fn append_with_snapshot(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut prepare::Prepared,
    snapshot: &prepare::SnapshotWrite,
) -> Result<append::AppendResult, append::AppendError> {
    let mut tx = conn.begin().await.db()?;
    let result = append_in_transaction(store, &mut tx, prepared, Some(snapshot)).await;

    match result {
        Ok(result) => {
            fail_point!("append-before-commit");
            tx.commit().await.db()?;
            Ok(result)
        }
        Err(
            error
            @ (append::AppendError::DuplicateCommit(_) | append::AppendError::CommitIdSkew(_)),
        ) => {
            tx.rollback().await.db()?;
            // In autocommit these lead to a lookup: the id may belong to an append that already committed.
            match classify::decide(
                &stream_row::classify(store, conn, prepared).await.db()?,
                prepared,
            ) {
                classify::Decision::Done(last) => {
                    Ok(prepared.result(last, append::Outcome::Deduplicated))
                }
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
    prepared: &mut prepare::Prepared,
    snapshot: Option<&prepare::SnapshotWrite>,
) -> Result<append::AppendResult, append::AppendError> {
    let result = match attempt(store, conn, Mode::Transaction, prepared).await? {
        Attempt::Finished(result) => result,
        // A transaction never asks for the lock: it takes it itself.
        Attempt::NeedsLock => return Err(prepared.out_of_order()),
    };

    if let (Some(snapshot), append::Outcome::Appended) = (snapshot, result.outcome) {
        write_snapshot(store, conn, prepared, &result, snapshot).await?;
    }

    Ok(result)
}

async fn write_snapshot(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &prepare::Prepared,
    result: &append::AppendResult,
    snapshot: &prepare::SnapshotWrite,
) -> Result<(), append::AppendError> {
    let state = match &snapshot.state {
        Ok(state) => state.as_slice(),
        Err(error) => {
            return Err(append::AppendError::SnapshotEncode(
                error.to_string().into(),
            ));
        }
    };

    // Not save_snapshot's statement: the append's own row lock already orders this against delete_stream, so
    // the upsert skips the deleted check and the lock on streams that check takes (snapshot/insert.sql).
    store
        .inner
        .sql
        .snapshot
        .upsert
        .bind(statement::snapshot_upsert::Params {
            version: append::to_i64(result.last_version()),
            stream_id: prepared.stream_id.as_uuid(),
            commit_id: result.commit_id.as_uuid(),
            category_id: prepared.category.id.get(),
            state_version: snapshot.state_version,
            format: load::SNAPSHOT_FORMAT_JSON,
            state,
            min_distance: snapshot.min_distance,
        })
        .execute(conn)
        .await
        .db()?;

    Ok(())
}

/// Runs an autocommit append and classifies a "no row" outcome, retrying where the table says so.
///
/// An append whose generated commit id fell behind the stream's last one runs again in a transaction that
/// locks the stream before choosing the new id, so the new id cannot fall behind again.
async fn append_on(
    store: &store::Store,
    conn: &mut PoolConnection<Postgres>,
    prepared: &mut prepare::Prepared,
) -> Result<append::AppendResult, append::AppendError> {
    match attempt(store, conn, Mode::Autocommit, prepared).await? {
        Attempt::Finished(result) => Ok(result),
        Attempt::NeedsLock => append_locked(store, conn, prepared).await,
    }
}

enum Attempt {
    Finished(append::AppendResult),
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
    prepared: &mut prepare::Prepared,
) -> Result<Attempt, append::AppendError> {
    loop {
        match run_append(store, conn, prepared).await {
            Ok(Some(last)) => {
                return Ok(Attempt::Finished(
                    prepared.result(last, append::Outcome::Appended),
                ));
            }
            Ok(None) => {}
            Err(error) => {
                return statement_failed(store, conn, mode, prepared, error)
                    .await
                    .map(Attempt::Finished);
            }
        }

        let classified = stream_row::classify(store, conn, prepared).await.db()?;
        match classify::decide(&classified, prepared) {
            classify::Decision::Done(last) => {
                return Ok(Attempt::Finished(
                    prepared.result(last, append::Outcome::Deduplicated),
                ));
            }
            classify::Decision::Fail(error) => return Err(error),
            classify::Decision::CategoryMismatch(category_id) => {
                return Err(stream_row::category_mismatch(store, prepared, category_id).await);
            }
            classify::Decision::Retry(retry::Retry::NewCommitId) if mode == Mode::Autocommit => {
                return Ok(Attempt::NeedsLock);
            }
            classify::Decision::Retry(retry::Retry::NewCommitId) => {
                retry::take_retry(prepared, retry::Retry::NewCommitId, classified.version)?;
                stream_row::lock_for_retry(
                    store,
                    conn,
                    prepared,
                    retry::Retry::NewCommitId,
                    classified.last_commit_id,
                    retry::LockWait::Wait,
                )
                .await?;
            }
            classify::Decision::Retry(retry::Retry::Rerun) => {
                retry::take_retry(prepared, retry::Retry::Rerun, classified.version)?;
            }
        }
    }
}

/// Runs an autocommit append again in a transaction that first locks the stream and moves the generated
/// commit id above the stream's last one.
async fn append_locked(
    store: &store::Store,
    conn: &mut PoolConnection<Postgres>,
    prepared: &mut prepare::Prepared,
) -> Result<append::AppendResult, append::AppendError> {
    retry::take_retry(prepared, retry::Retry::NewCommitId, None)?;
    let mut tx = conn.begin().await.db()?;
    stream_row::lock_for_retry(
        store,
        &mut tx,
        prepared,
        retry::Retry::NewCommitId,
        None,
        retry::LockWait::Wait,
    )
    .await?;

    let result = match attempt(store, &mut tx, Mode::Transaction, prepared).await {
        Ok(Attempt::Finished(result)) => result,
        // A transaction never asks for the lock: it takes it itself.
        Ok(Attempt::NeedsLock) => return Err(prepared.out_of_order()),
        Err(error) => return Err(error),
    };
    fail_point!("append-before-commit");
    tx.commit().await.db()?;

    Ok(result)
}

/// Maps an error from the append statement. In autocommit the connection is still usable, so a skewed or
/// duplicate commit id is first looked up: it may belong to an append that already committed.
async fn statement_failed(
    store: &store::Store,
    conn: &mut PgConnection,
    mode: Mode,
    prepared: &prepare::Prepared,
    error: sqlx::Error,
) -> Result<append::AppendResult, append::AppendError> {
    let mapped = match classify::StatementError::of(&error) {
        classify::StatementError::CommitIdSkew => {
            append::AppendError::CommitIdSkew(prepared.commit_id)
        }
        classify::StatementError::DuplicateCommit => {
            append::AppendError::DuplicateCommit(prepared.commit_id)
        }
        classify::StatementError::LockNotAvailable | classify::StatementError::Other => {
            return Err(error::DbError::from(error).into());
        }
    };
    if mode == Mode::Transaction {
        return Err(mapped);
    }

    match classify::decide(
        &stream_row::classify(store, conn, prepared).await.db()?,
        prepared,
    ) {
        classify::Decision::Done(last) => Ok(prepared.result(last, append::Outcome::Deduplicated)),
        _ => Err(mapped),
    }
}

/// Runs the append statement: the stream's new version, or `None` when the append did not apply.
async fn run_append(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &prepare::Prepared,
) -> Result<Option<i64>, sqlx::Error> {
    let row = store
        .inner
        .sql
        .append
        .single(prepared.stream_id.as_uuid())
        .bind(statement::append::Params {
            stream_id: prepared.stream_id.as_uuid(),
            category_id: prepared.category.id.get(),
            expected: prepare::expected_code(prepared.expected),
            event_count: prepared.events.event_count,
            format: prepared.events.format.code(),
            payload: prepared.events.payload.as_slice(),
            key: prepared.key.as_deref(),
            commit_id: prepared.commit_id.as_uuid(),
            max_clock_skew: store.inner.max_clock_skew,
        })
        .fetch_optional(conn)
        .await?;

    Ok(row.map(|row| row.last_version))
}

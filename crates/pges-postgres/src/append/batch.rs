use sqlx::{Connection, PgConnection};
use uuid::Uuid;

use crate::{error, sql::statement, store};

use super::{
    AppendError, AppendResult, Outcome,
    classify::{Decision, decide},
    prepare::{Prepared, expected_code, out_of_order, result_of},
    retry::{Lock, LockWait, Retried, take_retry},
    stream_row::{category_mismatch, classify, lock_for_retry},
};

/// The outcome of a batch in a transaction.
enum Batch {
    Written(Vec<AppendResult>),
    /// A stream to retry is locked by another transaction; the batch must roll back and start over.
    Restart,
}

/// Appends a batch on a pooled connection in its own transaction, retrying once on a new connection if the
/// first is lost.
pub(super) async fn append_many_pooled(
    store: &store::Store,
    prepared: &mut [Prepared],
) -> Result<Vec<AppendResult>, AppendError> {
    let mut retried = Retried::No;

    loop {
        let mut conn = store.inner.pool.acquire().await?;
        let result = append_many_in_own_transaction(store, &mut conn, prepared).await;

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

/// Appends a batch in a transaction of its own, on a connection outside a transaction. A stream another
/// transaction holds starts the batch over in a new transaction.
pub(super) async fn append_many_in_own_transaction(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut [Prepared],
) -> Result<Vec<AppendResult>, AppendError> {
    loop {
        let mut tx = conn.begin_with(statement::BEGIN_MANY.sql()).await?;
        match append_many_on(store, &mut tx, prepared, LockWait::Skip).await? {
            Batch::Written(results) => {
                tx.commit().await?;
                return Ok(results);
            }
            Batch::Restart => tx.rollback().await?,
        }
    }
}

/// Appends a batch in the caller's transaction, with custom plans for its statements
/// (`append/plan_mode.sql`); the transaction's plan mode is put back afterwards.
pub(super) async fn append_many_with_custom_plans(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut [Prepared],
) -> Result<Vec<AppendResult>, AppendError> {
    let previous = set_plan_mode(store, conn, CUSTOM_PLANS).await?;

    let result = match append_many_on(store, conn, prepared, LockWait::Wait).await {
        Ok(Batch::Written(results)) => Ok(results),
        // Waiting for locks never asks for a restart.
        Ok(Batch::Restart) => Err(out_of_order(&prepared[0])),
        Err(error) => Err(error),
    };
    // After a failure the transaction may be aborted, and must be rolled back anyway: the batch's error is
    // the one to report.
    let restored = set_plan_mode(store, conn, &previous).await;

    let results = result?;
    restored?;
    Ok(results)
}

/// The `plan_cache_mode` an `append_many` runs its statements with: custom plans prune `streams` to the
/// batch's partitions whatever the statistics (`append/begin_many.sql`).
const CUSTOM_PLANS: &str = "force_custom_plan";

/// Sets `plan_cache_mode` until the transaction ends and returns the value it had.
async fn set_plan_mode(
    store: &store::Store,
    conn: &mut PgConnection,
    mode: &str,
) -> Result<String, sqlx::Error> {
    let row = store
        .inner
        .sql
        .plan_mode
        .bind(statement::plan_mode::Params { mode })
        .fetch_one(conn)
        .await?;

    Ok(row.previous)
}

/// Runs the batch statement, then classifies each stream it did not write. Streams that should be retried
/// are locked and sent again on their own; the rest of the batch is already written in the transaction.
///
/// The batch statement locks the streams that existed when it started in stream id order. A stream created
/// by another transaction after that is not locked, and locking it for the retry could deadlock. With
/// [`LockWait::Skip`] such a stream ends the attempt with [`Batch::Restart`]; every retry counts against the
/// stream's retries, so restarts are bounded.
async fn append_many_on(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut [Prepared],
    wait: LockWait,
) -> Result<Batch, AppendError> {
    let mut results: Vec<Option<AppendResult>> = vec![None; prepared.len()];
    let mut pending: Vec<usize> = (0..prepared.len()).collect();

    loop {
        let written = run_append_many(store, conn, prepared, &pending)
            .await
            .map_err(|error| batch_failed(prepared, &pending, error))?;
        for index in &pending {
            if let Some(last) = written.get(&prepared[*index].stream_id.as_uuid()) {
                results[*index] = Some(result_of(&prepared[*index], *last, Outcome::Appended));
            }
        }

        let mut retry = Vec::new();
        for index in pending {
            if results[index].is_some() {
                continue;
            }

            let entry = &mut prepared[index];
            let classified = classify(store, conn, entry).await?;
            match decide(&classified, entry) {
                Decision::Done(last) => {
                    results[index] = Some(result_of(entry, last, Outcome::Deduplicated));
                }
                Decision::Fail(error) => return Err(error),
                Decision::CategoryMismatch(category_id) => {
                    return Err(category_mismatch(store, entry, category_id).await);
                }
                Decision::Retry(next) => {
                    take_retry(entry, next, classified.version)?;
                    let lock =
                        lock_for_retry(store, conn, entry, next, classified.last_commit_id, wait)
                            .await?;
                    if lock == Lock::Busy {
                        return Ok(Batch::Restart);
                    }
                    retry.push(index);
                }
            }
        }

        if retry.is_empty() {
            return Ok(Batch::Written(results.into_iter().flatten().collect()));
        }
        pending = retry;
    }
}

/// Maps an error from the batch statement. The commit ids of one batch are generated together, so a skew
/// error applies to all of them; it names the first.
fn batch_failed(prepared: &[Prepared], pending: &[usize], error: sqlx::Error) -> AppendError {
    let first = pending.first().map(|index| prepared[*index].commit_id);

    match (error::sqlstate(&error).as_deref(), first) {
        (Some("PGE01"), Some(commit_id)) => AppendError::CommitIdSkew(commit_id),
        _ => error.into(),
    }
}

async fn run_append_many(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &[Prepared],
    indexes: &[usize],
) -> Result<std::collections::HashMap<Uuid, i64>, sqlx::Error> {
    let entries: Vec<&Prepared> = indexes.iter().map(|i| &prepared[*i]).collect();
    let stream_ids: Vec<Uuid> = entries.iter().map(|p| p.stream_id.as_uuid()).collect();
    let category_ids: Vec<i32> = entries.iter().map(|p| p.category.id.get()).collect();
    let expected: Vec<i64> = entries.iter().map(|p| expected_code(p.expected)).collect();
    let event_counts: Vec<i16> = entries.iter().map(|p| p.event_count).collect();
    let formats: Vec<i16> = entries.iter().map(|p| p.format.code()).collect();
    let payloads: Vec<&[u8]> = entries.iter().map(|p| p.payload.as_slice()).collect();
    let keys: Vec<Option<&str>> = entries.iter().map(|p| p.key.as_deref()).collect();
    let commit_ids: Vec<Uuid> = entries.iter().map(|p| p.commit_id.as_uuid()).collect();

    let rows = store
        .inner
        .sql
        .append_many
        .bind(statement::append_many::Params {
            stream_ids,
            category_ids,
            expected,
            event_counts,
            formats,
            payloads,
            keys,
            commit_ids,
            max_clock_skew: store.inner.max_clock_skew,
        })
        .fetch_all(conn)
        .await?;

    Ok(rows
        .into_iter()
        .map(|row| (row.stream_id, row.last_version))
        .collect())
}

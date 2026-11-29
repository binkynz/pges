//! Appending to several streams in one statement and one transaction.

use std::collections::{HashMap, HashSet};

use sqlx::{Connection, PgConnection};
use uuid::Uuid;

use pges_core::stream;

use crate::{
    append,
    append::{classify, prepare, retry, stream_row},
    error,
    error::DbResult as _,
    sql::statement,
    store,
};

/// The first stream that appears twice in a batch, in entry order.
pub(super) fn first_duplicate(
    streams: impl IntoIterator<Item = stream::StreamId>,
) -> Option<stream::StreamId> {
    let mut seen = HashSet::new();

    streams.into_iter().find(|id| !seen.insert(*id))
}

/// The outcome of a batch in a transaction.
enum Batch {
    Written(Vec<append::AppendResult>),
    /// A stream to retry is locked by another transaction; the batch must roll back and start over.
    Restart,
}

/// Appends a batch on a pooled connection in its own transaction, retrying once on a new connection if the
/// first is lost.
pub(super) async fn append_many_pooled(
    store: &store::Store,
    prepared: &mut [prepare::Prepared],
) -> Result<Vec<append::AppendResult>, append::AppendError> {
    let mut reconnect = retry::Reconnect::new();

    loop {
        let mut conn = store.inner.pool.acquire().await.db()?;
        let result = append_many_in_own_transaction(store, &mut conn, prepared).await;

        match result {
            Err(error) if reconnect.after(&error) => conn.close_on_drop(),
            other => return other,
        }
    }
}

/// Appends a batch in a transaction of its own, on a connection outside a transaction. A stream another
/// transaction holds starts the batch over in a new transaction.
pub(super) async fn append_many_in_own_transaction(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut [prepare::Prepared],
) -> Result<Vec<append::AppendResult>, append::AppendError> {
    loop {
        let mut tx = conn.begin_with(statement::BEGIN_MANY.sql()).await.db()?;
        match append_many_on(store, &mut tx, prepared, retry::LockWait::Skip).await? {
            Batch::Written(results) => {
                fail_point!("append-before-commit");
                tx.commit().await.db()?;
                return Ok(results);
            }
            Batch::Restart => tx.rollback().await.db()?,
        }
    }
}

/// Appends a batch in the caller's transaction, with custom plans for its statements
/// (`append/plan_mode.sql`); the transaction's plan mode is put back afterwards.
pub(super) async fn append_many_with_custom_plans(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut [prepare::Prepared],
) -> Result<Vec<append::AppendResult>, append::AppendError> {
    let previous = set_plan_mode(store, conn, CUSTOM_PLANS).await.db()?;

    let result = match append_many_on(store, conn, prepared, retry::LockWait::Wait).await {
        Ok(Batch::Written(results)) => Ok(results),
        // Waiting for locks never asks for a restart.
        Ok(Batch::Restart) => Err(prepared[0].out_of_order()),
        Err(error) => Err(error),
    };
    // After a failure the transaction may be aborted, and must be rolled back anyway: the batch's error is
    // the one to report.
    let restored = set_plan_mode(store, conn, &previous).await;

    let results = result?;
    restored.db()?;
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
        .append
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
/// [`retry::LockWait::Skip`] such a stream ends the attempt with [`Batch::Restart`]; every retry counts against the
/// stream's retries, so restarts are bounded.
async fn append_many_on(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut [prepare::Prepared],
    wait: retry::LockWait,
) -> Result<Batch, append::AppendError> {
    let mut results: Vec<Option<append::AppendResult>> = vec![None; prepared.len()];
    let mut pending: Vec<usize> = (0..prepared.len()).collect();

    loop {
        let written = run_append_many(store, conn, prepared, &pending)
            .await
            .map_err(|error| batch_failed(prepared, &pending, error))?;
        for index in &pending {
            if let Some(last) = written.get(&prepared[*index].stream_id.as_uuid()) {
                results[*index] = Some(prepared[*index].result(*last, append::Outcome::Appended));
            }
        }

        let mut retry = Vec::new();
        for index in pending {
            if results[index].is_some() {
                continue;
            }

            let entry = &mut prepared[index];
            let classified = stream_row::classify(store, conn, entry).await.db()?;
            match classify::decide(&classified, entry) {
                classify::Decision::Done(last) => {
                    results[index] = Some(entry.result(last, append::Outcome::Deduplicated));
                }
                classify::Decision::Fail(error) => return Err(error),
                classify::Decision::CategoryMismatch(category_id) => {
                    return Err(stream_row::category_mismatch(store, entry, category_id).await);
                }
                classify::Decision::Retry(next) => {
                    retry::take_retry(entry, next, classified.version)?;
                    let lock = stream_row::lock_for_retry(
                        store,
                        conn,
                        entry,
                        next,
                        classified.last_commit_id,
                        wait,
                    )
                    .await?;
                    if lock == retry::Lock::Busy {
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
/// error applies to all of them; it names the first. A duplicate commit id names the entry whose id the
/// unique violation's key holds; without the key (a role that may not read it) the error stays as it is.
fn batch_failed(
    prepared: &[prepare::Prepared],
    pending: &[usize],
    error: sqlx::Error,
) -> append::AppendError {
    let first = pending.first().map(|index| prepared[*index].commit_id);

    match (classify::StatementError::of(&error), first) {
        (classify::StatementError::CommitIdSkew, Some(commit_id)) => {
            append::AppendError::CommitIdSkew(commit_id)
        }
        (classify::StatementError::DuplicateCommit, _) => {
            let duplicate = error::detail(&error).and_then(|key| {
                pending
                    .iter()
                    .map(|index| prepared[*index].commit_id)
                    .find(|commit_id| key.contains(&commit_id.to_string()))
            });
            match duplicate {
                Some(commit_id) => append::AppendError::DuplicateCommit(commit_id),
                None => error::DbError::from(error).into(),
            }
        }
        _ => error::DbError::from(error).into(),
    }
}

/// Runs the batch statement for the entries at `indexes`: the new version of each stream it wrote.
async fn run_append_many(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &[prepare::Prepared],
    indexes: &[usize],
) -> Result<HashMap<Uuid, i64>, sqlx::Error> {
    let entries: Vec<&prepare::Prepared> = indexes.iter().map(|i| &prepared[*i]).collect();
    let stream_ids: Vec<Uuid> = entries.iter().map(|p| p.stream_id.as_uuid()).collect();
    let category_ids: Vec<i32> = entries.iter().map(|p| p.category.id.get()).collect();
    let expected: Vec<i64> = entries
        .iter()
        .map(|p| prepare::expected_code(p.expected))
        .collect();
    let event_counts: Vec<i16> = entries.iter().map(|p| p.events.event_count).collect();
    let formats: Vec<i16> = entries.iter().map(|p| p.events.format.code()).collect();
    let payloads: Vec<&[u8]> = entries
        .iter()
        .map(|p| p.events.payload.as_slice())
        .collect();
    let keys: Vec<Option<&str>> = entries.iter().map(|p| p.key.as_deref()).collect();
    let commit_ids: Vec<Uuid> = entries.iter().map(|p| p.commit_id.as_uuid()).collect();

    let rows = store
        .inner
        .sql
        .append
        .many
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

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        /// A batch's first repeated stream is the first entry whose stream an earlier entry named.
        #[test]
        fn the_first_repeat_is_found(picks in proptest::collection::vec(0_usize..6, 0..12)) {
            let ids: Vec<stream::StreamId> = (0..6).map(|_| stream::StreamId::new_v7()).collect();
            let streams: Vec<stream::StreamId> = picks.iter().map(|i| ids[*i]).collect();

            let expected = streams
                .iter()
                .enumerate()
                .find(|(at, id)| streams[..*at].contains(id))
                .map(|(_, id)| *id);
            prop_assert_eq!(first_duplicate(streams.iter().copied()), expected);
        }
    }
}

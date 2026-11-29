//! The statements an append runs on its stream's row after the append statement returned no row: the
//! classification query and the row lock a retry takes.

use sqlx::PgConnection;
use uuid::Uuid;

use pges_core::category;

use crate::{
    append,
    append::{classify, commit_id, prepare, retry},
    error, read,
    sql::statement,
    store,
};

/// Locks the stream's row before the append runs again and, for [`retry::Retry::NewCommitId`], replaces the
/// generated commit id with one above the stream's last commit id. The lock lasts until the transaction
/// ends, so no other append can move the stream past the new id. `seen` is the last commit id the
/// classification read, used when the row is not locked.
///
/// With [`retry::LockWait::Skip`] a row another transaction holds is not waited for: the result is
/// [`retry::Lock::Busy`], and the commit id is moved above `seen`. The transaction may then be aborted (the lock
/// timed out), so the caller must roll it back.
pub(super) async fn lock_for_retry(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &mut prepare::Prepared,
    retry: retry::Retry,
    seen: Option<Uuid>,
    wait: retry::LockWait,
) -> Result<retry::Lock, append::AppendError> {
    let sql = match wait {
        retry::LockWait::Wait => &store.inner.sql.append.lock_stream,
        retry::LockWait::Skip => &store.inner.sql.append.try_lock_stream,
    };
    let locked = match sql
        .bind(statement::lock_stream::Params {
            stream_id: prepared.stream_id.as_uuid(),
        })
        .fetch_optional(&mut *conn)
        .await
    {
        Ok(row) => row.map(|row| row.last_commit_id),
        // append/try_lock_stream.sql bounds the one wait SKIP LOCKED does not prevent with lock_timeout.
        Err(error)
            if wait == retry::LockWait::Skip
                && classify::StatementError::of(&error)
                    == classify::StatementError::LockNotAvailable =>
        {
            None
        }
        Err(error) => return Err(error::DbError::from(error).into()),
    };

    if retry == retry::Retry::NewCommitId
        && let Some(last) = locked.or(seen)
    {
        let recent = commit_id::recent_last_commit(store::duration(store.inner.max_clock_skew));
        prepared.commit_id = commit_id::commit_id_above(last, recent);
    }

    Ok(match (wait, locked) {
        (retry::LockWait::Skip, None) => retry::Lock::Busy,
        _ => retry::Lock::Held,
    })
}

/// Runs `append/classify.sql`, which reads why the append statement returned no row.
pub(super) async fn classify(
    store: &store::Store,
    conn: &mut PgConnection,
    prepared: &prepare::Prepared,
) -> Result<classify::Classified, sqlx::Error> {
    let row = store
        .inner
        .sql
        .append
        .classify
        .bind(statement::classify::Params {
            stream_id: prepared.stream_id.as_uuid(),
            category_id: prepared.category.id.get(),
            commit_id: prepared.commit_id.as_uuid(),
        })
        .fetch_one(conn)
        .await?;

    Ok(classify::Classified {
        version: row.version,
        state: row.state,
        category_id: row.category_id.map(category::CategoryId::new),
        last_commit_id: row.last_commit_id,
        done: row.done,
    })
}

/// The error for a stream in the category `category_id`, which is not the events' one.
pub(super) async fn category_mismatch(
    store: &store::Store,
    prepared: &prepare::Prepared,
    category_id: category::CategoryId,
) -> append::AppendError {
    match store.category_by_id(&mut read::On::Pool, category_id).await {
        Ok(Some(stream_category)) => append::AppendError::CategoryMismatch {
            stream_id: prepared.stream_id,
            stream_category: stream_category.name,
            event_category: prepared.category.name,
        },
        // Categories are never deleted, so the id is always found.
        Ok(None) => append::AppendError::UnknownCategory(prepared.category.name),
        Err(error) => error::DbError::from(error).into(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sqlx::{Connection, Executor};

    use pges_core::{stream, version};

    use super::*;
    use crate::append::{
        prepare::{CommitIdOrigin, prepared},
        retry::{Lock, LockWait, Retry},
    };

    /// The lock a pooled batch takes for a retry never waits for another transaction, even when the row's
    /// updater commits while the statement locks it: PostgreSQL then locks the newer row version and waits
    /// for its holder whatever SKIP LOCKED says (`heap_lock_updated_tuple`). Here batches hold `second` and
    /// lock `first` for a retry, while other transactions lock both in stream id order and updates keep
    /// moving `first` on; a wait closes a cycle, which the deadlock detector reports. The race is narrow, so
    /// a run without the timeout in `append/try_lock_stream.sql` fails only some of the time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn the_retry_lock_of_a_batch_never_waits() -> anyhow::Result<()> {
        const TASKS: usize = 24;
        const RUN: Duration = Duration::from_secs(4);

        let db = pges_testing::TestDb::new().await?;
        let name = pges_core::store_name!("retry_lock");
        let mut conn = db.connect().await?;
        pges_testing::create_store(
            &mut conn,
            &name,
            &pges_testing::definition(Default::default()),
        )
        .await?;
        let mut ids = [Uuid::now_v7(), Uuid::now_v7()];
        ids.sort();
        let [first, second] = ids;
        for id in ids {
            sqlx::query(
                "INSERT INTO retry_lock.streams
                   (version, stream_id, first_commit_id, last_commit_id, category_id)
                 VALUES (1, $1, $1, $1, 1)",
            )
            .bind(id)
            .execute(&mut conn)
            .await?;
        }
        let pool = db.pool().await?;
        let store = store::Store::open(pool.clone(), store::StoreConfig::new(name)).await?;
        let mut entry = prepared(version::ExpectedVersion::Any, CommitIdOrigin::Generated);
        entry.stream_id = stream::StreamId::from_uuid(first);

        // The rest of the transaction keeps its lock_timeout.
        let mut tx = conn.begin().await?;
        tx.execute("SET LOCAL lock_timeout = '7s'").await?;
        let lock = lock_for_retry(
            &store,
            &mut tx,
            &mut entry,
            Retry::Rerun,
            None,
            LockWait::Skip,
        )
        .await?;
        let timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&mut *tx)
            .await?;
        tx.rollback().await?;
        conn.close().await?;
        assert_eq!(lock, Lock::Held);
        assert_eq!(timeout, "7s");

        let deadline = tokio::time::Instant::now() + RUN;
        let mut tasks: Vec<tokio::task::JoinHandle<anyhow::Result<()>>> = Vec::new();
        for _ in 0..TASKS {
            let mut conn = db.connect().await?;
            let store = store.clone();
            let mut entry = prepared(version::ExpectedVersion::Any, CommitIdOrigin::Generated);
            entry.stream_id = stream::StreamId::from_uuid(first);
            tasks.push(tokio::spawn(async move {
                // xorshift64, seeded from the random bits of a UUIDv7.
                let mut seed = (Uuid::now_v7().as_u128() as u64) | 1;
                while tokio::time::Instant::now() < deadline {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    match seed % 10 {
                        0..4 => {
                            sqlx::query(
                                "UPDATE retry_lock.streams SET version = version + 1
                                 WHERE stream_id = $1",
                            )
                            .bind(first)
                            .execute(&mut conn)
                            .await?;
                        }
                        // As a batch's `locked` step.
                        4..7 => {
                            let mut tx = conn.begin().await?;
                            sqlx::query(
                                "SELECT 1 FROM retry_lock.streams WHERE stream_id IN ($1, $2)
                                 ORDER BY stream_id FOR UPDATE",
                            )
                            .bind(first)
                            .bind(second)
                            .execute(&mut *tx)
                            .await?;
                            tx.commit().await?;
                        }
                        // As a pooled batch that retries `first`.
                        _ => {
                            let mut tx = conn.begin().await?;
                            sqlx::query(
                                "SELECT 1 FROM retry_lock.streams WHERE stream_id = $1 FOR UPDATE",
                            )
                            .bind(second)
                            .execute(&mut *tx)
                            .await?;
                            let lock = lock_for_retry(
                                &store,
                                &mut tx,
                                &mut entry,
                                Retry::Rerun,
                                None,
                                LockWait::Skip,
                            )
                            .await?;
                            match lock {
                                Lock::Held => tx.commit().await?,
                                Lock::Busy => tx.rollback().await?,
                            }
                        }
                    }
                }

                Ok(())
            }));
        }
        for task in tasks {
            task.await??;
        }

        pool.close().await;
        db.cleanup().await
    }
}

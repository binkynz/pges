//! Crashes at the append's fail point (feature `failpoints`): `append-before-commit`, after an append in a
//! transaction of its own wrote its rows and before its `COMMIT`. The point panics the appending task once,
//! as a process dying there would, and the task's pool closes. Nothing of the append is left, and a retry with
//! the same commit id appends it once.
//!
//! Fail points are global to the process, so the tests in this file run one at a time.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use anyhow::{Result, ensure};
use sqlx::PgPool;
use tokio::sync::Mutex;

use pges_core::{commit, stream, version};
use pges_postgres::{append, command, store};

use common::{BusyJob, Fixture, Job, JobEvent};

const POINT: &str = "append-before-commit";

/// Fail points are process-wide: one test configures them at a time.
static SERIAL: Mutex<()> = Mutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_an_append_with_a_snapshot_commits_leaves_nothing() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    let events = vec![JobEvent::created("crashed")];
    let state = Job {
        titles: vec!["crashed".to_owned()],
        assignments: 0,
    };

    let crashed = crash(&f, {
        let events = events.clone();
        let state = state.clone();
        move |store| async move {
            store
                .append(id, version::ExpectedVersion::NoStream, &events)
                .commit_id(commit_id)
                .snapshot_after(&state)
                .await
                .map(|_| ())
        }
    })
    .await?;
    ensure!(crashed, "the append never reached {POINT}");
    ensure!(
        count(&f.pool, "commits", id).await? == 0,
        "a commit is left"
    );
    ensure!(
        count(&f.pool, "snapshots", id).await? == 0,
        "a snapshot is left"
    );

    let retried = f
        .store
        .append(id, version::ExpectedVersion::NoStream, &events)
        .commit_id(commit_id)
        .snapshot_after(&state)
        .await?;
    ensure!(retried.outcome == append::Outcome::Appended);
    let again = f
        .store
        .append(id, version::ExpectedVersion::NoStream, &events)
        .commit_id(commit_id)
        .snapshot_after(&state)
        .await?;
    ensure!(again.outcome == append::Outcome::Deduplicated);
    ensure!(count(&f.pool, "commits", id).await? == 1);
    ensure!(count(&f.pool, "snapshots", id).await? == 1);

    f.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_a_batch_commits_leaves_none_of_it() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let (a, b) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    let events = vec![JobEvent::created("batch"), JobEvent::assigned()];

    let crashed = crash(&f, {
        let events = events.clone();
        move |store| async move {
            store
                .append_many([
                    append::AppendEntry::new(a, version::ExpectedVersion::NoStream, &events),
                    append::AppendEntry::new(b, version::ExpectedVersion::NoStream, &events),
                ])
                .await
                .map(|_| ())
        }
    })
    .await?;
    ensure!(crashed, "the batch never reached {POINT}");
    for id in [a, b] {
        ensure!(
            count(&f.pool, "commits", id).await? == 0,
            "a commit is left"
        );
    }

    let results = f
        .store
        .append_many([
            append::AppendEntry::new(a, version::ExpectedVersion::NoStream, &events),
            append::AppendEntry::new(b, version::ExpectedVersion::NoStream, &events),
        ])
        .await?;
    ensure!(
        results
            .iter()
            .all(|r| r.outcome == append::Outcome::Appended)
    );
    for id in [a, b] {
        ensure!(count(&f.pool, "commits", id).await? == 1);
    }

    f.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_run_again_after_a_crash_before_its_commit_appends_once() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    // A command with snapshots appends in a transaction of its own, so it reaches the fail point.
    let assign = |_: &BusyJob| Ok::<_, std::convert::Infallible>(vec![JobEvent::assigned()]);

    let crashed = crash(&f, move |store| async move {
        match store
            .handle(id, assign)
            .commit_id(commit_id)
            .snapshots()
            .await
        {
            Ok(_) => Ok(()),
            Err(command::HandleError::Append(error)) => Err(error),
            Err(error) => panic!("{error:?}"),
        }
    })
    .await?;
    ensure!(crashed, "the command never reached {POINT}");

    for outcome in [append::Outcome::Appended, append::Outcome::Deduplicated] {
        let handled = f
            .store
            .handle(id, assign)
            .commit_id(commit_id)
            .snapshots()
            .await?;
        let command::Handled::Committed { result, .. } = handled else {
            panic!("not committed: {handled:?}");
        };
        ensure!(result.outcome == outcome && result.commit_id == commit_id);
    }
    ensure!(count(&f.pool, "commits", id).await? == 1);

    f.finish().await
}

/// Runs `append` on a store with a pool of its own, on a task, with the fail point set to panic once, then
/// closes that pool as a dead process's connections would close. `true` if the task crashed.
async fn crash<F, Fut>(f: &Fixture, append: F) -> Result<bool>
where
    F: FnOnce(store::Store) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), append::AppendError>> + Send,
{
    let pool = f.db.pool().await?;
    let store =
        store::Store::open(pool.clone(), store::StoreConfig::new(common::STORE_NAME)).await?;
    store.register::<JobEvent>().await?;

    fail::cfg(POINT, "1*panic->off").map_err(anyhow::Error::msg)?;
    let joined = tokio::spawn(async move { append(store).await }).await;
    fail::remove(POINT);
    pool.close().await;

    match joined {
        Err(error) if error.is_panic() => Ok(true),
        Err(error) => Err(error.into()),
        Ok(result) => {
            result?;
            Ok(false)
        }
    }
}

async fn count(pool: &PgPool, table: &str, id: stream::StreamId) -> Result<i64> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM es.{table} WHERE stream_id = $1"
    )))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?)
}

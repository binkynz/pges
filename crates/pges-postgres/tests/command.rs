//! Commands: load, decide, append, and load and decide again after a version conflict.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    fmt,
    future::IntoFuture,
    num::NonZeroU32,
    sync::{
        Arc, Barrier,
        atomic::{AtomicU32, Ordering},
    },
};

use anyhow::{Result, ensure};
use futures_util::TryStreamExt;
use sqlx::PgPool;

use pges_core::{commit, stream, version};
use pges_postgres::{append, command, store, unit_of_work};

use common::{BusyJob, Fixture, Job, JobEvent, v};

/// The job takes no more commands.
#[derive(Debug, PartialEq)]
struct Closed;

impl fmt::Display for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the job is closed")
    }
}

impl std::error::Error for Closed {}

/// Creates a job on a new stream, or assigns it when it exists.
fn create_or_assign(job: &Job) -> Result<Vec<JobEvent>, Closed> {
    if job.titles.is_empty() {
        Ok(vec![JobEvent::created("new")])
    } else {
        Ok(vec![JobEvent::assigned()])
    }
}

#[tokio::test]
async fn a_command_appends_what_decide_returns_at_the_loaded_version() -> Result<()> {
    let f = Fixture::new().await?;
    let id = stream::StreamId::new_v7();

    let created = f.store.handle(id, create_or_assign).await?;
    let command::Handled::Committed { result, events } = created else {
        panic!("nothing was appended: {created:?}");
    };
    ensure!(result.outcome == append::Outcome::Appended);
    ensure!(result.versions == (v(1)..=v(1)));
    ensure!(matches!(events.as_slice(), [JobEvent::Created(_)]));

    let assigned = f.store.handle(id, create_or_assign).await?;
    ensure!(assigned.version() == Some(v(2)), "{assigned:?}");

    let job = f.store.load::<Job>(id).await?;
    ensure!(job.state().titles == ["new"] && job.state().assignments == 1);

    f.finish().await
}

#[tokio::test]
async fn a_command_that_decides_nothing_appends_nothing() -> Result<()> {
    let f = Fixture::new().await?;
    let id = stream::StreamId::new_v7();
    f.store.handle(id, create_or_assign).await?;

    let handled = f
        .store
        .handle(id, |_: &Job| Ok::<_, Closed>(Vec::new()))
        .await?;
    ensure!(
        handled
            == command::Handled::Unchanged {
                version: Some(v(1))
            },
        "{handled:?}"
    );
    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(1)));

    f.finish().await
}

#[tokio::test]
async fn a_rejected_command_appends_nothing() -> Result<()> {
    let f = Fixture::new().await?;
    let id = stream::StreamId::new_v7();

    let rejected = f
        .store
        .handle(id, |_: &Job| Err::<Vec<JobEvent>, _>(Closed))
        .await;
    ensure!(
        matches!(rejected, Err(command::HandleError::Rejected(Closed))),
        "{rejected:?}"
    );
    ensure!(f.store.load::<Job>(id).await?.version().is_none());

    f.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commands_on_one_stream_are_all_appended_after_conflicts() -> Result<()> {
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();
    f.store.handle(id, create_or_assign).await?;

    // Every command decides on the same version before any appends, so all but one conflict at least once.
    const COMMANDS: usize = 3;
    let barrier = Arc::new(Barrier::new(COMMANDS));
    let decisions = Arc::new(AtomicU32::new(0));
    let mut tasks = Vec::new();
    for _ in 0..COMMANDS {
        let store = f.store.clone();
        let barrier = barrier.clone();
        let decisions = decisions.clone();
        tasks.push(tokio::spawn(async move {
            let mut first = true;
            store
                .handle(id, move |job: &Job| {
                    decisions.fetch_add(1, Ordering::SeqCst);
                    if std::mem::take(&mut first) {
                        tokio::task::block_in_place(|| barrier.wait());
                    }
                    create_or_assign(job)
                })
                .await
        }));
    }
    let mut versions = Vec::new();
    for task in tasks {
        let handled = task.await??;
        ensure!(
            matches!(&handled, command::Handled::Committed { result, .. }
                if result.outcome == append::Outcome::Appended),
            "{handled:?}"
        );
        versions.extend(handled.version());
    }
    versions.sort();

    ensure!(versions == [v(2), v(3), v(4)], "{versions:?}");
    ensure!(
        decisions.load(Ordering::SeqCst) >= 4,
        "no command was decided again after a conflict"
    );
    let read: Vec<_> = f
        .store
        .read_stream::<JobEvent>(id, version::Version::FIRST)
        .map_ok(|event| event.version)
        .try_collect()
        .await?;
    ensure!(read == [v(1), v(2), v(3), v(4)], "{read:?}");
    let job = f.store.load::<Job>(id).await?;
    ensure!(job.state().assignments == 3);

    f.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_that_conflicts_on_every_attempt_fails_after_the_last() -> Result<()> {
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();
    f.store.handle(id, create_or_assign).await?;

    let mut decisions = 0;
    let store = f.store.clone();
    let handled = f
        .store
        .handle(id, |job: &Job| {
            decisions += 1;
            interfere(&store, id);
            create_or_assign(job)
        })
        .retry(command::RetryPolicy::new(NonZeroU32::new(3).unwrap()))
        .await;

    let Err(command::HandleError::Conflict {
        stream_id,
        attempts,
        source: append::AppendError::Conflict { .. },
    }) = handled
    else {
        panic!("expected a conflict: {handled:?}");
    };
    ensure!(stream_id == id && attempts.get() == 3 && decisions == 3);
    // Only the interfering appends are in the stream.
    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(4)));

    f.finish().await
}

#[tokio::test]
async fn a_command_run_again_with_its_commit_id_returns_the_stored_commit() -> Result<()> {
    let f = Fixture::new().await?;
    let id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();

    // The first run appended, but its caller saw an error with an unknown outcome.
    let first = f
        .store
        .handle(id, create_or_assign)
        .commit_id(commit_id)
        .await?;
    // Later commands appended after it.
    f.store.handle(id, create_or_assign).await?;

    let again = f
        .store
        .handle(id, |_: &Job| -> Result<Vec<JobEvent>, Closed> {
            panic!("decide ran for a command already appended")
        })
        .commit_id(commit_id)
        .await?;
    let (
        command::Handled::Committed { result, events },
        command::Handled::Committed {
            result: first_result,
            events: first_events,
        },
    ) = (again, first)
    else {
        panic!("not committed");
    };
    ensure!(result.outcome == append::Outcome::Deduplicated);
    ensure!(result.commit_id == commit_id && result.versions == first_result.versions);
    ensure!(events == first_events);
    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(2)));

    f.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_whose_commit_id_another_run_appended_first_returns_that_run() -> Result<()> {
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();

    // The other run commits between this run's load and its append, with other events.
    let store = f.store.clone();
    let handled = f
        .store
        .handle(id, |_: &Job| {
            run_blocking(
                store
                    .handle(id, |_: &Job| {
                        Ok::<_, Closed>(vec![JobEvent::created("other run")])
                    })
                    .commit_id(commit_id)
                    .into_future(),
            )
            .unwrap();
            Ok::<_, Closed>(vec![JobEvent::created("this run"), JobEvent::assigned()])
        })
        .commit_id(commit_id)
        .await?;

    let command::Handled::Committed { result, events } = handled else {
        panic!("not committed: {handled:?}");
    };
    ensure!(result.outcome == append::Outcome::Deduplicated);
    ensure!(result.versions == (v(1)..=v(1)));
    ensure!(events == [JobEvent::created("other run")], "{events:?}");
    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(1)));

    f.finish().await
}

#[tokio::test]
async fn a_commit_id_behind_the_stream_and_not_in_it_fails_without_deciding() -> Result<()> {
    let f = Fixture::new().await?;
    let id = stream::StreamId::new_v7();
    let commit_id = commit::CommitId::generate();
    f.store.handle(id, create_or_assign).await?;

    let handled = f
        .store
        .handle(id, |_: &Job| -> Result<Vec<JobEvent>, Closed> {
            panic!("decide ran for a commit id that can no longer append")
        })
        .commit_id(commit_id)
        .await;
    ensure!(
        matches!(
            handled,
            Err(command::HandleError::Append(
                append::AppendError::CommitIdOutOfOrder { .. }
            ))
        ),
        "{handled:?}"
    );

    f.finish().await
}

#[tokio::test]
async fn a_command_in_a_unit_of_work_appends_only_when_it_commits() -> Result<()> {
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();

    let mut uow = f.store.begin().await?;
    let handled = uow.handle(id, create_or_assign).await?;
    ensure!(handled.version() == Some(v(1)));
    uow.rollback().await?;
    ensure!(f.store.load::<Job>(id).await?.version().is_none());

    let mut uow = f.store.begin().await?;
    uow.handle(id, create_or_assign).await?;
    uow.commit().await?;
    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(1)));

    let mut conn = f.pool.acquire().await?;
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    let mut wrapped = unit_of_work::UnitOfWork::wrap(&f.store, &mut tx);
    wrapped.handle(id, create_or_assign).await?;
    wrapped.finish().await?;
    tx.rollback().await?;
    drop(conn);
    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(1)));

    f.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conflict_in_a_unit_of_work_is_retried_and_leaves_it_usable() -> Result<()> {
    let f = Fixture::new().await?;
    f.store.register::<JobEvent>().await?;
    let id = stream::StreamId::new_v7();
    f.store.handle(id, create_or_assign).await?;

    let store = f.store.clone();
    let mut first = true;
    let mut uow = f.store.begin().await?;
    let handled = uow
        .handle(id, |job: &Job| {
            if std::mem::take(&mut first) {
                interfere(&store, id);
            }
            create_or_assign(job)
        })
        .await?;
    ensure!(handled.version() == Some(v(3)), "{handled:?}");
    uow.commit().await?;

    ensure!(f.store.load::<Job>(id).await?.version() == Some(v(3)));

    f.finish().await
}

#[tokio::test]
async fn a_command_with_snapshots_loads_from_and_writes_them() -> Result<()> {
    let f = Fixture::new().await?;
    let id = stream::StreamId::new_v7();
    let assign = |_: &BusyJob| Ok::<_, Closed>(vec![JobEvent::assigned()]);

    for _ in 0..3 {
        f.store.handle(id, assign).snapshots().await?;
    }
    // The third load replayed two events, too few for a snapshot: the third append wrote it.
    ensure!(snapshot_version(&f.pool, id).await? == Some(3));

    f.store.handle(id, assign).snapshots().await?;
    ensure!(snapshot_version(&f.pool, id).await? == Some(3));
    let job = f.store.load_snapshotted::<BusyJob>(id).await?;
    ensure!(job.state().events == 4 && job.version() == Some(v(4)));

    f.finish().await
}

/// Appends to `id` from inside a `decide`, so the command's append conflicts.
fn interfere(store: &store::Store, id: stream::StreamId) {
    run_blocking(
        store
            .append(id, version::ExpectedVersion::Any, &[JobEvent::assigned()])
            .into_future(),
    )
    .unwrap();
}

/// Runs a future to completion from synchronous code on a multi-threaded runtime.
fn run_blocking<T>(future: impl Future<Output = T>) -> T {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(future))
}

async fn snapshot_version(pool: &PgPool, id: stream::StreamId) -> Result<Option<i64>> {
    Ok(
        sqlx::query_scalar("SELECT version FROM es.snapshots WHERE stream_id = $1")
            .bind(id.as_uuid())
            .fetch_optional(pool)
            .await?,
    )
}

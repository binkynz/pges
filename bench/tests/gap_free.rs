//! The gap-free benchmark's table arms are tail-safe in the interleavings that break naive designs: a reader
//! never passes a commit that can still appear behind its cursor.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use sqlx::{Executor, PgConnection, PgPool};
use uuid::Uuid;

use pges::postgres::sql::{template, typed};
use pges_bench::{gap_free, sql::statement};

/// How long a read waits for rows that other tests' transactions may hold behind the cluster-wide xmin.
const VISIBLE_WITHIN: Duration = Duration::from_secs(30);

#[tokio::test]
async fn the_watermark_waits_for_an_earlier_transaction() {
    let db = pges_testing::TestDb::new().await.unwrap();
    let pool = db.pool().await.unwrap();
    pool.execute(statement::WATERMARK_SCHEMA.sql())
        .await
        .unwrap();

    // `early` takes its transaction id first; `late` takes a later one, then draws the lower row id.
    let mut early = pool.begin().await.unwrap();
    Executor::execute(&mut *early, "SELECT pg_current_xact_id()")
        .await
        .unwrap();
    let mut late = pool.begin().await.unwrap();
    let late_commit = append(&mut late, gap_free::Table::Watermark, 1).await;
    let early_commit = append(&mut early, gap_free::Table::Watermark, 1).await;
    early.commit().await.unwrap();

    // `early` is below the horizon; `late` is still running.
    let first = read_until(&pool, gap_free::Key::default(), 1).await;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].1, early_commit);
    let cursor = first[0].0;

    late.commit().await.unwrap();
    let second = read_until(&pool, cursor, 1).await;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].1, late_commit);
    // A cursor on the id alone would now stand past `late`'s row and never read it.
    assert!(
        second[0].0.minor < cursor.minor,
        "{second:?} after {cursor:?}"
    );

    pool.close().await;
    db.cleanup().await.unwrap();
}

#[tokio::test]
async fn the_watermark_hides_a_later_commit_behind_a_running_one() {
    let db = pges_testing::TestDb::new().await.unwrap();
    let pool = db.pool().await.unwrap();
    pool.execute(statement::WATERMARK_SCHEMA.sql())
        .await
        .unwrap();

    let mut running = pool.begin().await.unwrap();
    let running_commit = append(&mut running, gap_free::Table::Watermark, 2).await;
    let mut done = pool.acquire().await.unwrap();
    let done_commit = append(&mut done, gap_free::Table::Watermark, 2).await;
    drop(done);

    let hidden = read(&pool, gap_free::Key::default()).await;
    assert!(hidden.is_empty(), "{hidden:?}");

    running.commit().await.unwrap();
    let rows = read_until(&pool, gap_free::Key::default(), 4).await;
    let commits: Vec<Uuid> = rows.iter().map(|(_, commit)| *commit).collect();
    assert_eq!(
        commits,
        [running_commit, running_commit, done_commit, done_commit]
    );

    pool.close().await;
    db.cleanup().await.unwrap();
}

#[tokio::test]
async fn the_frontier_lock_serialises_commits() {
    let db = pges_testing::TestDb::new().await.unwrap();
    let pool = db.pool().await.unwrap();
    pool.execute(statement::FRONTIER_SCHEMA.sql())
        .await
        .unwrap();

    let mut holding = pool.begin().await.unwrap();
    let held_commit = append(&mut holding, gap_free::Table::FrontierLock, 2).await;
    let mut waiting = pool.acquire().await.unwrap();
    let queued =
        tokio::spawn(async move { append(&mut waiting, gap_free::Table::FrontierLock, 2).await });

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !queued.is_finished(),
        "the second append did not wait for the frontier"
    );
    let hidden = gap_free::read_after(
        &pool,
        gap_free::Table::FrontierLock,
        gap_free::Key::default(),
        100,
    )
    .await
    .unwrap();
    assert!(hidden.is_empty(), "{hidden:?}");

    holding.commit().await.unwrap();
    let queued_commit = queued.await.unwrap();
    let rows = gap_free::read_after(
        &pool,
        gap_free::Table::FrontierLock,
        gap_free::Key::default(),
        100,
    )
    .await
    .unwrap();
    let positions: Vec<i64> = rows.iter().map(|(key, _)| key.major).collect();
    let commits: Vec<Uuid> = rows.iter().map(|(_, commit)| *commit).collect();
    assert_eq!(positions, [1, 2, 3, 4]);
    assert_eq!(
        commits,
        [held_commit, held_commit, queued_commit, queued_commit]
    );

    pool.close().await;
    db.cleanup().await.unwrap();
}

/// Appends a commit of `events` events through `conn`, which may be in a transaction.
async fn append(conn: &mut PgConnection, table: gap_free::Table, events: usize) -> Uuid {
    let statement = match table {
        gap_free::Table::FrontierLock => {
            <statement::frontier_append::Query as typed::Query>::fixed()
        }
        gap_free::Table::Watermark | gap_free::Table::UnsafeIdCursor => {
            typed::Rendered::variant::<statement::watermark_append::Query>(&template::Values::new())
        }
    };
    let commit_id = Uuid::now_v7();
    let payloads = vec![b"event".to_vec(); events];
    statement
        .bind(statement::frontier_append::Params {
            commit_id,
            payloads: &payloads,
        })
        .execute(&mut *conn)
        .await
        .unwrap();

    commit_id
}

async fn read(pool: &PgPool, cursor: gap_free::Key) -> Vec<(gap_free::Key, Uuid)> {
    gap_free::read_after(pool, gap_free::Table::Watermark, cursor, 100)
        .await
        .unwrap()
}

/// Reads the watermark log after `cursor` until at least `rows` rows are visible.
async fn read_until(
    pool: &PgPool,
    cursor: gap_free::Key,
    rows: usize,
) -> Vec<(gap_free::Key, Uuid)> {
    let deadline = tokio::time::Instant::now() + VISIBLE_WITHIN;
    loop {
        let read = read(pool, cursor).await;
        if read.len() >= rows {
            return read;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} rows after {cursor:?}",
            read.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

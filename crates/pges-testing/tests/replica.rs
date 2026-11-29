//! The replica pair: the replica follows the primary, and pausing replay holds it back.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use anyhow::{Context as _, Result};
use sqlx::{Connection, Executor, PgConnection};

use pges_testing::replica;

#[tokio::test]
async fn the_replica_follows_the_primary_and_can_be_held_back() -> Result<()> {
    let pair = replica::Pair::start().await?;
    let db = pair.create_database("t_replica").await?;
    let mut primary = db.connect().await?;
    let mut standby = PgConnection::connect(&pair.replica_url("t_replica")?).await?;

    let in_recovery: bool = sqlx::query_scalar("SELECT pg_is_in_recovery()")
        .fetch_one(&mut standby)
        .await?;
    assert!(in_recovery);
    let schemas: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_namespace WHERE nspname = 'pges'")
            .fetch_one(&mut standby)
            .await?;
    assert_eq!(schemas, 1, "the shared migrations reached the replica");

    primary
        .execute("CREATE TABLE t (n int); INSERT INTO t VALUES (1)")
        .await?;
    pair.caught_up().await?;
    assert_eq!(count(&mut standby).await?, 1);

    pair.pause_replay().await?;
    primary.execute("INSERT INTO t VALUES (2)").await?;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(count(&mut standby).await?, 1, "replay is paused");
    pair.resume_replay().await?;
    pair.caught_up().await?;
    assert_eq!(count(&mut standby).await?, 2);

    standby.close().await?;
    primary.close().await?;
    pair.stop().await
}

async fn count(conn: &mut PgConnection) -> Result<i64> {
    Ok(sqlx::query_scalar("SELECT count(*) FROM t")
        .fetch_one(conn)
        .await?)
}

/// The synchronous pair holds a `remote_apply` commit invisible on the primary while replay is paused, after
/// logical decoding could already send it: the standby has flushed it.
#[tokio::test]
async fn a_synchronous_standby_holds_a_remote_apply_commit_invisible() -> Result<()> {
    let pair = replica::Pair::start_synchronous().await?;
    let db = pair.create_database("t_synchronous").await?;
    let mut primary = db.connect().await?;
    let settings: (String, String, String) = sqlx::query_as(
        "SELECT current_setting('fsync'), current_setting('synchronous_commit'),
                current_setting('synchronized_standby_slots')",
    )
    .fetch_one(&mut primary)
    .await?;
    assert_eq!(
        settings,
        ("on".to_owned(), "on".to_owned(), "pges_standby".to_owned())
    );
    primary.execute("CREATE TABLE t (n int)").await?;

    pair.pause_replay().await?;
    let mut writer = db.connect().await?;
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut writer)
        .await?;
    let write = tokio::spawn(async move {
        writer
            .execute("SET synchronous_commit = remote_apply; INSERT INTO t VALUES (1)")
            .await?;
        anyhow::Ok(writer)
    });
    wait_for_sync_rep(&mut primary, writer_pid).await?;

    // The writer waits from before the standby reports its flush, and other WAL may follow the commit.
    let written: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut primary)
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let flushed: bool = sqlx::query_scalar(
                "SELECT coalesce(bool_or(flush_lsn >= $1::pg_lsn), false) FROM pg_stat_replication
                 WHERE application_name = 'pges_standby'",
            )
            .bind(&written)
            .fetch_one(&mut primary)
            .await?;
            if flushed {
                return anyhow::Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .context("the standby did not flush the commit")??;
    assert_eq!(
        count(&mut primary).await?,
        0,
        "the commit is not visible yet"
    );

    pair.resume_replay().await?;
    write.await??.close().await?;
    assert_eq!(count(&mut primary).await?, 1);

    primary.close().await?;
    pair.stop().await
}

/// Waits until the backend `pid` waits for its standby (`SyncRep`), after its commit record is flushed.
async fn wait_for_sync_rep(conn: &mut PgConnection, pid: i32) -> Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT coalesce(bool_or(wait_event = 'SyncRep'), false) FROM pg_stat_activity
                 WHERE pid = $1",
            )
            .bind(pid)
            .fetch_one(&mut *conn)
            .await?;
            if waiting {
                return anyhow::Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await?
}

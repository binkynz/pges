//! Runs every benchmark for about a second with small settings, so they keep compiling and working.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use clap::Parser;

async fn run(args: &[&str]) -> pges_bench::report::Report {
    let cli =
        pges_bench::Cli::try_parse_from(std::iter::once("pges-bench").chain(args.iter().copied()))
            .unwrap();
    pges_bench::run(cli).await.unwrap()
}

fn number(record: &serde_json::Value, field: &str) -> f64 {
    record[field]
        .as_f64()
        .unwrap_or_else(|| panic!("{field} missing in {record}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn append_runs() {
    let report = run(&[
        "append",
        "--streams",
        "1000",
        "--concurrency",
        "4",
        "--duration",
        "1s",
        "--warmup",
        "200ms",
    ])
    .await;

    assert_eq!(report.records.len(), 4);
    for record in &report.records {
        assert!(number(record, "events") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert!(record["wal"]["bytes"].as_i64().unwrap() > 0, "{record}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sequencer_runs() {
    let report = run(&[
        "sequencer",
        "--payloads",
        "100,4000",
        "--concurrency",
        "2",
        "--rate",
        "200",
        "--duration",
        "1s",
        "--backlog",
        "500",
        "--streams",
        "200",
    ])
    .await;

    assert_eq!(report.records.len(), 4);
    for record in &report.records {
        assert!(number(record, "events") > 0.0, "{record}");
        assert_eq!(
            record["lag"]["count"].as_u64(),
            record["events"].as_u64(),
            "{record}"
        );
        assert!(number(record, "drain_events_per_s") > 0.0, "{record}");
        assert_eq!(number(record, "recovering"), 0.0, "{record}");
        assert!(
            number(record, "announced_before_return") <= number(record, "events"),
            "{record}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn outbox_notify_runs() {
    let report = run(&[
        "outbox-notify",
        "--concurrency",
        "1,4",
        "--duration",
        "500ms",
        "--streams",
        "100",
        "--warmup",
        "200ms",
    ])
    .await;

    assert_eq!(report.records.len(), 4);
    assert_eq!(report.table.rows.len(), 2);
    for record in &report.records {
        assert!(number(record, "appends") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn read_runs() {
    let report = run(&[
        "read",
        "--events",
        "2000",
        "--lengths",
        "10,100",
        "--load-streams",
        "3",
        "--duration",
        "500ms",
        "--warmup",
        "200ms",
    ])
    .await;

    assert_eq!(report.records.len(), 3);
    assert_eq!(number(&report.records[0], "events"), 2000.0);
    for record in &report.records[1..] {
        assert!(number(record, "loads") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partitions_runs() {
    let report = run(&[
        "partitions",
        "--leaves",
        "3,10",
        "--events",
        "2000",
        "--streams",
        "50",
        "--readers",
        "2",
        "--duration",
        "500ms",
    ])
    .await;

    assert_eq!(report.records.len(), 14);
    for record in &report.records {
        assert!(number(record, "leaves") >= 3.0, "{record}");
        match record["what"].as_str().unwrap() {
            "catch-up category" | "catch-up store" => {
                assert_eq!(number(record, "events"), 2001.0, "{record}");
            }
            "concurrent category reads" | "concurrent category reads, LATERAL" => {
                assert!(number(record, "reads") > 0.0, "{record}");
                assert_eq!(number(record, "errors"), 0.0, "{record}");
            }
            _ => {
                let generic = &record["statement"]["generic"];
                assert!(number(generic, "relation_locks") > 0.0, "{record}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_runs() {
    let report = run(&[
        "wake",
        "--subscriptions",
        "2",
        "--rate",
        "200",
        "--concurrency",
        "4",
        "--duration",
        "1s",
        "--warmup",
        "200ms",
    ])
    .await;

    assert_eq!(report.records.len(), 2);
    for record in &report.records {
        assert!(number(record, "events") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert_eq!(
            number(record, "delivered"),
            2.0 * number(record, "events"),
            "{record}"
        );
        assert_eq!(number(record, "recovering"), 0.0, "{record}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scale_runs() {
    let db = pges_testing::TestDb::new().await.unwrap();
    // Resequence and retention check that the writer role caps its transactions; set for this database only.
    let mut conn = db.connect().await.unwrap();
    let cap = format!(
        "ALTER ROLE current_user IN DATABASE {} SET transaction_timeout = '1h'",
        db.name()
    );
    sqlx::Executor::execute(&mut conn, sqlx::AssertSqlSafe(cap))
        .await
        .unwrap();
    sqlx::Connection::close(conn).await.unwrap();
    let scale = |action: &[&str]| -> Vec<String> {
        let mut args: Vec<String> = ["--database-url", db.url(), "scale", action[0]]
            .iter()
            .map(|arg| (*arg).to_owned())
            .collect();
        args.extend(["--database".to_owned(), db.name().to_owned()]);
        args.extend(action[1..].iter().map(|arg| (*arg).to_owned()));
        args
    };
    let run_scale = |action: &[&str]| {
        let args = scale(action);
        async move { run(&args.iter().map(String::as_str).collect::<Vec<_>>()).await }
    };

    let filled = run_scale(&[
        "fill",
        "--streams",
        "1000",
        "--months",
        "3",
        "--days",
        "5",
        "--chunk",
        "300",
        "--log-window",
        "700",
    ])
    .await;
    assert_eq!(filled.records.len(), 3);
    assert_eq!(number(&filled.records[0], "commits"), 1500.0);

    let appended = run_scale(&[
        "append",
        "--concurrency",
        "2",
        "--duration",
        "300ms",
        "--warmup",
        "100ms",
        "--sample",
        "50",
    ])
    .await;
    let created = run_scale(&[
        "append",
        "--streams",
        "new",
        "--concurrency",
        "2",
        "--duration",
        "300ms",
        "--warmup",
        "100ms",
    ])
    .await;
    for record in appended.records.iter().chain(&created.records) {
        assert!(number(record, "calls") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
    }
    let loaded = run_scale(&[
        "load",
        "--category",
        "audit",
        "--concurrency",
        "2",
        "--duration",
        "300ms",
        "--warmup",
        "100ms",
    ])
    .await;
    assert!(number(&loaded.records[0], "loads") > 0.0);
    assert_eq!(number(&loaded.records[0], "events_per_load"), 20.0);
    assert_eq!(number(&loaded.records[0], "errors"), 0.0);

    let caught_up = run_scale(&[
        "catch-up",
        "--scope",
        "store",
        "--from",
        "0",
        "--duration",
        "60s",
    ])
    .await;
    assert_eq!(
        caught_up.records[0]["reached"],
        caught_up.records[0]["newest"]
    );

    let drained = run_scale(&["drain", "--commits", "300", "--limit", "60s"]).await;
    assert!(number(&drained.records[0], "resequence_seconds") >= 0.0);

    let retained = run_scale(&["retention", "--category", "jobs", "--keep-days", "1"]).await;
    let dropped = retained.records[0]["dropped"].as_array().unwrap();
    assert!(!dropped.is_empty(), "{}", retained.records[0]);

    db.cleanup_with_slots().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn command_runs() {
    let report = run(&[
        "command",
        "--concurrency",
        "1,4",
        "--streams",
        "20",
        "--length",
        "150",
        "--duration",
        "500ms",
        "--warmup",
        "100ms",
    ])
    .await;

    assert_eq!(report.records.len(), 8);
    for record in &report.records {
        assert!(number(record, "commands") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert!(
            number(record, "attempts") >= number(record, "commands"),
            "{record}"
        );
        match record["mode"].as_str().unwrap() {
            "append" => assert_eq!(number(record, "conflicts"), 0.0, "{record}"),
            _ => assert!(number(record, "vs_append") > 0.0, "{record}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn run_pg_runs() {
    let report = run(&[
        "run-pg",
        "--events",
        "2000",
        "--batch-sizes",
        "16,256",
        "--shards",
        "2",
        "--lag-batch-size",
        "64",
        "--rate",
        "200",
        "--concurrency",
        "4",
        "--duration",
        "1s",
        "--warmup",
        "200ms",
        "--streams",
        "200",
    ])
    .await;

    assert_eq!(report.records.len(), 5);
    for record in &report.records {
        assert_eq!(number(record, "recovering"), 0.0, "{record}");
        match record["what"].as_str().unwrap() {
            "drain" | "drain sharded" => {
                assert_eq!(number(record, "events"), 2000.0, "{record}");
                assert!(number(record, "events_per_s") > 0.0, "{record}");
            }
            _ => {
                assert!(number(record, "events") > 0.0, "{record}");
                assert_eq!(number(record, "errors"), 0.0, "{record}");
                assert_eq!(
                    record["lag"]["count"].as_u64(),
                    record["events"].as_u64(),
                    "{record}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_load_runs() {
    let report = run(&[
        "retention-load",
        "--days",
        "6",
        "--events",
        "2000",
        "--runs",
        "2",
        "--rate",
        "100",
        "--load-rate",
        "50",
        "--concurrency",
        "2",
        "--streams",
        "100",
        "--load-streams",
        "5",
        "--length",
        "5",
        "--duration",
        "1s",
        "--warmup",
        "200ms",
    ])
    .await;

    assert_eq!(report.records.len(), 4);
    let mut dropped = 0.0;
    for record in &report.records {
        match record["what"].as_str().unwrap() {
            "retention run" => {
                dropped += number(record, "dropped");
                assert!(record["refused"].as_array().unwrap().is_empty(), "{record}");
            }
            _ => {
                assert!(number(record, "appends") > 0.0, "{record}");
                assert!(number(record, "loads") > 0.0, "{record}");
                assert_eq!(number(record, "errors"), 0.0, "{record}");
                assert_eq!(number(record, "recovering"), 0.0, "{record}");
                assert_eq!(
                    number(record, "delivered"),
                    number(record, "appends"),
                    "{record}"
                );
            }
        }
    }
    assert!(dropped > 0.0, "{:?}", report.records);
}

#[tokio::test(flavor = "multi_thread")]
async fn failover_of_the_sequencer_runs() {
    let report = run(&[
        "failover",
        "--targets",
        "sequencer",
        "--rate",
        "200",
        "--concurrency",
        "2",
        "--streams",
        "100",
        "--before",
        "500ms",
        "--after",
        "2s",
        "--sequencer-lease",
        "1s",
        "--acquire-interval",
        "100ms",
    ])
    .await;

    assert_eq!(report.records.len(), 2);
    for record in &report.records {
        assert!(number(record, "events") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert_eq!(
            record["lag"]["count"].as_u64(),
            record["events"].as_u64(),
            "{record}"
        );
        assert!(number(record, "takeover_seconds") < 2.0, "{record}");
        assert!(number(record, "first_new_seconds") >= 0.0, "{record}");
        assert_eq!(number(record, "recovering"), 0.0, "{record}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn failover_of_a_subscription_runs() {
    let report = run(&[
        "failover",
        "--targets",
        "subscription",
        "--shards",
        "1,2",
        "--rate",
        "200",
        "--concurrency",
        "2",
        "--streams",
        "100",
        "--before",
        "500ms",
        "--after",
        "2s",
        "--subscription-lease",
        "1s",
        "--acquire-interval",
        "100ms",
    ])
    .await;

    assert_eq!(report.records.len(), 8);
    for record in &report.records {
        assert!(number(record, "events") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert_eq!(number(record, "missing"), 0.0, "{record}");
        if record["variant"]["delivery"] == "run-pg" {
            assert_eq!(number(record, "duplicates"), 0.0, "{record}");
        }
        assert_eq!(
            record["lag"]["count"].as_u64(),
            record["events"].as_u64(),
            "{record}"
        );
        assert!(number(record, "takeover_seconds") < 2.0, "{record}");
        assert_eq!(number(record, "recovering"), 0.0, "{record}");
        // A crash leaves the moved shards' events undelivered until the 1 s lease lapses.
        if record["stop"] == "crash" {
            assert!(number(record, "gap_seconds") > 0.5, "{record}");
            assert!(number(record, "first_new_seconds") > 0.5, "{record}");
        }
    }
}

/// A private primary and standby (`replica::Pair`): the run changes the primary's configuration.
#[tokio::test(flavor = "multi_thread")]
async fn sync_replica_runs() {
    let pair = pges_testing::replica::Pair::start_failover().await.unwrap();
    // The standby reports its application_name from primary_conninfo; sync-replica waits for pges_standby.
    let mut replica =
        <sqlx::PgConnection as sqlx::Connection>::connect(&pair.replica_url("postgres").unwrap())
            .await
            .unwrap();
    let conninfo: String = sqlx::query_scalar("SELECT current_setting('primary_conninfo')")
        .fetch_one(&mut replica)
        .await
        .unwrap();
    let named = format!(
        "ALTER SYSTEM SET primary_conninfo = '{} application_name=pges_standby'",
        conninfo.replace('\'', "''")
    );
    sqlx::Executor::execute(&mut replica, sqlx::AssertSqlSafe(named))
        .await
        .unwrap();
    sqlx::Executor::execute(&mut replica, "SELECT pg_reload_conf()")
        .await
        .unwrap();
    sqlx::Connection::close(replica).await.unwrap();

    let primary = pair.primary_url("postgres").unwrap();
    let report = run(&[
        "--database-url",
        &primary,
        "sync-replica",
        "--standby-host",
        "same-host",
        "--rounds",
        "1",
        "--rate",
        "200",
        "--concurrency",
        "2",
        "--duration",
        "1s",
        "--backlog",
        "200",
        "--streams",
        "100",
    ])
    .await;
    pair.stop().await.unwrap();

    assert_eq!(report.records.len(), 2);
    for (record, mode) in report.records.iter().zip(["async", "sync"]) {
        assert_eq!(record["mode"], mode, "{record}");
        assert_eq!(record["standby"]["sync_state"], mode, "{record}");
        assert_eq!(record["standby"]["host"], "same-host", "{record}");
        assert!(number(record, "events") > 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert_eq!(
            record["lag"]["count"].as_u64(),
            record["events"].as_u64(),
            "{record}"
        );
        assert_eq!(number(record, "recovering"), 0.0, "{record}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gap_free_runs() {
    let report = run(&[
        "gap-free",
        "--writers",
        "2",
        "--events-per-commit",
        "3",
        "--repeats",
        "2",
        "--settle",
        "0s",
        "--duration",
        "500ms",
        "--warmup",
        "100ms",
        "--streams",
        "100",
    ])
    .await;

    // sequencer, pges-append-only, and each table arm polled and notified.
    assert_eq!(report.records.len(), 6);
    for record in &report.records {
        assert_eq!(number(record, "repeats"), 2.0, "{record}");
        assert_eq!(number(record, "failed_runs"), 0.0, "{record}");
        assert_eq!(number(record, "errors"), 0.0, "{record}");
        assert!(number(record, "events_per_s") > 0.0, "{record}");
        assert_eq!(record["events_per_s_runs"].as_array().unwrap().len(), 2);
        assert_eq!(
            number(record, "events"),
            number(record, "commits") * 3.0,
            "{record}"
        );
        if record["arm"] == "pges-append-only" {
            assert_eq!(record["throughput"], "appended", "{record}");
            assert!(record["visibility"].is_null(), "{record}");
            assert!(record["correct"].is_null(), "{record}");
            continue;
        }
        assert_eq!(record["throughput"], "delivered", "{record}");
        assert_eq!(record["correct"], true, "{record}");
        assert!(number(record, "visible_during_writes") > 0.0, "{record}");
        assert!(number(record, "catch_up_seconds") >= 0.0, "{record}");
        assert_eq!(
            record["visibility"]["count"].as_u64(),
            record["commits"].as_u64(),
            "{record}"
        );
        if record["arm"] == "sequencer" {
            assert_eq!(number(record, "recovering"), 0.0, "{record}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gap_free_long_transaction_runs() {
    let report = run(&[
        "gap-free",
        "--writers",
        "2",
        "--events-per-commit",
        "1",
        "--rate",
        "200",
        "--wakes",
        "notify",
        "--settle",
        "0s",
        "--duration",
        "1500ms",
        "--warmup",
        "100ms",
        "--streams",
        "100",
        "--long-transaction",
        "1s",
    ])
    .await;

    // No pges-append-only: it has no reader to hold back.
    assert_eq!(report.records.len(), 3);
    for record in &report.records {
        assert_eq!(record["correct"], true, "{record}");
        // Whether a 1.5 s run keeps up depends on the runner; the flag only has to be there.
        assert!(record["sustained"].is_boolean(), "{record}");
        assert_eq!(record["load"], "fixed", "{record}");
        assert_eq!(number(record, "target_rate"), 200.0, "{record}");
        assert!(
            record["visibility_during_hold"]["count"].as_u64().unwrap() > 0,
            "{record}"
        );
        // Commits early in the hold wait for it to end only where the horizon is server-wide.
        let held_max = record["visibility_during_hold"]["max_us"].as_f64().unwrap();
        if record["arm"] == "watermark" {
            assert!(held_max > 500_000.0, "{record}");
        }
    }
}

/// The hidden arm reads by id with no horizon, so it skips commits that drew a lower id but committed later.
/// The check must fail it, at a fast poll and at the published 10 ms one: `correct=true` from the other arms
/// means something only if a broken log fails.
#[tokio::test(flavor = "multi_thread")]
async fn gap_free_fails_a_log_that_skips() {
    for poll in ["1ms", "10ms"] {
        let report = run(&[
            "gap-free",
            "--arms",
            "unsafe-id-cursor",
            "--wakes",
            "poll",
            "--poll-interval",
            poll,
            "--writers",
            "16",
            "--events-per-commit",
            "1",
            "--settle",
            "0s",
            "--duration",
            "3s",
            "--warmup",
            "100ms",
            "--catch-up-limit",
            "2s",
        ])
        .await;

        assert_eq!(report.records.len(), 1);
        let record = &report.records[0];
        assert_eq!(record["correct"], false, "{record}");
        assert!(number(record, "missing") > 0.0, "{record}");
    }
}

/// A rate far beyond what the arm appends is labelled overload, and reported as not sustained.
#[tokio::test(flavor = "multi_thread")]
async fn gap_free_marks_an_overload() {
    let report = run(&[
        "gap-free",
        "--arms",
        "frontier-lock",
        "--wakes",
        "poll",
        "--writers",
        "2",
        "--events-per-commit",
        "1",
        "--rate",
        "1000000:overload",
        "--settle",
        "0s",
        "--duration",
        "500ms",
        "--warmup",
        "100ms",
    ])
    .await;

    assert_eq!(report.records.len(), 1);
    let record = &report.records[0];
    assert_eq!(record["load"], "overload", "{record}");
    assert_eq!(record["sustained"], false, "{record}");
    assert_eq!(record["correct"], true, "{record}");
}

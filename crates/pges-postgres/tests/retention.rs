//! Retention: which leaves `Admin::apply_retention` drops, the horizon and floors it records, and
//! `Admin::prune_log`.
//!
//! Commits are written into leaves months in the past through a store whose clock skew tolerance spans
//! them, and a hand-written "sequencer" gives them log rows. Before retention runs, the store's recorded
//! skew goes back to the default. `Admin::set_writer_limits` refuses that, so the fixture writes the column
//! itself: the history it builds is one honest writers produce, compressed from months into seconds.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use anyhow::Result;
use futures_util::TryStreamExt;
use sqlx::{Executor, PgPool};
use uuid::Uuid;

use pges_core::{commit, position, stream, version};
use pges_postgres::{admin, append, limit, load, read, retention, store};

use common::{Job, JobEvent, OrderEvent, Placed, STORE, STORE_NAME, v};

const DAY: Duration = Duration::from_secs(86_400);
/// The store's `max_txn_age`; the test role's `transaction_timeout` matches it.
const MAX_TXN_AGE: Duration = Duration::from_secs(60);

struct Fixture {
    db: pges_testing::TestDb,
    pool: PgPool,
    store: store::Store,
    admin: admin::Admin,
    config: retention::RetentionConfig,
    ms: u32,
}

impl Fixture {
    /// A store with `jobs` and `orders`, each with monthly leaves from three months back to two ahead, log
    /// partition 0, and the test's role as the writer, its transactions capped at a minute in this database.
    async fn new() -> Result<Self> {
        let db = pges_testing::TestDb::new().await?;
        let mut conn = db.connect().await?;
        pges_testing::create_store(
            &mut conn,
            &STORE_NAME,
            &pges_testing::definition(pges_postgres::store::Outbox::Disabled),
        )
        .await?;
        pges_testing::register_category(&mut conn, &STORE_NAME, pges_core::category!("jobs"), 3, 2)
            .await?;
        pges_testing::register_category(
            &mut conn,
            &STORE_NAME,
            pges_core::category!("orders"),
            3,
            2,
        )
        .await?;
        pges_testing::create_log_partition(&mut conn, &STORE_NAME, 0).await?;
        conn.execute(sqlx::AssertSqlSafe(format!(
            "ALTER ROLE CURRENT_USER IN DATABASE {} SET transaction_timeout = '1min'",
            db.name()
        )))
        .await?;
        let role: String = sqlx::query_scalar("SELECT current_user::text")
            .fetch_one(&mut conn)
            .await?;

        let pool = db.pool().await?;
        let admin = admin::Admin::new(pool.clone(), STORE_NAME);
        // Lets the test write commits months in the past.
        admin
            .set_writer_limits(limit::WriterLimits::new(
                200 * DAY,
                pges_core::interval!(pges_core::store::DEFAULT_MAX_TXN_AGE),
            ))
            .await?;
        let mut config = store::StoreConfig::new(STORE_NAME);
        config.max_clock_skew = Some(200 * DAY);
        let store = store::Store::open(pool.clone(), config).await?;

        Ok(Self {
            db,
            pool,
            store,
            admin,
            config: retention::RetentionConfig::new(limit::WriterRoles::one(role)),
            ms: 0,
        })
    }

    /// Records the default skew and `max_txn_age` as the store's limits, lowering them past
    /// `Admin::set_writer_limits`.
    async fn limits(&self, max_txn_age: Duration) -> Result<()> {
        sqlx::query(
            "UPDATE pges.stores SET max_clock_skew = $2, max_txn_age = $3 WHERE schema_name = $1",
        )
        .bind(STORE)
        .bind(interval(pges_core::store::DEFAULT_MAX_CLOCK_SKEW))
        .bind(interval(max_txn_age))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Runs retention with the default skew and a `max_txn_age` of a minute.
    async fn apply(&self) -> Result<retention::RetentionReport, retention::RetentionError> {
        self.limits(MAX_TXN_AGE).await.unwrap();
        self.admin.apply_retention(&self.config).await
    }

    async fn finish(self) -> Result<()> {
        self.pool.close().await;
        self.db.cleanup().await
    }

    /// A commit id `months_back` months before the start of the current month, plus `day` days; each call
    /// adds a millisecond, so ids increase in call order.
    async fn id_at(&mut self, months_back: i32, day: i32) -> Result<commit::CommitId> {
        self.ms += 1;
        let millis: i64 = sqlx::query_scalar(
            "SELECT (extract(epoch FROM date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
                     - make_interval(months => $1) + make_interval(days => $2)) * 1000)::int8 + $3",
        )
        .bind(months_back)
        .bind(day)
        .bind(i64::from(self.ms))
        .fetch_one(&self.pool)
        .await?;

        Ok(id_from_millis(millis))
    }

    fn id_now(&mut self) -> commit::CommitId {
        commit::CommitId::generate()
    }

    async fn job(
        &self,
        id: stream::StreamId,
        expected: version::ExpectedVersion,
        at: commit::CommitId,
        event: JobEvent,
    ) -> Result<append::AppendResult> {
        Ok(self
            .store
            .append(id, expected, &[event])
            .commit_id(at)
            .await?)
    }

    async fn order(&self, id: stream::StreamId, at: commit::CommitId) -> Result<()> {
        self.store
            .append(
                id,
                version::ExpectedVersion::NoStream,
                &[OrderEvent::Placed(Placed { total: 1 })],
            )
            .commit_id(at)
            .await?;
        Ok(())
    }

    /// Gives every commit without a log row one, in commit id order, from `first` on (or after the newest
    /// position when there is one), and raises the store's coarse high-water mark to the newest, as a
    /// sequencer that stored its token does.
    async fn sequence_from(&self, first: i64) -> Result<()> {
        self.sequence_unmarked(first).await?;
        self.pool
            .execute(sqlx::query(
                "UPDATE pges.stores SET last_position = (SELECT max(last_position) FROM es.log)
                 WHERE schema_name = 'es'",
            ))
            .await?;
        Ok(())
    }

    /// [`Fixture::sequence_from`] without the mark: a sequencer that stopped before it stored its token.
    async fn sequence_unmarked(&self, first: i64) -> Result<()> {
        self.pool
            .execute(
                sqlx::query(
                    "INSERT INTO es.log (last_position, commit_id, category_id, event_count)
                     SELECT greatest(coalesce((SELECT max(last_position) FROM es.log), 0), $1 - 1)
                            + sum(c.event_count) OVER (ORDER BY c.commit_id),
                            c.commit_id, c.category_id, c.event_count
                     FROM es.commits c
                     WHERE NOT EXISTS (SELECT 1 FROM es.log l WHERE l.commit_id = c.commit_id)",
                )
                .bind(first),
            )
            .await?;
        Ok(())
    }

    async fn sequence(&self) -> Result<()> {
        self.sequence_from(1).await
    }

    async fn leaf(&self, months_back: i32) -> Result<String> {
        Ok(sqlx::query_scalar(
            "SELECT 'commits_jobs__' || to_char(now() AT TIME ZONE 'UTC' - make_interval(months => $1), 'YYYYMM')",
        )
        .bind(months_back)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn exists(&self, table: &str) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT to_regclass('es.' || $1) IS NOT NULL")
                .bind(table)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    async fn horizon(&self, category: &str) -> Result<(i64, i64)> {
        Ok(sqlx::query_as(
            "SELECT horizon_position, retention_scan_from FROM es.categories WHERE name = $1",
        )
        .bind(category)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn window(&self, keep: Duration) -> Result<()> {
        self.admin
            .set_retention(
                common::JOBS,
                retention::Retention::Window {
                    keep,
                    then: retention::AfterWindow::Drop,
                },
            )
            .await?;
        Ok(())
    }
}

fn id_from_millis(millis: i64) -> commit::CommitId {
    let millis = u64::try_from(millis).unwrap();
    let ts = uuid::Timestamp::from_unix(
        uuid::NoContext,
        millis / 1000,
        u32::try_from(millis % 1000).unwrap() * 1_000_000,
    );
    commit::CommitId::from_uuid(Uuid::new_v7(ts)).unwrap()
}

/// The commit ids recorded in `deleted_commits`, in order.
async fn deleted_commits(pool: &PgPool) -> Result<Vec<Uuid>> {
    Ok(
        sqlx::query_scalar("SELECT commit_id FROM es.deleted_commits ORDER BY commit_id")
            .fetch_all(pool)
            .await?,
    )
}

fn refused(
    report: &retention::RetentionReport,
) -> Vec<(String, Option<String>, retention::RefusalReason)> {
    report
        .refused
        .iter()
        .map(|r| {
            (
                r.category.as_str().to_owned(),
                r.leaf.as_ref().map(|leaf| leaf.as_str().to_owned()),
                r.reason.clone(),
            )
        })
        .collect()
}

fn dropped(report: &retention::RetentionReport) -> Vec<&str> {
    report.dropped.iter().map(|d| d.leaf.as_str()).collect()
}

#[tokio::test]
async fn window_drops_only_old_fully_sequenced_leaves() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let (a, b, c, order) = (
        stream::StreamId::new_v7(),
        stream::StreamId::new_v7(),
        stream::StreamId::new_v7(),
        stream::StreamId::new_v7(),
    );
    let at = f.id_at(3, 1).await?;
    f.order(order, at).await?;
    let at = f.id_at(3, 2).await?;
    f.job(
        a,
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("a"),
    )
    .await?;
    let at = f.id_at(2, 2).await?;
    f.job(
        b,
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("b"),
    )
    .await?;
    let at = f.id_now();
    f.job(
        c,
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("c"),
    )
    .await?;
    let (oldest, older, current) = (f.leaf(3).await?, f.leaf(2).await?, f.leaf(0).await?);

    // Nothing is sequenced yet: the oldest leaf is refused, and the later ones are not tried.
    let report = f.apply().await?;
    assert!(report.dropped.is_empty(), "{report:?}");
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(oldest.clone()),
            retention::RefusalReason::NotSequenced
        )],
        "{report:?}"
    );
    f.sequence().await?;

    // A halted sequencer stops retention before anything is dropped.
    f.pool
        .execute("UPDATE pges.sequencer SET halted = 'slot invalidated'")
        .await?;
    let error = f.apply().await.unwrap_err();
    assert!(
        matches!(&error, retention::RetentionError::SequencerHalted(reason) if reason == "slot invalidated"),
        "{error:?}"
    );
    assert!(f.exists(&oldest).await?);
    f.pool
        .execute("UPDATE pges.sequencer SET halted = NULL")
        .await?;

    let report = f.apply().await?;
    assert!(report.refused.is_empty(), "{report:?}");
    let leaves = dropped(&report);
    assert_eq!(&leaves[..2], [oldest.as_str(), older.as_str()]);
    assert!(!leaves.contains(&current.as_str()));
    assert!(!f.exists(&oldest).await? && !f.exists(&older).await?);
    assert!(f.exists(&current).await?);
    // In commit id order: the order took position 1, a's job 2, b's 3.
    let (horizon, scan_from) = f.horizon("jobs").await?;
    assert_eq!(horizon, 3);
    assert_eq!(scan_from, 3);
    assert_eq!(report.dropped[1].horizon, position!(3), "{report:?}");
    // Orders keep everything.
    assert_eq!(f.horizon("orders").await?, (0, 0));
    assert!(f.exists(&oldest.replace("jobs", "orders")).await?);

    // a's only commit is gone: reading or loading it says so instead of returning nothing.
    let error = f
        .store
        .read_stream::<JobEvent>(a, version::Version::FIRST)
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        matches!(error, read::ReadError::Truncated { stream_id, floor } if stream_id == a && floor == v(1)),
        "{error:?}"
    );
    let error = f.store.load::<Job>(a).await.unwrap_err();
    assert!(
        matches!(
            error,
            load::LoadError::Read(read::ReadError::Truncated { .. })
        ),
        "{error:?}"
    );
    // c is untouched.
    assert_eq!(f.store.load::<Job>(c).await?.version(), Some(v(1)));

    // Running it again finds nothing more to drop.
    let again = f.apply().await?;
    assert!(!dropped(&again).contains(&oldest.as_str()), "{again:?}");

    f.finish().await
}

#[tokio::test]
async fn window_refuses_a_leaf_with_long_lived_streams() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let long_lived = stream::StreamId::new_v7();
    let at = f.id_at(3, 2).await?;
    let first = f
        .job(
            long_lived,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("a"),
        )
        .await?;
    let at = f.id_now();
    f.job(long_lived, first.expected(), at, JobEvent::assigned())
        .await?;
    f.sequence().await?;

    let report = f.apply().await?;
    assert!(report.dropped.is_empty(), "{report:?}");
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(f.leaf(3).await?),
            retention::RefusalReason::LiveStreams(vec![long_lived])
        )]
    );
    assert_eq!(f.horizon("jobs").await?, (0, 0));
    assert_eq!(f.store.load::<Job>(long_lived).await?.version(), Some(v(2)));

    f.finish().await
}

#[tokio::test]
async fn snapshot_and_truncate_needs_a_snapshot_of_every_stream() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.admin
        .set_retention(
            common::JOBS,
            retention::Retention::SnapshotAndTruncate { keep: 7 * DAY },
        )
        .await?;
    let (job, deleted) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    let at = f.id_at(3, 2).await?;
    let created = f
        .job(
            job,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("long"),
        )
        .await?;
    let at = f.id_at(3, 3).await?;
    let gone = f
        .job(
            deleted,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("gone"),
        )
        .await?;
    let at = f.id_at(2, 2).await?;
    let assigned = f
        .job(job, created.expected(), at, JobEvent::assigned())
        .await?;
    let at = f.id_now();
    f.job(job, assigned.expected(), at, JobEvent::assigned())
        .await?;
    f.sequence().await?;
    // A deleted stream needs no snapshot: its commits are gone.
    f.store
        .delete_stream::<JobEvent>(deleted, gone.last_version())
        .await?;
    // Deleted before it was sequenced: its log row may still come, after any horizon.
    let unsequenced = stream::StreamId::new_v7();
    let at = f.id_at(3, 4).await?;
    let late = f
        .job(
            unsequenced,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("late"),
        )
        .await?;
    f.store
        .delete_stream::<JobEvent>(unsequenced, late.last_version())
        .await?;
    assert_eq!(
        deleted_commits(&f.pool).await?,
        [gone.commit_id.as_uuid(), late.commit_id.as_uuid()]
    );

    let report = f.apply().await?;
    assert!(report.dropped.is_empty(), "{report:?}");
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(f.leaf(3).await?),
            retention::RefusalReason::MissingSnapshots(vec![job])
        )]
    );
    assert!(f.exists(&f.leaf(3).await?).await?);

    // A snapshot at version 3 covers the stream's last version in both old leaves.
    let loaded = f.store.load_snapshotted::<Job>(job).await?;
    f.store.save_snapshot(&loaded).await?;
    f.sequence().await?;
    let report = f.apply().await?;
    assert!(report.refused.is_empty(), "{report:?}");
    assert_eq!(
        &dropped(&report)[..2],
        [f.leaf(3).await?.as_str(), f.leaf(2).await?.as_str()]
    );
    // The horizon covers the deleted commit's log row, so its record goes with the leaf. The commit deleted
    // before it was sequenced never got a row, and a later commit has one: no row can come for it any more.
    assert!(deleted_commits(&f.pool).await?.is_empty());

    // Versions up to 2 are gone: a plain load or a read from the start fails, the snapshot loads.
    let error = f.store.load::<Job>(job).await.unwrap_err();
    assert!(
        matches!(
            error,
            load::LoadError::Read(read::ReadError::Truncated { floor, .. }) if floor == v(2)
        ),
        "{error:?}"
    );
    let error = f
        .store
        .read_stream::<JobEvent>(job, version::Version::FIRST)
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        matches!(error, read::ReadError::Truncated { .. }),
        "{error:?}"
    );
    let loaded = f.store.load_snapshotted::<Job>(job).await?;
    assert_eq!(loaded.version(), Some(v(3)));
    assert_eq!(loaded.state().titles, ["long"]);
    assert_eq!(loaded.state().assignments, 2);
    let tail: Vec<_> = f
        .store
        .read_stream::<JobEvent>(job, v(3))
        .try_collect()
        .await?;
    assert_eq!(tail.len(), 1);

    f.finish().await
}

/// With a state version for the category in the config, a snapshot of a lower state version does not let
/// retention truncate the stream: the code of that version could not load it afterwards. A snapshot of the
/// configured version does.
#[tokio::test]
async fn snapshot_and_truncate_counts_only_snapshots_of_the_configured_state_version() -> Result<()>
{
    let mut f = Fixture::new().await?;
    f.admin
        .set_retention(
            common::JOBS,
            retention::Retention::SnapshotAndTruncate { keep: 7 * DAY },
        )
        .await?;
    f.config = f
        .config
        .clone()
        .with_snapshot_version::<common::BusyJobV2>();
    let job = stream::StreamId::new_v7();
    let at = f.id_at(3, 2).await?;
    let created = f
        .job(
            job,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("long"),
        )
        .await?;
    let at = f.id_now();
    f.job(job, created.expected(), at, JobEvent::assigned())
        .await?;
    f.sequence().await?;
    let loaded = f.store.load_snapshotted::<Job>(job).await?;
    f.store.save_snapshot(&loaded).await?;

    let report = f.apply().await?;
    assert!(report.dropped.is_empty(), "{report:?}");
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(f.leaf(3).await?),
            retention::RefusalReason::MissingSnapshots(vec![job])
        )]
    );

    let loaded = f.store.load_snapshotted::<common::BusyJobV2>(job).await?;
    f.store.save_snapshot(&loaded).await?;
    let report = f.apply().await?;
    assert!(report.refused.is_empty(), "{report:?}");
    assert_eq!(dropped(&report)[0], f.leaf(3).await?.as_str());
    let loaded = f.store.load_snapshotted::<common::BusyJobV2>(job).await?;
    assert_eq!((loaded.version(), loaded.state().events), (Some(v(2)), 2));
    f.finish().await
}

#[tokio::test]
async fn writer_roles_must_cap_their_transactions() -> Result<()> {
    let f = Fixture::new().await?;
    f.limits(MAX_TXN_AGE).await?;
    let role = f.config.writer_roles.iter().next().unwrap().to_owned();
    let config = |roles: limit::WriterRoles| {
        let mut config = f.config.clone();
        config.writer_roles = roles;
        config
    };
    let too_long = |error: &retention::RetentionError, timeout: Duration, age: Duration| {
        matches!(
            error,
            retention::RetentionError::WriterRole(limit::WriterRoleError::TransactionTimeoutTooLong {
                transaction_timeout, max_txn_age, ..
            }) if *transaction_timeout == timeout && *max_txn_age == age
        )
    };

    let error = f
        .admin
        .apply_retention(&config(limit::WriterRoles::new(
            role.clone(),
            ["pges_no_such_role"],
        )))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            retention::RetentionError::WriterRole(limit::WriterRoleError::UnknownRole(ref r))
                if r == "pges_no_such_role"
        ),
        "{error:?}"
    );

    // The role's minute is longer than the store's max_txn_age.
    f.limits(Duration::from_secs(30)).await?;
    let error = f.admin.apply_retention(&f.config).await.unwrap_err();
    assert!(
        too_long(&error, MAX_TXN_AGE, Duration::from_secs(30)),
        "{error:?}"
    );
    f.limits(MAX_TXN_AGE).await?;

    f.pool
        .execute(sqlx::AssertSqlSafe(format!(
            "ALTER ROLE CURRENT_USER IN DATABASE {} RESET transaction_timeout",
            f.db.name()
        )))
        .await?;
    let error = f.admin.apply_retention(&f.config).await.unwrap_err();
    assert!(
        matches!(
            &error,
            retention::RetentionError::WriterRole(limit::WriterRoleError::TransactionTimeoutNotSet { role: r })
                if *r == role
        ),
        "{error:?}"
    );

    // A database-wide setting applies to every role without one of its own.
    f.pool
        .execute(sqlx::AssertSqlSafe(format!(
            "ALTER DATABASE {} SET transaction_timeout = '30s'",
            f.db.name()
        )))
        .await?;
    f.admin.apply_retention(&f.config).await?;
    f.limits(Duration::from_secs(30)).await?;
    f.admin.apply_retention(&f.config).await?;
    f.limits(Duration::from_secs(10)).await?;
    let error = f.admin.apply_retention(&f.config).await.unwrap_err();
    assert!(
        too_long(&error, Duration::from_secs(30), Duration::from_secs(10)),
        "{error:?}"
    );

    f.finish().await
}

#[tokio::test]
async fn categories_take_the_store_default_when_registered() -> Result<()> {
    let f = Fixture::new().await?;
    let keep = 30 * DAY;
    f.admin
        .set_default_retention(retention::Retention::SnapshotAndTruncate { keep })
        .await?;
    let parts = pges_core::category!("parts");
    f.admin
        .register_category(parts, admin::CategoryConfig::default())
        .await?;
    let mut config = admin::CategoryConfig::default();
    config.retention = Some(retention::Retention::Forever);
    let tools = pges_core::category!("tools");
    f.admin.register_category(tools, config).await?;

    let rows: Vec<(String, i16, Option<f64>)> = sqlx::query_as(
        "SELECT name, retention, extract(epoch FROM retain_for)::float8 FROM es.categories
         WHERE name IN ('jobs', 'parts', 'tools') ORDER BY name",
    )
    .fetch_all(&f.pool)
    .await?;
    assert_eq!(
        rows,
        [
            ("jobs".to_owned(), 0, None),
            ("parts".to_owned(), 3, Some(keep.as_secs_f64())),
            ("tools".to_owned(), 0, None),
        ]
    );

    let missing = pges_core::category!("missing");
    let error = f
        .admin
        .set_retention(missing, retention::Retention::Forever)
        .await
        .unwrap_err();
    assert!(
        matches!(error, retention::SetRetentionError::UnknownCategory(name) if name == missing),
        "{error:?}"
    );

    // The CHECK constraints mirror the policy codes 0 to 3.
    for code in 0_i16..=4 {
        let result = sqlx::query(
            "UPDATE es.categories SET retention = $1,
                    retain_for = CASE WHEN $1 = 0 THEN NULL ELSE interval '1 day' END
             WHERE name = 'tools'",
        )
        .bind(code)
        .execute(&f.pool)
        .await;
        assert_eq!(result.is_ok(), code <= 3, "code {code}");
    }

    f.finish().await
}

/// A `keep` far beyond any real window, such as `Duration::MAX` meant as "forever", would take the
/// database clock minus `keep` out of PostgreSQL's range and fail every retention run; it is refused where
/// it is set. `MAX_KEEP` itself works.
#[tokio::test]
async fn a_keep_beyond_the_maximum_is_refused() -> Result<()> {
    let f = Fixture::new().await?;
    let jobs = pges_core::category!("jobs");
    let too_long = retention::Retention::MAX_KEEP + Duration::from_secs(1);
    let window = |keep| retention::Retention::Window {
        keep,
        then: retention::AfterWindow::Drop,
    };

    for keep in [too_long, Duration::MAX] {
        let error = f.admin.set_retention(jobs, window(keep)).await.unwrap_err();
        assert!(
            matches!(error, retention::SetRetentionError::KeepTooLong(k) if k == keep),
            "{error:?}"
        );
    }
    let error = f
        .admin
        .set_retention(
            jobs,
            retention::Retention::SnapshotAndTruncate { keep: too_long },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, retention::SetRetentionError::KeepTooLong(_)),
        "{error:?}"
    );
    let error = f
        .admin
        .set_default_retention(window(too_long))
        .await
        .unwrap_err();
    assert!(
        matches!(error, retention::SetDefaultRetentionError::KeepTooLong(_)),
        "{error:?}"
    );
    let mut config = admin::CategoryConfig::default();
    config.retention = Some(window(too_long));
    let error = f
        .admin
        .register_category(pges_core::category!("parts"), config)
        .await
        .unwrap_err();
    assert!(
        matches!(error, admin::RegisterCategoryError::KeepTooLong(_)),
        "{error:?}"
    );
    let registered: i64 =
        sqlx::query_scalar("SELECT count(*) FROM es.categories WHERE name = 'parts'")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(registered, 0);

    f.admin
        .set_retention(jobs, window(retention::Retention::MAX_KEEP))
        .await?;
    f.admin
        .set_retention(
            pges_core::category!("orders"),
            retention::Retention::SnapshotAndTruncate {
                keep: retention::Retention::MAX_KEEP,
            },
        )
        .await?;
    let report = f.apply().await?;
    assert!(refused(&report).is_empty(), "{report:?}");
    assert!(f.exists(&f.leaf(3).await?).await?);

    f.finish().await
}

#[tokio::test]
async fn an_archive_policy_is_refused() -> Result<()> {
    let f = Fixture::new().await?;
    f.pool
        .execute("UPDATE es.categories SET retention = 2, retain_for = interval '1 day' WHERE name = 'jobs'")
        .await?;

    let report = f.apply().await?;
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            None,
            retention::RefusalReason::UnsupportedPolicy
        )]
    );
    assert!(f.exists(&f.leaf(3).await?).await?);

    f.finish().await
}

#[tokio::test]
async fn prune_log_removes_a_window_categorys_rows_where_another_pins_the_log() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let mut conn = f.db.connect().await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 1).await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 2).await?;

    let at = f.id_at(3, 1).await?;
    f.order(stream::StreamId::new_v7(), at).await?;
    for (months_back, day) in [(3, 2), (3, 3), (2, 2)] {
        let at = f.id_at(months_back, day).await?;
        f.job(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("old"),
        )
        .await?;
    }
    f.sequence().await?;
    // Newer commits land in log partition 1, so partition 0 is full.
    let at = f.id_now();
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("new"),
    )
    .await?;
    f.sequence_from(100_000_000).await?;

    // The order keeps log partition 0.
    let report = f.apply().await?;
    assert!(report.log_partitions.is_empty(), "{report:?}");
    assert_eq!(f.horizon("jobs").await?, (4, 4));

    let pruned = f.admin.prune_log(common::JOBS).await?;
    assert_eq!(pruned.rows, 3);
    assert!(pruned.log_partitions.is_empty());
    let left: Vec<(i64, String)> = sqlx::query_as(
        "SELECT l.last_position, c.name FROM es.log l JOIN es.categories c USING (category_id)
         ORDER BY l.last_position",
    )
    .fetch_all(&f.pool)
    .await?;
    assert_eq!(
        left,
        [(1, "orders".to_owned()), (100_000_000, "jobs".to_owned())]
    );
    assert!(f.exists("log_0000").await?);

    // Nothing more to prune.
    assert_eq!(f.admin.prune_log(common::JOBS).await?.rows, 0);
    let unknown = pges_core::category!("unknown");
    let error = f.admin.prune_log(unknown).await.unwrap_err();
    assert!(
        matches!(error, retention::PruneLogError::UnknownCategory(_)),
        "{error:?}"
    );

    f.finish().await
}

#[tokio::test]
async fn a_log_partition_retention_has_passed_for_every_category_is_dropped() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let mut conn = f.db.connect().await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 1).await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 2).await?;

    for (months_back, day) in [(3, 2), (2, 2)] {
        let at = f.id_at(months_back, day).await?;
        f.job(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("old"),
        )
        .await?;
    }
    f.sequence().await?;
    let at = f.id_now();
    f.order(stream::StreamId::new_v7(), at).await?;
    f.sequence_from(100_000_000).await?;

    let report = f.apply().await?;
    assert_eq!(report.log_partitions, ["log_0000"], "{report:?}");
    assert!(!f.exists("log_0000").await?);
    assert!(f.exists("log_0001").await? && f.exists("log_0002").await?);

    // Partition 1 is not full, and partition 2 is the newest.
    let again = f.apply().await?;
    assert!(again.log_partitions.is_empty(), "{again:?}");

    f.finish().await
}

/// A full log partition with a row above the store's coarse high-water mark stays, even when retention has
/// passed every row in it. Here it holds the store's newest row: a sequencer that stopped before it stored its
/// token would continue from the mark and hand that row's position out again.
#[tokio::test]
async fn a_log_partition_with_rows_above_the_coarse_mark_stays() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let mut conn = f.db.connect().await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 1).await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 2).await?;

    // Log partitions span 100 000 000 positions: the second commit takes partition 0's last position.
    for (day, sequenced) in [(2, Mark::Raised), (3, Mark::Kept)] {
        let at = f.id_at(3, day).await?;
        f.job(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("old"),
        )
        .await?;
        match sequenced {
            Mark::Raised => f.sequence_from(99_999_998).await?,
            Mark::Kept => f.sequence_unmarked(1).await?,
        }
    }

    let report = f.apply().await?;
    assert!(report.log_partitions.is_empty(), "{report:?}");
    assert!(f.exists("log_0000").await?);
    let newest: i64 = sqlx::query_scalar("SELECT max(last_position) FROM es.log")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(newest, 99_999_999);

    f.finish().await
}

/// Whether a fixture's sequencing raised the store's coarse high-water mark.
enum Mark {
    Raised,
    Kept,
}

#[tokio::test]
async fn a_run_interrupted_before_the_drop_is_finished_by_the_next() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    for day in [2, 20] {
        let at = f.id_at(3, day).await?;
        f.job(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("old"),
        )
        .await?;
    }
    f.sequence().await?;
    let oldest = f.leaf(3).await?;

    // A lock on the category partition makes every detach attempt time out.
    let mut blocker = f.db.connect().await?;
    blocker.execute("BEGIN").await?;
    blocker
        .execute("LOCK TABLE es.commits_jobs IN SHARE UPDATE EXCLUSIVE MODE")
        .await?;
    let error = f.apply().await.unwrap_err();
    assert!(
        matches!(error, retention::RetentionError::Database(_)),
        "{error:?}"
    );
    blocker.execute("ROLLBACK").await?;

    // The horizon is recorded, the scan start is not: the leaf is still there.
    assert!(f.exists(&oldest).await?);
    assert_eq!(f.horizon("jobs").await?, (2, 0));
    assert_eq!(f.admin.prune_log(common::JOBS).await?.rows, 0);

    let report = f.apply().await?;
    assert!(report.refused.is_empty(), "{report:?}");
    assert_eq!(dropped(&report)[0], oldest.as_str());
    assert!(!f.exists(&oldest).await?);
    assert_eq!(f.horizon("jobs").await?, (2, 2));

    f.finish().await
}

/// The statements that read a leaf's bound from the catalog can be planned to read it for every partition
/// in the database before they keep only the category's leaves, for example with a hash join. A log
/// partition's bound (`TO ('100000000')`) is not a commit id, and must not fail them.
#[tokio::test]
async fn leaf_bounds_are_read_under_any_join_plan() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let at = f.id_at(3, 2).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("old"),
    )
    .await?;
    f.sequence().await?;
    f.db.connect()
        .await?
        .execute(sqlx::AssertSqlSafe(format!(
            "ALTER ROLE CURRENT_USER IN DATABASE {0} SET enable_nestloop = off;
             ALTER ROLE CURRENT_USER IN DATABASE {0} SET enable_mergejoin = off",
            f.db.name()
        )))
        .await?;
    let pool = f.db.pool().await?;
    let admin = admin::Admin::new(pool.clone(), STORE_NAME);

    let mut failed = Vec::new();
    if let Err(error) = admin.maintain().await {
        failed.push(format!("maintain: {error:?}"));
    }
    if let Err(error) = admin.partition_headroom().await {
        failed.push(format!("partition_headroom: {error:?}"));
    }
    if let Err(error) = admin.freeze_closed_partitions().await {
        failed.push(format!("freeze_closed_partitions: {error:?}"));
    }
    f.limits(MAX_TXN_AGE).await?;
    match admin.apply_retention(&f.config).await {
        Ok(report) => assert_eq!(dropped(&report)[0], f.leaf(3).await?.as_str(), "{report:?}"),
        Err(error) => failed.push(format!("apply_retention: {error:?}")),
    }
    assert!(failed.is_empty(), "{failed:#?}");

    pool.close().await;
    f.finish().await
}

/// A commit deleted before it was sequenced keeps its record while its log row may still come, after the
/// horizon. Once a commit that started after the leaf's last one ended has a row, the deleted commit's row
/// would have come before it: the sequencer never gives it one (as `resequence` after a lost slot does not),
/// so the next leaf dropped forgets the record.
#[tokio::test]
async fn a_commit_deleted_before_it_was_sequenced_leaves_no_record() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let at = f.id_at(3, 2).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("kept"),
    )
    .await?;
    f.sequence().await?;
    let deleted = stream::StreamId::new_v7();
    let at = f.id_at(3, 3).await?;
    let gone = f
        .job(
            deleted,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("gone"),
        )
        .await?;
    f.store
        .delete_stream::<JobEvent>(deleted, gone.last_version())
        .await?;
    // Unsequenced, like the stream's tombstone: the scan of the oldest leaf finds no row past it.
    let at = f.id_at(2, 2).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("next"),
    )
    .await?;

    let report = f.apply().await?;
    assert_eq!(dropped(&report), [f.leaf(3).await?.as_str()], "{report:?}");
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(f.leaf(2).await?),
            retention::RefusalReason::NotSequenced
        )]
    );
    assert_eq!(deleted_commits(&f.pool).await?, [gone.commit_id.as_uuid()]);

    // The next leaf's commit and the tombstone get rows; the deleted commit never does.
    f.sequence().await?;
    let report = f.apply().await?;
    assert_eq!(dropped(&report)[0], f.leaf(2).await?.as_str(), "{report:?}");
    assert!(deleted_commits(&f.pool).await?.is_empty());

    f.finish().await
}

/// Inside the range `resequence` wrote, log rows are in commit id order, so a later leaf's commit can sit
/// past the rows of the leaf retention drops. A stream deleted there keeps its record until its own leaf
/// goes, and `prune_log` never removes its row first.
#[tokio::test]
async fn a_stream_deleted_in_the_resequenced_range_leaves_no_record() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let mut appended = Vec::new();
    for (months_back, day) in [(2, 2), (3, 4), (3, 5), (2, 3)] {
        let at = f.id_at(months_back, day).await?;
        let stream = stream::StreamId::new_v7();
        let result = f
            .job(
                stream,
                version::ExpectedVersion::NoStream,
                at,
                JobEvent::created("job"),
            )
            .await?;
        appended.push((stream, result));
    }
    // Position 1 is sequenced as usual; `resequence` wrote 2 to 4 in commit id order, so the older leaf's
    // commits come after a newer leaf's, and the newer leaf's deleted commit comes last.
    let commits: Vec<Uuid> = appended
        .iter()
        .map(|(_, result)| result.commit_id.as_uuid())
        .collect();
    sqlx::query(
        "INSERT INTO es.log (last_position, commit_id, category_id, event_count)
         SELECT p.position, p.commit_id, c.category_id, 1
         FROM unnest($1::uuid[]) WITH ORDINALITY AS p(commit_id, position)
         JOIN es.categories c ON c.name = 'jobs'",
    )
    .bind(&commits)
    .execute(&f.pool)
    .await?;
    sqlx::query(
        "UPDATE es.categories SET resequenced_from = 2, resequenced_through = 4 WHERE name = 'jobs'",
    )
    .execute(&f.pool)
    .await?;
    f.sequence().await?;
    let (older_deleted, newer_deleted) = (&appended[2], &appended[3]);
    for (stream, result) in [older_deleted, newer_deleted] {
        f.store
            .delete_stream::<JobEvent>(*stream, result.last_version())
            .await?;
    }
    // Unsequenced: keeps the newer leaf.
    let at = f.id_at(2, 4).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("unsequenced"),
    )
    .await?;

    let report = f.apply().await?;
    assert_eq!(dropped(&report), [f.leaf(3).await?.as_str()], "{report:?}");
    assert_eq!(f.horizon("jobs").await?, (3, 0));
    assert_eq!(
        deleted_commits(&f.pool).await?,
        [newer_deleted.1.commit_id.as_uuid()]
    );
    assert_eq!(f.admin.prune_log(common::JOBS).await?.rows, 0);

    let at = f.id_now();
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("now"),
    )
    .await?;
    f.sequence().await?;
    let report = f.apply().await?;
    assert_eq!(dropped(&report)[0], f.leaf(2).await?.as_str(), "{report:?}");
    assert!(deleted_commits(&f.pool).await?.is_empty());
    f.admin.prune_log(common::JOBS).await?;
    let leaked = leaked_deleted_commits(&f.pool).await?;
    assert!(leaked.is_empty(), "records without a log row: {leaked:?}");

    f.finish().await
}

/// The `deleted_commits` rows whose log row is gone. Nothing can match them any more.
async fn leaked_deleted_commits(pool: &PgPool) -> Result<Vec<Uuid>> {
    Ok(sqlx::query_scalar(
        "SELECT d.commit_id FROM es.deleted_commits d
         WHERE NOT EXISTS (SELECT 1 FROM es.log l WHERE l.commit_id = d.commit_id)
         ORDER BY d.commit_id",
    )
    .fetch_all(pool)
    .await?)
}

/// A leaf with a stream to delete, sequenced, and a session holding a lock on the leaf that keeps
/// retention's detach from starting. Returns the stream, its append, the leaf and the session with its pid.
async fn leaf_held_before_its_detach(
    f: &mut Fixture,
) -> Result<(
    stream::StreamId,
    append::AppendResult,
    String,
    sqlx::PgConnection,
    i32,
)> {
    f.window(7 * DAY).await?;
    let deleted = stream::StreamId::new_v7();
    let at = f.id_at(3, 2).await?;
    let appended = f
        .job(
            deleted,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("gone"),
        )
        .await?;
    let at = f.id_at(3, 3).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("kept"),
    )
    .await?;
    f.sequence().await?;
    let leaf = f.leaf(3).await?;

    let mut holder = f.db.connect().await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await?;
    holder.execute("BEGIN").await?;
    holder
        .execute(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE es.{leaf} IN SHARE UPDATE EXCLUSIVE MODE"
        )))
        .await?;

    Ok((deleted, appended, leaf, holder, pid))
}

/// A stream deleted after retention raised the horizon but before the leaf's detach began still has its
/// commits in the leaf, so `delete_stream` records them. Retention forgets them once the leaf is gone, before
/// it raises the scan start: `prune_log` then removes their log rows, and a record left behind would never
/// match a log row again.
#[tokio::test]
async fn a_stream_deleted_while_its_leaf_is_detached_leaves_no_record() -> Result<()> {
    let mut f = Fixture::new().await?;
    let (deleted, appended, leaf, mut holder, holder_pid) =
        leaf_held_before_its_detach(&mut f).await?;

    f.limits(MAX_TXN_AGE).await?;
    let applying = {
        let (admin, config) = (f.admin.clone(), f.config.clone());
        tokio::spawn(async move { admin.apply_retention(&config).await })
    };
    wait_blocked(&f.pool, None, holder_pid, "the detach never waited").await?;
    assert_eq!(f.horizon("jobs").await?, (2, 0));

    f.store
        .delete_stream::<JobEvent>(deleted, appended.last_version())
        .await?;
    assert_eq!(
        deleted_commits(&f.pool).await?,
        [appended.commit_id.as_uuid()]
    );
    holder.execute("ROLLBACK").await?;

    let report = applying.await??;
    assert_eq!(dropped(&report)[0], leaf.as_str(), "{report:?}");
    assert_eq!(f.horizon("jobs").await?, (2, 2));
    assert_eq!(f.admin.prune_log(common::JOBS).await?.rows, 2);
    let leaked = leaked_deleted_commits(&f.pool).await?;
    assert!(leaked.is_empty(), "records without a log row: {leaked:?}");
    assert!(deleted_commits(&f.pool).await?.is_empty());

    f.finish().await
}

/// The same when the detach is interrupted after its first transaction: the next run finishes it and then
/// forgets the records.
#[tokio::test]
async fn a_stream_deleted_before_an_interrupted_detach_leaves_no_record() -> Result<()> {
    let mut f = Fixture::new().await?;
    // An older transaction on the category partition, which the detach's second transaction waits for.
    let mut reader = f.db.connect().await?;
    let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut reader)
        .await?;
    let (deleted, appended, leaf, mut holder, holder_pid) =
        leaf_held_before_its_detach(&mut f).await?;
    // Keeps the next leaf: the records must go with their own leaf, not with a later one.
    let at = f.id_at(2, 2).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("unsequenced"),
    )
    .await?;
    reader.execute("BEGIN").await?;
    reader
        .execute("LOCK TABLE es.commits_jobs IN ACCESS SHARE MODE")
        .await?;

    f.limits(MAX_TXN_AGE).await?;
    let applying = {
        let (admin, config) = (f.admin.clone(), f.config.clone());
        tokio::spawn(async move { admin.apply_retention(&config).await })
    };
    wait_blocked(&f.pool, None, holder_pid, "the detach never waited").await?;
    f.store
        .delete_stream::<JobEvent>(deleted, appended.last_version())
        .await?;
    holder.execute("ROLLBACK").await?;

    // The detach's first transaction commits; its second keeps timing out waiting for the reader.
    wait_blocked(&f.pool, None, reader_pid, "the detach never waited again").await?;
    let error = applying.await?.unwrap_err();
    assert!(
        matches!(error, retention::RetentionError::Database(_)),
        "{error:?}"
    );
    reader.execute("ROLLBACK").await?;
    let pending: bool = sqlx::query_scalar(
        "SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = to_regclass('es.' || $1)",
    )
    .bind(&leaf)
    .fetch_one(&f.pool)
    .await?;
    assert!(pending, "the detach's first transaction did not commit");
    assert_eq!(
        deleted_commits(&f.pool).await?,
        [appended.commit_id.as_uuid()]
    );

    let report = f.apply().await?;
    assert_eq!(dropped(&report), [leaf.as_str()], "{report:?}");
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(f.leaf(2).await?),
            retention::RefusalReason::NotSequenced
        )]
    );
    assert!(deleted_commits(&f.pool).await?.is_empty());

    f.finish().await
}

/// A writer that holds a stream's row for longer than the maintenance session's lock wait refuses that
/// stream's leaf, and only it: the run goes on with the next category and the log partitions, and the next
/// run drops the leaf.
#[tokio::test]
async fn a_stream_locked_by_a_writer_refuses_only_its_leaf() -> Result<()> {
    a_lock_refuses_only_its_leaf(|job| {
        sqlx::query("SELECT 1 FROM es.streams WHERE stream_id = $1 FOR NO KEY UPDATE").bind(job)
    })
    .await
}

/// The same for the category's row, which the horizon's transaction updates after the floors.
#[tokio::test]
async fn a_category_locked_by_a_writer_refuses_only_its_leaf() -> Result<()> {
    a_lock_refuses_only_its_leaf(|_| {
        sqlx::query("SELECT 1 FROM es.categories WHERE name = 'jobs' FOR NO KEY UPDATE")
    })
    .await
}

/// Holds the lock `lock` takes (given the jobs stream's id) while retention runs, then checks that only the
/// jobs leaf is refused, and that the next run drops it.
async fn a_lock_refuses_only_its_leaf(
    lock: impl FnOnce(Uuid) -> sqlx::query::Query<'static, sqlx::Postgres, sqlx::postgres::PgArguments>,
) -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    f.admin
        .set_retention(
            common::ORDERS,
            retention::Retention::Window {
                keep: 7 * DAY,
                then: retention::AfterWindow::Drop,
            },
        )
        .await?;
    let mut conn = f.db.connect().await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 1).await?;
    pges_testing::create_log_partition(&mut conn, &STORE_NAME, 2).await?;
    // The order takes log partition 0's last position, the job the first of partition 1.
    let at = f.id_at(3, 2).await?;
    f.order(stream::StreamId::new_v7(), at).await?;
    f.sequence_from(99_999_999).await?;
    let job = stream::StreamId::new_v7();
    let at = f.id_at(3, 3).await?;
    f.job(
        job,
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("old"),
    )
    .await?;
    f.sequence().await?;
    let (jobs_leaf, orders_leaf) = (f.leaf(3).await?, f.leaf(3).await?.replace("jobs", "orders"));

    // A unit of work on the stream, as long as the store allows.
    let mut writer = f.pool.begin().await?;
    lock(job.as_uuid()).execute(&mut *writer).await?;
    let report = f.apply().await?;
    assert_eq!(
        refused(&report),
        [(
            "jobs".into(),
            Some(jobs_leaf.clone()),
            retention::RefusalReason::Busy
        )],
        "{report:?}"
    );
    assert!(f.exists(&jobs_leaf).await?);
    assert_eq!(f.horizon("jobs").await?, (0, 0));
    assert!(
        dropped(&report).contains(&orders_leaf.as_str()),
        "{report:?}"
    );
    assert_eq!(report.log_partitions, ["log_0000"], "{report:?}");
    writer.rollback().await?;

    let report = f.apply().await?;
    assert!(report.refused.is_empty(), "{report:?}");
    assert!(dropped(&report).contains(&jobs_leaf.as_str()), "{report:?}");
    assert!(!f.exists(&jobs_leaf).await?);

    f.finish().await
}

/// Waits until the backend `pid` (any backend of the test's database, if `None`) waits for a lock that
/// `holder` holds.
async fn wait_blocked(pool: &PgPool, pid: Option<i32>, holder: i32, what: &str) -> Result<()> {
    for _ in 0..1000 {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE datname = current_database() AND pid = coalesce($1, pid)
                              AND $2 = ANY(pg_blocking_pids(pid)))",
        )
        .bind(pid)
        .bind(holder)
        .fetch_one(pool)
        .await?;
        if blocked {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    panic!("{what}")
}

/// Retention raises floors in stream id order, the order `append_many` locks streams in, so the two never
/// wait on each other in opposite orders. Here retention waits for the middle one of the leaf's streams, held
/// by another writer: by then it holds every stream below it and none above it. A batch on the middle and
/// the lowest stream queues behind it, and once the writer ends, both finish.
#[tokio::test]
async fn floors_are_raised_in_the_lock_order_of_append_many() -> Result<()> {
    let mut f = Fixture::new().await?;
    let mut streams = Vec::new();
    for day in 1..=24 {
        let id = stream::StreamId::new_v7();
        let at = f.id_at(3, day).await?;
        f.job(
            id,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("old"),
        )
        .await?;
        streams.push(id);
    }
    streams.sort_by_key(|id| id.as_uuid());
    let (first, middle) = (streams[0], streams[streams.len() / 2]);
    let leaf = pges_postgres::sql::template::Values::new()
        .store(&STORE_NAME)
        .ident(
            pges_postgres::sql::template::IdentPlaceholder::Leaf,
            &pges_postgres::sql::template::Ident::new(f.leaf(3).await?).unwrap(),
        );
    let raise_floors = pges_postgres::sql::statement::RAISE_FLOORS.render(&leaf);

    let mut writer = f.db.connect().await?;
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut writer)
        .await?;
    writer.execute("BEGIN").await?;
    sqlx::query("SELECT 1 FROM es.streams WHERE stream_id = $1 FOR UPDATE")
        .bind(middle.as_uuid())
        .execute(&mut writer)
        .await?;

    let mut retention = f.db.connect().await?;
    let retention_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut retention)
        .await?;
    let raising = tokio::spawn(async move {
        retention.execute("BEGIN").await?;
        retention
            .execute(pges_postgres::sql::statement::PROBE_JOINS.sql())
            .await?;
        let raised: (i64, i64, Option<Uuid>) = sqlx::query_as(sqlx::AssertSqlSafe(raise_floors))
            .bind(Uuid::nil())
            .bind(1_000_i64)
            .fetch_one(&mut retention)
            .await?;
        retention.execute("COMMIT").await?;
        anyhow::Ok(raised)
    });
    wait_blocked(
        &f.pool,
        Some(retention_pid),
        writer_pid,
        "retention never waited for the writer",
    )
    .await?;

    let free: Vec<Uuid> = sqlx::query_scalar(
        "SELECT stream_id FROM es.streams WHERE stream_id = ANY($1)
         ORDER BY stream_id FOR NO KEY UPDATE SKIP LOCKED",
    )
    .bind(streams.iter().map(|id| id.as_uuid()).collect::<Vec<_>>())
    .fetch_all(&f.pool)
    .await?;
    let above: Vec<Uuid> = streams[streams.len() / 2 + 1..]
        .iter()
        .map(|id| id.as_uuid())
        .collect();
    assert_eq!(
        free, above,
        "retention must hold exactly the streams below the middle one"
    );

    let batch = {
        let store = f.store.clone();
        tokio::spawn(async move {
            let events = [JobEvent::assigned()];
            store
                .append_many([
                    append::AppendEntry::new(middle, version::ExpectedVersion::Any, &events),
                    append::AppendEntry::new(first, version::ExpectedVersion::Any, &events),
                ])
                .await
        })
    };
    wait_blocked(
        &f.pool,
        None,
        retention_pid,
        "the batch never waited for retention",
    )
    .await?;

    writer.execute("COMMIT").await?;
    let (covered, raised, _) = raising.await??;
    assert_eq!((covered, raised), (24, 24));
    let appended = batch.await?;
    assert!(appended.is_ok(), "{appended:?}");

    f.finish().await
}

/// Retention allows for the skew the store records, not a default of its own: while the store lets
/// writers append commits months in the past, a leaf from three months ago is not past retention.
#[tokio::test]
async fn retention_allows_for_the_stores_recorded_skew() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    let at = f.id_at(3, 2).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("old"),
    )
    .await?;
    f.sequence().await?;
    let oldest = f.leaf(3).await?;

    let report = f.admin.apply_retention(&f.config).await?;
    assert!(
        report.dropped.is_empty() && report.refused.is_empty(),
        "{report:?}"
    );
    assert!(f.exists(&oldest).await?);

    let report = f.apply().await?;
    assert_eq!(dropped(&report)[0], oldest.as_str(), "{report:?}");

    f.finish().await
}

/// `prune_log` keeps a row at or below the scan start whose commit still exists: a resequence would
/// otherwise take that commit for one the sequencer never saw.
#[tokio::test]
async fn prune_log_keeps_the_rows_of_commits_that_still_exist() -> Result<()> {
    let mut f = Fixture::new().await?;
    for _ in 0..2 {
        let at = f.id_now();
        f.job(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("kept"),
        )
        .await?;
    }
    f.sequence().await?;
    f.pool
        .execute("UPDATE es.categories SET retention_scan_from = 2 WHERE name = 'jobs'")
        .await?;

    let pruned = f.admin.prune_log(common::JOBS).await?;
    assert_eq!(pruned.rows, 0);
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM es.log")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(left, 2);

    f.finish().await
}

/// `prune_log` keeps the rows above the store's coarse high-water mark, even of commits retention dropped:
/// a sequencer that stopped before it stored its token continues from the newest log row next time, and
/// without those rows it would hand their positions out again.
#[tokio::test]
async fn prune_log_keeps_the_rows_above_the_coarse_mark() -> Result<()> {
    let mut f = Fixture::new().await?;
    f.window(7 * DAY).await?;
    for day in [2, 3] {
        let at = f.id_at(3, day).await?;
        f.job(
            stream::StreamId::new_v7(),
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("old"),
        )
        .await?;
    }
    f.sequence().await?;
    // A backlogged old commit, sequenced by a leader that stopped before it raised the mark.
    let at = f.id_at(3, 4).await?;
    f.job(
        stream::StreamId::new_v7(),
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("late"),
    )
    .await?;
    f.sequence_unmarked(1).await?;

    let report = f.apply().await?;
    let old = f.leaf(3).await?;
    assert!(dropped(&report).contains(&old.as_str()), "{report:?}");
    assert_eq!(
        f.horizon("jobs").await?.1,
        3,
        "the scan reached the newest row"
    );

    let pruned = f.admin.prune_log(common::JOBS).await?;
    assert_eq!(pruned.rows, 2);
    let left: Vec<i64> = sqlx::query_scalar("SELECT last_position FROM es.log")
        .fetch_all(&f.pool)
        .await?;
    assert_eq!(left, [3], "prune_log deleted a row above the mark");

    f.finish().await
}

/// Whether a session of the test's database waits for a lock within five seconds.
async fn lock_waited_for(f: &Fixture) -> Result<bool> {
    for _ in 0..500 {
        let blocked: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&f.pool)
        .await?;
        if blocked > 0 {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    Ok(false)
}

/// Truncates `stream` up to `floor` as retention does, raising its floor and then dropping `leaf`, while
/// `read` waits between reading the stream's head and fetching its first page (held there by a lock on
/// `commits_jobs`). With `snapshot` (the append of the stream's head and the state there), first saves that
/// snapshot, for the truncation to rely on. Returns what `read` returned.
async fn truncate_during<T: Send + 'static>(
    f: &Fixture,
    stream: stream::StreamId,
    floor: i64,
    leaf: &str,
    snapshot: Option<(&append::AppendResult, &Job)>,
    read: impl Future<Output = T> + Send + 'static,
) -> Result<T> {
    let mut tx = f.pool.begin().await?;
    tx.execute("LOCK TABLE es.commits_jobs IN ACCESS EXCLUSIVE MODE")
        .await?;
    let reading = tokio::spawn(read);
    assert!(
        lock_waited_for(f).await?,
        "the read never waited for its page"
    );
    if let Some((head, state)) = snapshot {
        save_snapshot(&mut tx, stream, head, state).await?;
    }
    sqlx::query("UPDATE es.streams SET floor_version = $2 WHERE stream_id = $1")
        .bind(stream.as_uuid())
        .bind(floor)
        .execute(&mut *tx)
        .await?;
    tx.execute(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE es.commits_jobs DETACH PARTITION es.{leaf}; DROP TABLE es.{leaf}"
    )))
    .await?;
    tx.commit().await?;

    Ok(reading.await?)
}

/// Retention can raise a stream's floor and drop its oldest commits after a read checked the floor and before
/// it fetched them. The read then fails as truncated instead of returning the stream without its start.
#[tokio::test]
async fn a_read_that_retention_truncates_midway_fails_as_truncated() -> Result<()> {
    let mut f = Fixture::new().await?;
    let (job, short) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
    let at = f.id_at(3, 2).await?;
    let created = f
        .job(
            job,
            version::ExpectedVersion::NoStream,
            at,
            JobEvent::created("long"),
        )
        .await?;
    let at = f.id_at(2, 2).await?;
    f.job(
        short,
        version::ExpectedVersion::NoStream,
        at,
        JobEvent::created("short"),
    )
    .await?;
    let at = f.id_now();
    f.job(job, created.expected(), at, JobEvent::assigned())
        .await?;

    // A load whose first version is gone.
    let store = f.store.clone();
    let leaf = f.leaf(3).await?;
    let loaded = truncate_during(&f, job, 1, &leaf, None, async move {
        store.load::<Job>(job).await
    })
    .await?;
    match loaded {
        Err(load::LoadError::Read(read::ReadError::Truncated { floor, .. })) => {
            assert_eq!(floor, v(1));
        }
        other => panic!("expected Truncated, got {other:?}"),
    }

    // A read of a stream whose every version is gone.
    let store = f.store.clone();
    let leaf = f.leaf(2).await?;
    let read = truncate_during(&f, short, 1, &leaf, None, async move {
        store
            .read_stream::<JobEvent>(short, version::Version::FIRST)
            .try_collect::<Vec<_>>()
            .await
    })
    .await?;
    match read {
        Err(read::ReadError::Truncated { floor, .. }) => assert_eq!(floor, v(1)),
        other => panic!("expected Truncated, got {other:?}"),
    }

    f.finish().await
}

/// Runs `load` held between its head read and its snapshot read by a lock on `snapshots`. Meanwhile a writer
/// appends an event to `stream` after `head` and saves `state` as the snapshot at the new version, as
/// `save_snapshot` writes it; then `truncate` (a floor and a leaf), if given, truncates the stream as
/// retention would, under that snapshot. Returns what `load` returned.
async fn snapshot_during(
    f: &mut Fixture,
    stream: stream::StreamId,
    head: &append::AppendResult,
    state: &Job,
    truncate: Option<(i64, String)>,
    load: impl Future<Output = Result<load::Loaded<Job>, load::LoadError>> + Send + 'static,
) -> Result<Result<load::Loaded<Job>, load::LoadError>> {
    let mut tx = f.pool.begin().await?;
    tx.execute("LOCK TABLE es.snapshots IN ACCESS EXCLUSIVE MODE")
        .await?;
    let loading = tokio::spawn(load);
    assert!(
        lock_waited_for(f).await?,
        "the load never waited for the snapshot"
    );

    let at = f.id_now();
    let appended = f
        .job(stream, head.expected(), at, JobEvent::assigned())
        .await?;
    save_snapshot(&mut tx, stream, &appended, state).await?;
    if let Some((floor, leaf)) = truncate {
        sqlx::query("UPDATE es.streams SET floor_version = $2 WHERE stream_id = $1")
            .bind(stream.as_uuid())
            .bind(floor)
            .execute(&mut *tx)
            .await?;
        tx.execute(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE es.commits_jobs DETACH PARTITION es.{leaf}; DROP TABLE es.{leaf}"
        )))
        .await?;
    }
    tx.commit().await?;

    Ok(loading.await?)
}

/// Saves `state` as `stream`'s snapshot at the version and commit of `head`, as `save_snapshot` writes it.
async fn save_snapshot(
    tx: &mut sqlx::PgConnection,
    stream: stream::StreamId,
    head: &append::AppendResult,
    state: &Job,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO es.snapshots (version, stream_id, commit_id, category_id, state_version, format, state)
         SELECT $2, $1, $3, category_id, 1, 1, $4 FROM es.categories WHERE name = 'jobs'
         ON CONFLICT (stream_id) DO UPDATE
         SET version = EXCLUDED.version, commit_id = EXCLUDED.commit_id, state = EXCLUDED.state",
    )
    .bind(stream.as_uuid())
    .bind(head.last_version().to_i64())
    .bind(head.commit_id.as_uuid())
    .bind(serde_json::to_vec(state)?)
    .execute(tx)
    .await?;

    Ok(())
}

/// A snapshot saved between a `load_snapshotted`'s head read and its snapshot read is above the head's
/// version. The load must not ignore it and replay a truncated stream from the start: retention dropped
/// those versions because a snapshot covers them. Seen in the invariants harness as `Truncated` from a
/// writer's `load_snapshotted` while other writers appended to the stream and saved snapshots.
#[tokio::test]
async fn a_snapshot_saved_during_a_load_of_a_truncated_stream_is_used() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut f = Fixture::new().await?;
        f.admin
            .set_retention(
                common::JOBS,
                retention::Retention::SnapshotAndTruncate { keep: 7 * DAY },
            )
            .await?;
        let (floored, live) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
        let at = f.id_at(3, 2).await?;
        let created = f
            .job(
                floored,
                version::ExpectedVersion::NoStream,
                at,
                JobEvent::created("floored"),
            )
            .await?;
        let at = f.id_at(2, 2).await?;
        let live_created = f
            .job(
                live,
                version::ExpectedVersion::NoStream,
                at,
                JobEvent::created("live"),
            )
            .await?;
        let at = f.id_now();
        let floored_head = f
            .job(floored, created.expected(), at, JobEvent::assigned())
            .await?;
        let at = f.id_now();
        let live_head = f
            .job(live, live_created.expected(), at, JobEvent::assigned())
            .await?;
        let loaded = f.store.load_snapshotted::<Job>(floored).await?;
        f.store.save_snapshot(&loaded).await?;
        // Retention drops the leaf holding version 1 of `floored`, under its snapshot at version 2, and
        // keeps the next, where `live` has no snapshot.
        f.sequence().await?;
        let report = f.apply().await?;
        assert_eq!(dropped(&report), [f.leaf(3).await?.as_str()], "{report:?}");

        // The floor is already raised when the load reads the head at version 2; the snapshot it then reads
        // is at version 3.
        let store = f.store.clone();
        let want = Job {
            titles: vec!["floored".into()],
            assignments: 2,
        };
        let loaded = snapshot_during(&mut f, floored, &floored_head, &want, None, async move {
            store.load_snapshotted::<Job>(floored).await
        })
        .await?;
        match loaded {
            Ok(loaded) => {
                assert_eq!(loaded.version(), Some(v(3)));
                assert_eq!(loaded.state(), &want);
            }
            Err(error) => panic!("load_snapshotted of the floored stream: {error:?}"),
        }

        // The floor is raised, and version 1 dropped, after the load read the head at version 2 and before
        // it read the snapshot at version 3: a replay from the start finds version 1 gone.
        let store = f.store.clone();
        let want = Job {
            titles: vec!["live".into()],
            assignments: 2,
        };
        let leaf = f.leaf(2).await?;
        let loaded = snapshot_during(
            &mut f,
            live,
            &live_head,
            &want,
            Some((1, leaf)),
            async move { store.load_snapshotted::<Job>(live).await },
        )
        .await?;
        match loaded {
            Ok(loaded) => {
                assert_eq!(loaded.version(), Some(v(3)));
                assert_eq!(loaded.state(), &want);
            }
            Err(error) => {
                panic!("load_snapshotted of the stream truncated during the load: {error:?}")
            }
        }

        f.finish().await
    })
    .await?
}

/// Retention can save a snapshot, raise the floor above where a `load_snapshotted`'s replay starts and drop
/// those versions after the load read the head and the snapshot, and before its replay fetched them. The load
/// must start again from the new snapshot, not fail as truncated. Seen in the invariants harness as
/// `Truncated` from a writer's `load_snapshotted` while retention ran.
#[tokio::test]
async fn a_load_that_retention_truncates_during_its_replay_starts_again() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut f = Fixture::new().await?;
        let (stale, fresh) = (stream::StreamId::new_v7(), stream::StreamId::new_v7());
        let at = f.id_at(3, 2).await?;
        let created = f
            .job(
                stale,
                version::ExpectedVersion::NoStream,
                at,
                JobEvent::created("stale"),
            )
            .await?;
        let loaded = f.store.load_snapshotted::<Job>(stale).await?;
        f.store.save_snapshot(&loaded).await?;
        let at = f.id_at(2, 2).await?;
        let assigned = f
            .job(stale, created.expected(), at, JobEvent::assigned())
            .await?;
        let at = f.id_now();
        let stale_head = f
            .job(stale, assigned.expected(), at, JobEvent::assigned())
            .await?;
        let at = f.id_at(3, 3).await?;
        let created = f
            .job(
                fresh,
                version::ExpectedVersion::NoStream,
                at,
                JobEvent::created("fresh"),
            )
            .await?;
        let at = f.id_now();
        let fresh_head = f
            .job(fresh, created.expected(), at, JobEvent::assigned())
            .await?;

        // The load starts from the snapshot at version 1. A snapshot at version 3 is saved, and version 2
        // dropped, before the replay reads it.
        let store = f.store.clone();
        let want = Job {
            titles: vec!["stale".into()],
            assignments: 2,
        };
        let leaf = f.leaf(2).await?;
        let snapshot = Some((&stale_head, &want));
        let loaded = truncate_during(&f, stale, 2, &leaf, snapshot, async move {
            store.load_snapshotted::<Job>(stale).await
        })
        .await?;
        match loaded {
            Ok(loaded) => {
                assert_eq!(loaded.version(), Some(v(3)));
                assert_eq!(loaded.state(), &want);
            }
            Err(error) => panic!("load_snapshotted from a snapshot below the new floor: {error:?}"),
        }

        // The load has no snapshot and replays from the start. A snapshot at version 2 is saved, and
        // version 1 dropped, before the replay reads it.
        let store = f.store.clone();
        let want = Job {
            titles: vec!["fresh".into()],
            assignments: 1,
        };
        let leaf = f.leaf(3).await?;
        let snapshot = Some((&fresh_head, &want));
        let loaded = truncate_during(&f, fresh, 1, &leaf, snapshot, async move {
            store.load_snapshotted::<Job>(fresh).await
        })
        .await?;
        match loaded {
            Ok(loaded) => {
                assert_eq!(loaded.version(), Some(v(2)));
                assert_eq!(loaded.state(), &want);
            }
            Err(error) => panic!("load_snapshotted replaying from the start: {error:?}"),
        }

        f.finish().await
    })
    .await?
}

/// `delete_stream` deletes the snapshot in the transaction that marks the stream deleted. A deletion that
/// commits between a `load_snapshotted`'s head read and its snapshot read leaves a truncated stream without
/// a snapshot: the load fails with `StreamDeleted`, as for a stream deleted before it, not with `Truncated`.
#[tokio::test]
async fn a_load_of_a_truncated_stream_deleted_meanwhile_fails_as_deleted() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut f = Fixture::new().await?;
        let job = stream::StreamId::new_v7();
        let at = f.id_at(3, 2).await?;
        let created = f
            .job(
                job,
                version::ExpectedVersion::NoStream,
                at,
                JobEvent::created("doomed"),
            )
            .await?;
        let at = f.id_now();
        f.job(job, created.expected(), at, JobEvent::assigned())
            .await?;
        let loaded = f.store.load_snapshotted::<Job>(job).await?;
        f.store.save_snapshot(&loaded).await?;
        sqlx::query("UPDATE es.streams SET floor_version = 1 WHERE stream_id = $1")
            .bind(job.as_uuid())
            .execute(&f.pool)
            .await?;
        let leaf = f.leaf(3).await?;
        f.pool
            .execute(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE es.commits_jobs DETACH PARTITION es.{leaf}; DROP TABLE es.{leaf}"
            )))
            .await?;

        // Held between its head read and its snapshot read by a lock on `snapshots`, while the stream is
        // marked deleted and its snapshot deleted, as delete_stream does.
        let mut tx = f.pool.begin().await?;
        tx.execute("LOCK TABLE es.snapshots IN ACCESS EXCLUSIVE MODE")
            .await?;
        let store = f.store.clone();
        let loading = tokio::spawn(async move { store.load_snapshotted::<Job>(job).await });
        assert!(
            lock_waited_for(&f).await?,
            "the load never waited for the snapshot"
        );
        sqlx::query("UPDATE es.streams SET state = 2, stream_key = NULL WHERE stream_id = $1")
            .bind(job.as_uuid())
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM es.snapshots WHERE stream_id = $1")
            .bind(job.as_uuid())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;

        match loading.await? {
            Err(load::LoadError::Read(read::ReadError::StreamDeleted(id))) => assert_eq!(id, job),
            other => panic!("expected StreamDeleted, got {other:?}"),
        }

        f.finish().await
    })
    .await?
}

fn interval(duration: Duration) -> sqlx::postgres::types::PgInterval {
    sqlx::postgres::types::PgInterval {
        months: 0,
        days: 0,
        microseconds: i64::try_from(duration.as_micros()).unwrap(),
    }
}

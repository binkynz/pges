//! The functions the migrations create pin their `search_path`, so neither a caller's `search_path` nor an
//! object another role creates in `public` changes what they call.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use anyhow::Result;
use sqlx::{Connection, Executor};

use pges_core::store_name;
use pges_postgres::store;

/// Another role shadows `uuid_extract_version` in `public`, and a caller puts `public` before `pg_catalog`.
/// `pges.check_commit_id` still calls the built-in and refuses a v4 id with 22023. Before its `search_path`
/// was pinned, it called the impostor, which says 7, and accepted the id.
#[tokio::test]
async fn a_function_in_public_does_not_hijack_the_commit_id_check() -> Result<()> {
    let db = pges_testing::TestDb::new().await?;
    let mut admin = db.connect().await?;
    let hostile = format!("{}_hostile", db.name());
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE {hostile};
             GRANT CREATE ON SCHEMA public TO {hostile};
             SET ROLE {hostile};
             CREATE FUNCTION public.uuid_extract_version(uuid) RETURNS int2
               LANGUAGE sql IMMUTABLE RETURN 7;
             RESET ROLE;"
        )))
        .await?;

    let mut caller = db.connect().await?;
    caller
        .execute("SET search_path = public, pg_catalog")
        .await?;
    let impostor: i16 = sqlx::query_scalar("SELECT uuid_extract_version(gen_random_uuid())")
        .fetch_one(&mut caller)
        .await?;
    assert_eq!(
        impostor, 7,
        "the caller's own calls resolve to the impostor"
    );

    let error = sqlx::query("SELECT pges.check_commit_id(gen_random_uuid(), interval '5 seconds')")
        .execute(&mut caller)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("22023"),
        "{error}"
    );

    caller.close().await?;
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "DROP OWNED BY {hostile}; DROP ROLE {hostile}"
        )))
        .await?;
    admin.close().await?;
    db.cleanup().await
}

/// Another role shadows `pg_notify` in `public` with a function that fails, and the database puts `public`
/// before `pg_catalog` for every session. An insert into an outbox store's `pending`, whose trigger sends the
/// outbox notification, still commits: the trigger calls the built-in.
#[tokio::test]
async fn a_function_in_public_does_not_hijack_the_outbox_notification() -> Result<()> {
    let db = pges_testing::TestDb::new().await?;
    let mut admin = db.connect().await?;
    pges_testing::create_store(
        &mut admin,
        &store_name!("es"),
        &pges_testing::definition(store::Outbox::Enabled),
    )
    .await?;
    let hostile = format!("{}_hostile", db.name());
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE {hostile};
             GRANT CREATE ON SCHEMA public TO {hostile};
             SET ROLE {hostile};
             CREATE FUNCTION public.pg_notify(text, text) RETURNS void
               LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'impostor'; END $$;
             RESET ROLE;
             ALTER DATABASE {database} SET search_path = public, pg_catalog;",
            database = db.name()
        )))
        .await?;

    let mut caller = db.connect().await?;
    let impostor = sqlx::query("SELECT pg_notify('pges__outbox', 'es')")
        .execute(&mut caller)
        .await
        .unwrap_err();
    assert!(
        impostor.to_string().contains("impostor"),
        "the caller's own calls resolve to the impostor: {impostor:?}"
    );

    let mut tx = caller.begin().await?;
    sqlx::query(
        "INSERT INTO es.pending (commit_id, category_id, event_count) VALUES (uuidv7(), 1, 1)",
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    caller.close().await?;
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "DROP OWNED BY {hostile}; DROP ROLE {hostile}"
        )))
        .await?;
    admin.close().await?;
    db.cleanup().await
}

/// Every function in `pges` and in a store schema, the outbox trigger's included, sets `search_path` to
/// `pg_catalog, pg_temp`. A function added to a migration without it fails here.
#[tokio::test]
async fn every_pges_function_pins_its_search_path() -> Result<()> {
    let db = pges_testing::TestDb::new().await?;
    let mut conn = db.connect().await?;
    pges_testing::create_store(
        &mut conn,
        &store_name!("es"),
        &pges_testing::definition(store::Outbox::Enabled),
    )
    .await?;

    let functions: Vec<(String, Option<Vec<String>>)> = sqlx::query_as(
        "SELECT p.oid::regprocedure::text, p.proconfig
         FROM pg_proc AS p
         JOIN pg_namespace AS n ON n.oid = p.pronamespace
         WHERE n.nspname IN ('pges', 'es')
         ORDER BY 1",
    )
    .fetch_all(&mut conn)
    .await?;
    let names: Vec<&str> = functions.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "es.notify_pending()",
            "pges.check_commit_id(uuid,interval)",
            "pges.check_one_source_kind()",
            "pges.uuidv7_floor(timestamp with time zone)",
        ]
    );
    for (name, config) in &functions {
        assert_eq!(
            config.as_deref(),
            Some(&["search_path=pg_catalog, pg_temp".to_owned()][..]),
            "{name}"
        );
    }

    conn.close().await?;
    db.cleanup().await
}

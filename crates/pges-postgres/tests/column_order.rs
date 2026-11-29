//! Every table the migrations create declares its columns in the order docs/schema.md sets: NOT NULL
//! fixed-width columns by alignment (8-byte, then `uuid`, then 4-byte, then 2- and 1-byte), then nullable
//! fixed-width columns in the same order, then variable-width columns, then virtual generated columns.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use anyhow::Result;

use pges_postgres::store;

use common::Fixture;

/// Table, column, `attnotnull`, `attlen`, `attalign`, `attgenerated`.
type Column = (String, String, bool, i16, String, String);

/// Where a column must sit, lowest first.
fn rank(not_null: bool, len: i16, align: &str, generated: &str) -> (u8, u8) {
    if generated == "v" {
        return (3, 0);
    }
    if len < 0 {
        return (2, 0);
    }
    let width = match (align, len) {
        ("d", _) => 0,
        ("c", 16) => 1,
        ("i", _) => 2,
        _ => 3,
    };
    (u8::from(!not_null), width)
}

#[tokio::test]
async fn every_table_declares_its_columns_in_layout_order() -> Result<()> {
    let fx = Fixture::with_outbox(store::Outbox::Enabled).await?;
    let columns: Vec<Column> = sqlx::query_as(
        "SELECT n.nspname || '.' || c.relname, a.attname::text, a.attnotnull, a.attlen, a.attalign::text,
                a.attgenerated::text
         FROM pg_attribute a
         JOIN pg_class c ON c.oid = a.attrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname IN ('pges', $1) AND c.relkind IN ('r', 'p') AND NOT c.relispartition
           AND a.attnum > 0 AND NOT a.attisdropped
         ORDER BY n.nspname, c.relname, a.attnum",
    )
    .bind(common::STORE)
    .fetch_all(&fx.pool)
    .await?;
    assert!(
        columns.iter().any(|c| c.0 == "es.commits"),
        "the store's tables are checked"
    );
    assert!(
        columns.iter().any(|c| c.0 == "es.pending"),
        "the outbox table is checked"
    );

    let mut misplaced = Vec::new();
    for pair in columns.windows(2) {
        let [(table, before, ..), (next_table, after, ..)] = pair else {
            unreachable!()
        };
        if table != next_table {
            continue;
        }
        let rank_of = |c: &Column| rank(c.2, c.3, &c.4, &c.5);
        if rank_of(&pair[0]) > rank_of(&pair[1]) {
            misplaced.push(format!("{table}: {after} should come before {before}"));
        }
    }
    assert!(misplaced.is_empty(), "{misplaced:#?}");

    fx.finish().await
}

# pges-testing

Test support for pges, an event store on PostgreSQL 18+. It serves the pges crates' own tests and applications
that test against a real server. It finds a PostgreSQL 18 server with logical replication, from
`PGES_TEST_DATABASE_URL`, the local cluster of `nix develop -c pg-up`, or a reusable Docker container.
`TestDb::new` gives each test its own database, cloned from a migrated template, and drops it when the test
fails. It also has fixtures, a fault-injection proxy, Toxiproxy, a primary with a streaming replica, a cancellation
harness, and a checker for SQL statements. It is not part of the
[`pges`](https://docs.rs/pges) facade; add it as a dev-dependency.

## Features

- `tls`: `tls::Pki`, throwaway certificates for TLS tests (rcgen).

## Example

```rust,no_run
use pges_core::category;
use pges_postgres::store;

async fn a_store_opens() -> anyhow::Result<()> {
    let db = pges_testing::TestDb::new().await?;
    let mut conn = db.connect().await?;
    let name = pges_core::store_name!("ops_es");
    pges_testing::create_store(&mut conn, &name, &pges_testing::definition(store::Outbox::Disabled))
        .await?;
    pges_testing::register_category(&mut conn, &name, category!("jobs"), 1, 2).await?;
    store::Store::open(db.pool().await?, store::StoreConfig::new(name)).await?;

    db.cleanup().await
}
```

Reference: <https://docs.rs/pges-testing>.

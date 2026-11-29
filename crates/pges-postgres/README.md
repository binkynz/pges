# pges-postgres

PostgreSQL storage for pges, an event store on PostgreSQL 18+. A store is one PostgreSQL schema. `Store`
appends events to streams with optimistic concurrency, reads them back, loads aggregates and handles commands.
An append that lost its connection is retried once and never written twice. `UnitOfWork` puts appends to several streams and your own writes in one
transaction. The crate also holds the embedded, checksummed migrations, and `Admin`, which registers
categories, keeps their partitions ahead of time and applies retention. What a store needs, such as the
outbox, is chosen when the store is created, not by cargo features. Applications reach this crate as
`pges::postgres` through the [`pges`](https://docs.rs/pges) facade. Depend on it directly for the write path
alone, without subscriptions or the derive.

## Features

- `otel`: an append whose metadata has no trace records the current `tracing` span's W3C trace context,
  through `tracing-opentelemetry`.
- `failpoints`: named fail points for this repository's crash tests. Not for applications.

## Example

```rust,no_run
use pges_core::store_name;
use pges_postgres::store;

async fn open(pool: sqlx::PgPool) -> Result<store::Store, store::OpenError> {
    let mut config = store::StoreConfig::new(store_name!("ops_es"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(store::StoreDefinition::default());
    store::Store::open(pool, config).await
}
```

Reference: <https://docs.rs/pges-postgres>.

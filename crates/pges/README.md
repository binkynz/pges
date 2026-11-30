# pges

An event store on PostgreSQL 18+. Applications append events to streams with optimistic concurrency, load
aggregates, handle commands, and follow categories of events through subscriptions. A sequencer orders
committed appends into a gap-free log per store, so a subscriber keeps a plain integer cursor. A projection in
the same database sees every event exactly once. This crate is the facade: it gathers the pges crates as
modules (`pges::core`, `pges::derive`, `pges::postgres`, `pges::subscribe`, `pges::sequencer`,
`pges::replication`), so an application depends on `pges` alone. Use a crate directly only when you want it
without the others, such as `pges-sequencer` in a service of its own.

## Features

- `derive` (default): `#[derive(pges::Event)]`.
- `subscribe` (default): subscriptions, with `wake-grpc` (default), `wake-grpc-tls`, `wake-poll`,
  `wake-inproc` and `wake-notify` for the wakers of the same names.
- `sequencer`: the embedded sequencer with both sources. `sequencer-outbox` has the outbox source only;
  `source-logical` adds the logical source. `watch-notify`, `watch-grpc` and `watch-grpc-tls` add the
  sequencer's announcements.
- `replication`: the logical replication client; `tls` adds TLS to it.
- `relay`: publishes log events to a message broker; `relay-kafka` and `relay-nats` add the sinks. See
  [docs/relay.md](https://github.com/binkynz/pges/blob/main/docs/relay.md).
- `otel`: W3C trace context from the current `tracing` span on appends, and back on delivered events.

## Example

```rust,no_run
use pges::core::{event::Event as _, stream, version};
use pges::postgres::{admin, store};

#[derive(Debug, pges::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.created")]
    Created { title: String },
}

async fn create_job(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let mut config = store::StoreConfig::new(pges::core::store_name!("ops_es"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(store::StoreDefinition::default());
    let store = store::Store::open(pool, config).await?;
    store
        .admin()
        .register_category(JobEvent::CATEGORY, admin::CategoryConfig::default())
        .await?;

    let created = [JobEvent::Created { title: "Replace brake pads".into() }];
    store
        .append(stream::StreamId::new_v7(), version::ExpectedVersion::NoStream, &created)
        .await?;
    Ok(())
}
```

Reference: <https://docs.rs/pges>, with a full example of an aggregate, a command and a subscription.

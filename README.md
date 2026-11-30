# pges

[![crates.io](https://img.shields.io/crates/v/pges.svg)](https://crates.io/crates/pges)
[![docs.rs](https://docs.rs/pges/badge.svg)](https://docs.rs/pges)
[![ci](https://github.com/binkynz/pges/actions/workflows/ci.yml/badge.svg)](https://github.com/binkynz/pges/actions/workflows/ci.yml)

pges is an event store for Rust on PostgreSQL 18+. Applications append events to streams with optimistic
concurrency and load aggregates back. Subscriptions follow categories of events in one gap-free order per
store, and a projection in the same database sees every event exactly once.

## Why

- **One row per append.** An append writes one row and runs one statement, however many events it holds.
- **Retention per category.** Each category keeps everything, a time window, or a window plus snapshots of
  long-lived streams. Old data goes a whole partition at a time.
- **Gap-free positions.** Every event in a store gets a position in commit order. No position is skipped or
  reused, so a subscription's cursor is one integer and nothing is missed.
- **No polling on the live path.** The sequencer wakes subscribers when new events are logged.

## When to use pges

pges fits when:

- PostgreSQL is already in your stack, and you want events in the same database as your data.
- Consumers need one gap-free order across streams, and projections into PostgreSQL that apply each event
  exactly once.
- Different kinds of data need different retention.

A lighter event-sourcing library, or plain tables, fit better when:

- one service with a few aggregates needs no global log and no subscriptions across services;
- you do not want to run a sequencer process beside your application;
- your store is not PostgreSQL.

## Architecture

```text
writers ──▶ streams + commits           one statement per append (or a unit of work)
                 │
                 ▼  logical source: replication slot (default)
                    outbox source:  pending queue, woken by LISTEN/NOTIFY
            sequencer ──▶ log            per-store positions, gap-free, commit order
                 │
                 ▼  wake-up: gRPC watch, in process, NOTIFY, or poll
            subscriptions                run_pg: exactly once, in the projection's transaction
                                         run:    at least once, for anything else
```

[docs/concepts.md](docs/concepts.md) explains each part.

## Quick start

```toml
[dependencies]
pges = "0.2"   # default features: derive, subscribe, wake-grpc
sqlx = { version = "0.9.1", default-features = false, features = ["runtime-tokio", "postgres", "uuid"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The sequencer runs beside your application. The database needs `wal_level = logical`, and the
sequencer's role needs `REPLICATION`. Install it, create the shared schema and the replication slot, then
leave it running:

```sh
cargo install pges-sequencer --features bin
export PGES_DATABASE_URL=postgres://app@localhost/app
pges-sequencer migrate
pges-sequencer bootstrap
pges-sequencer
```

One aggregate, one command and one projection:

```rust,no_run
use std::fmt;

use sqlx::PgConnection;

use pges::core::{aggregate, event::Event as _, stream, version};
use pges::postgres::{admin, store};
use pges::subscribe::{batch, handler, subscription::{self, StoreExt}};

// One enum per category. Each variant is one event type; `name` is what is stored.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "stock")]
enum StockEvent {
    #[event(name = "stock.received")]
    Received { quantity: u32 },
    #[event(name = "stock.reserved")]
    Reserved { quantity: u32 },
}

// The aggregate: state folded from one SKU's events.
#[derive(Default)]
struct Stock {
    available: u32,
}

impl aggregate::Aggregate for Stock {
    type Event = StockEvent;

    fn apply(&mut self, event: &StockEvent) {
        match event {
            StockEvent::Received { quantity } => self.available += quantity,
            StockEvent::Reserved { quantity } => self.available -= quantity,
        }
    }
}

#[derive(Debug)]
struct OutOfStock {
    available: u32,
}

impl fmt::Display for OutOfStock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "only {} in stock", self.available)
    }
}

impl std::error::Error for OutOfStock {}

// The command's decision.
fn reserve(stock: &Stock, quantity: u32) -> Result<Vec<StockEvent>, OutOfStock> {
    if stock.available < quantity {
        return Err(OutOfStock { available: stock.available });
    }

    Ok(vec![StockEvent::Reserved { quantity }])
}

// The projection. It writes through `tx`, the transaction that also moves its cursor.
struct StockLevels;

impl handler::PgHandler for StockLevels {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<StockEvent>() {
            let event = event?;
            let change = match &event.event {
                StockEvent::Received { quantity } => i64::from(*quantity),
                StockEvent::Reserved { quantity } => -i64::from(*quantity),
            };
            sqlx::query(
                "INSERT INTO stock_levels (sku_id, available) VALUES ($1, $2)
                 ON CONFLICT (sku_id) DO UPDATE SET available = stock_levels.available + $2",
            )
            .bind(event.stream_id.as_uuid())
            .bind(change)
            .execute(&mut *tx)
            .await?;
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::PgPool::connect("postgres://app@localhost/app").await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS stock_levels (sku_id uuid PRIMARY KEY, available int8 NOT NULL)",
    )
    .execute(&pool)
    .await?;

    // Open the store, creating it if needed, and register the category.
    let mut config = store::StoreConfig::new(pges::core::store_name!("shop"));
    config.migrate = store::AutoMigrate::CreateOrMigrate(store::StoreDefinition::default());
    let store = store::Store::open(pool, config).await?;
    let admin = store.admin();
    admin.register_category(StockEvent::CATEGORY, admin::CategoryConfig::default()).await?;
    // Creates partitions ahead of time. Run it on a schedule too, for example hourly.
    admin.maintain().await?;

    // The projection sees events once the sequencer has logged them. Without a `.waker(..)`, it rechecks
    // the log on a timer.
    let levels = store
        .subscription(pges::subscribe::subscription_name!("stock-levels.v1"))
        .category::<StockEvent>()
        .start(subscription::Start::Beginning)
        .run_pg(StockLevels)
        .spawn();

    // One stream per SKU: its id derives from the SKU. Receiving stock needs no expected version.
    let sku = stream::StreamRef::from_key(StockEvent::CATEGORY, "brake-pad");
    let received = [StockEvent::Received { quantity: 10 }];
    store.append(sku.clone(), version::ExpectedVersion::Any, &received).await?;

    // The command: load the stock, decide, and append. A conflict loads and decides again.
    store.handle(sku.id, |stock: &Stock| reserve(stock, 3)).await?;

    // ... until the application stops:
    levels.shutdown().await?;
    Ok(())
}
```

[`examples/examples/quickstart.rs`](examples/examples/quickstart.rs) runs the same code, with the sequencer
in the same process.

## Crates

| Crate | What it holds |
|---|---|
| [`pges`](crates/pges) | The facade: every crate below as a module. Most applications depend on this alone. |
| [`pges-core`](crates/pges-core) | Ids, versions, positions, the `Event` and `Aggregate` traits, codecs, the payload frame. No IO. |
| [`pges-derive`](crates/pges-derive) | `#[derive(Event)]`: stable type names, schema versions, upcasting. |
| [`pges-postgres`](crates/pges-postgres) | `Store`: appends, reads, aggregate loads, snapshots, commands, units of work; migrations; `Admin`. |
| [`pges-sequencer`](crates/pges-sequencer) | The sequencer, with the logical and outbox sources, as a library and a binary. |
| [`pges-subscribe`](crates/pges-subscribe) | Subscriptions: `run_pg` (exactly once) and `run` (at least once); wakers; replica reads; backfills. |
| [`pges-relay`](crates/pges-relay) | Publishes log events to Kafka or NATS JetStream as CloudEvents, as an at-least-once subscription handler; typed mapping; consumer decode and dedupe. |
| [`pges-watch-proto`](crates/pges-watch-proto) | The sequencer's gRPC watch service, `pges.watch.v1`: the proto file and generated code. |
| [`pges-replication`](crates/pges-replication) | A minimal logical replication client, used by the logical source. |
| [`pges-testing`](crates/pges-testing) | PostgreSQL 18 for tests, template databases, fixtures, a fault-injection proxy. |

## Features of `pges`

| Feature | Default | Adds |
|---|---|---|
| `derive` | yes | `#[derive(pges::Event)]` |
| `subscribe` | yes | `pges::subscribe`, without a waker: a subscription rechecks the log on a timer |
| `wake-grpc` | yes | the gRPC waker, woken by the sequencer's gRPC watch (adds tonic) |
| `wake-grpc-tls` | | `https` endpoints for the gRPC waker, through rustls (turns on `wake-grpc`) |
| `wake-poll` | | the poll waker |
| `wake-inproc` | | the in-process waker, for a sequencer in the same process |
| `wake-notify` | | the `LISTEN/NOTIFY` waker, woken by the sequencer's `NOTIFY` |
| `sequencer` | | `pges::sequencer` with the logical and outbox sources (turns on `sequencer-outbox` and `source-logical`) |
| `sequencer-outbox` | | `pges::sequencer` with the outbox source only, without the replication client |
| `source-logical` | | the logical replication source, with TLS (turns on `sequencer-outbox` and `replication`) |
| `watch-notify` | | the sequencer sends `NOTIFY` after each batch (turns on `sequencer-outbox`) |
| `watch-grpc` | | the sequencer's gRPC watch server, `pges.watch.v1` (turns on `sequencer-outbox`) |
| `watch-grpc-tls` | | the gRPC watch server over TLS, through rustls (turns on `watch-grpc`) |
| `replication` | | `pges::replication`, the replication client |
| `tls` | | TLS for replication connections, through rustls (turns on `replication`) |
| `relay` | | `pges::relay`: the relay, mappers, consumer decode and dedupe, without a sink (turns on `subscribe`) |
| `relay-kafka` | | `pges::relay::kafka::KafkaSink` (turns on `relay`; builds librdkafka from source) |
| `relay-nats` | | `pges::relay::nats::NatsSink`, for JetStream (turns on `relay`) |
| `otel` | | appends without a trace record the current `tracing` span's W3C trace context; delivered events give it back as an OpenTelemetry parent context |

`pges::core` and `pges::postgres` are always there.

## Metadata

Each commit carries metadata: a correlation id, a causation id, an actor, a W3C trace context and string
pairs. Set it once where a request enters with `ambient::scope`. Every append inside fills the fields it
leaves unset from the scope. A handler gives the commits an event causes the event's `follow_up()`: the
same correlation and trace, the event's commit as the cause, and no actor. A cause without a correlation id
lends its commit id instead.

```rust,no_run
use pges::core::{metadata, stream, version};
use pges::postgres::{ambient, store};

#[derive(Debug, pges::Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(name = "job.created")]
    Created { title: String },
}

async fn create_job(store: &store::Store, user: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut request = metadata::Metadata::default();
    request.correlation_id = Some(metadata::CorrelationId::new_v7());
    request.actor = Some(user.into());

    ambient::scope(request, async {
        let created = [JobEvent::Created { title: "Replace brake pads".into() }];
        store.append(stream::StreamId::new_v7(), version::ExpectedVersion::NoStream, &created).await
    })
    .await?;
    Ok(())
}

async fn next_step(
    store: &store::Store,
    cause: &stream::StreamEvent<JobEvent>,
) -> Result<(), Box<dyn std::error::Error>> {
    let created = [JobEvent::Created { title: "Order pads".into() }];
    store
        .append(stream::StreamId::new_v7(), version::ExpectedVersion::NoStream, &created)
        .metadata(cause.follow_up())
        .await?;
    Ok(())
}
```

With the `otel` feature, an append with no trace from its metadata or scope records the current span's.

## Examples

[`examples/`](examples) has runnable programs, all on one small shop of customers, orders and stock:

| Example | Shows |
|---|---|
| `quickstart` | The quick start above: an aggregate, a command and a projection. |
| `commands` | `Store::handle`: retries after a conflict, rejections, and a commit id that makes a rerun safe. |
| `uniqueness` | A natural-key stream, and a reservation table for email addresses in a unit of work. |
| `unit_of_work` | Several streams and your own tables in one transaction, and `delete_stream` with them. |
| `projections` | `run_pg`, exactly once, and `run`, at least once, for a sink outside the database. |
| `sharded` | A subscription split into shards, shared by two instances. |
| `backfill` | A live projection from `Start::Now`, and a backfill of the history before it. |
| `sequencer` | The sequencer set up by hand, with the logical and the outbox source, and its gRPC watch. |
| `metadata` | An ambient scope, follow-up metadata and trace context. |

Run one with:

```sh
cargo run -p pges-examples --example quickstart
```

## Docs

- [docs.rs/pges](https://docs.rs/pges): the API reference.
- [`docs/concepts.md`](docs/concepts.md): stores, streams, the log, the sequencer, subscriptions, retention,
  and a glossary.
- [`docs/operations.md`](docs/operations.md): deploying, PostgreSQL settings, roles, the sequencer binary,
  scheduled jobs, alerts, runbooks, sizing and upgrading.
- [`docs/schema.md`](docs/schema.md): tables, naming, migrations and partitions. Each crate's `sql/`
  directory holds the statements.
- [`docs/testing.md`](docs/testing.md): running the tests. They need PostgreSQL 18 with
  `wal_level = logical`, and find or start one by themselves.
- [`docs/decisions/`](docs/decisions): why pges is built the way it is.
- [`CHANGELOG.md`](CHANGELOG.md): what each release changed.

## Stability

pges is pre-1.0. A minor version may break the API; a patch version does not. Public enums and config
structs are `#[non_exhaustive]`, so a new variant or field is not a breaking change.

The crates are released together, with one version, and depend on each other by exact version. These
dependencies appear in the API, so their major upgrades are breaking pges releases. They are sqlx 0.9,
uuid 1, serde 1, serde_json 1, tokio 1, bytes 1, prost 0.14, tonic 0.14, and opentelemetry 0.33 with `otel`.

The schema, stored payloads and the watch protocol are versioned on their own.
[Upgrading](docs/operations.md#upgrading) has the rules, and what to do with a 0.1.x database.

These parts are experimental. They are tested, but have seen less use, and may change more in a minor
version:

- the gRPC watch, its server and waker (`watch-grpc`, `watch-grpc-tls`, `wake-grpc`, `wake-grpc-tls`), and
  the `pges.watch.v1` protocol;
- the outbox source (`sequencer-outbox`);
- sharded subscriptions, replica reads and backfills;
- W3C trace context (`otel`);
- `pges-testing`, which follows the needs of pges's own tests.

Forwarding events to message brokers is not built yet: [#91](https://github.com/binkynz/pges/issues/91).

**MSRV.** The minimum supported Rust version follows sqlx, currently 1.94. Raising it is a minor-version
change.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at
your option.

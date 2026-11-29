# pges

An event store on PostgreSQL 18+. This is the facade: it gathers the pges crates as modules
(`pges::core`, `pges::derive`, `pges::postgres`, `pges::subscribe`, `pges::sequencer`,
`pges::replication`), so an application depends on `pges` alone. Each module is the crate itself, so
`pges::postgres::store::Store` is the same type as `pges_postgres::store::Store`.

Use the facade unless you want one crate without the others, such as `pges-sequencer` in a service of its
own.

## Features

- `derive` (default): `#[derive(pges::Event)]`.
- `subscribe` (default): `pges::subscribe`, without a waker. `wake-grpc` (default), `wake-poll`,
  `wake-inproc` and `wake-notify` add the wakers of the same names; `wake-grpc-tls` adds `https`
  endpoints to the gRPC waker.
- `sequencer`: `pges::sequencer` with the logical and outbox sources. `sequencer-outbox` is the
  sequencer with the outbox source only, without the replication client. `source-logical` adds the
  logical source and turns on `replication`, for its connection config. `watch-notify` adds the
  sequencer's `NOTIFY`, `watch-grpc` its gRPC watch server, `watch-grpc-tls` that server over TLS.
- `replication`: `pges::replication`; `tls` adds TLS to it.
- `otel`: appends without a trace record the current `tracing` span's W3C trace context
  (through `tracing-opentelemetry`); delivered events give it back with `trace_parent()`.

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

## Commands

`Store::handle` handles a command: it loads the aggregate, calls `decide` with its state, and appends the
events `decide` returns at the version it loaded. When another append to the stream commits in between, it
loads and decides again. `decide` rejects a command by returning an error; nothing is appended then.

```rust,no_run
use pges::core::{aggregate, commit, stream};
use pges::postgres::{command, store};

#[derive(Debug, pges::Event)]
#[event(category = "accounts")]
enum AccountEvent {
    #[event(name = "account.deposited")]
    Deposited { amount: u64 },
    #[event(name = "account.withdrawn")]
    Withdrawn { amount: u64 },
}

#[derive(Default)]
struct Account {
    balance: u64,
}

impl aggregate::Aggregate for Account {
    type Event = AccountEvent;

    fn apply(&mut self, event: &AccountEvent) {
        match event {
            AccountEvent::Deposited { amount } => self.balance += amount,
            AccountEvent::Withdrawn { amount } => self.balance -= amount,
        }
    }
}

#[derive(Debug)]
struct InsufficientFunds;

/// `commit_id` is generated once per command, so running the command again after an unknown outcome
/// returns the first run's commit instead of withdrawing twice.
async fn withdraw(
    store: &store::Store,
    account: stream::StreamId,
    amount: u64,
    commit_id: commit::CommitId,
) -> Result<command::Handled<AccountEvent>, command::HandleError<InsufficientFunds>> {
    store
        .handle(account, |account: &Account| {
            if account.balance < amount {
                return Err(InsufficientFunds);
            }
            Ok(vec![AccountEvent::Withdrawn { amount }])
        })
        .commit_id(commit_id)
        .await
}
```

`UnitOfWork::handle` does the same inside a transaction. `examples/command.rs` in the repository runs
commands racing on one stream.

The sequencer also runs as a binary of its own: `cargo install pges-sequencer --features bin` installs it.

Docs: <https://docs.rs/pges>. The crate docs have a full example with an aggregate and a subscription.

# pges-sequencer

The pges sequencer. It orders committed appends into each store's log, gap-free, so subscribers follow a
store or a category with a plain integer cursor. Several sequencers can run against one database: a lease
elects one leader, and the others stand by. The sequencer learns about commits from a source. The logical
source (default) reads them in commit order from a logical replication slot. The outbox source drains the
queue of stores created with the outbox option, for databases without logical replication. Run it as the
`pges-sequencer` binary, or embed it in an application through the [`pges`](https://docs.rs/pges) facade's
`sequencer` feature. Depend on this crate directly for a service that only sequences, or to write a source
of your own.

## Features

- `source-logical` (default): the logical replication source, through `pges-replication` with TLS.
- `watch-notify`: `NOTIFY pges_<store>` after each batch, for subscribers' `NOTIFY` wakers.
- `watch-grpc`: the gRPC watch server (`pges.watch.v1.Watch`, tonic), for subscribers' gRPC wakers.
- `watch-grpc-tls`: the gRPC watch over TLS (rustls), optionally requiring client certificates.
- `bin`: the `pges-sequencer` binary; `cargo install pges-sequencer --features bin` installs it.
- `failpoints`: named fail points for this repository's crash tests. Not for applications.

## Example

```rust,no_run
use pges_sequencer::{outbox, sequencer};

async fn run(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let source = outbox::OutboxSource::new(pool.clone(), outbox::OutboxConfig::default());
    let sequencer = sequencer::Sequencer::new(pool, source, sequencer::SequencerConfig::default());
    sequencer.run(std::future::pending()).await?;
    Ok(())
}
```

Reference: <https://docs.rs/pges-sequencer>. The binary's subcommands, exit codes and settings are in the
[operations guide](https://github.com/binkynz/pges/blob/main/docs/operations.md#the-sequencer-binary).

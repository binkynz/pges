# pges-subscribe

Subscriptions for pges, an event store on PostgreSQL 18+. A subscription follows one or several categories of
a store, or all of them, in log order. It keeps a named cursor and a lease, so one instance runs at a time and
others stand by. A sharded subscription splits the streams between several instances, each stream in order.
`run_pg` applies each batch in the transaction that also moves the cursor, so a projection in the same
database sees every event exactly once. `run` is for anything else, such as a broker or an API: at least
once. Backfills replay old events into a new read-model field, and subscriptions can read from a streaming
replica. Applications reach this crate as `pges::subscribe` through the [`pges`](https://docs.rs/pges) facade.

## Features

A waker tells a caught-up subscription that new events may exist. Without one, it rechecks the log on a timer.

- `wake-grpc` (default): the leading sequencer's gRPC watch stream. It adds tonic.
- `wake-grpc-tls`: `https` endpoints for the gRPC waker (rustls), with an optional client certificate.
- `wake-poll`: reads the newest log entry of each category on an interval, with backoff.
- `wake-inproc`: the sequencer's in-process watch channel, for a sequencer in the same process.
- `wake-notify`: the sequencer's `NOTIFY pges_<store>` (its `watch-notify` feature).
- `otel`: the commit's trace as an OpenTelemetry parent context for the handler's span.
- `failpoints`: named fail points for this repository's crash tests. Not for applications.

## Example

```rust,no_run
use sqlx::PgConnection;

use pges_core::{category, non_empty};
use pges_postgres::store;
use pges_subscribe::{batch, handler, subscription::{self, StoreExt}, subscription_name};

struct JobCount;

impl handler::PgHandler for JobCount {
    async fn handle(
        &mut self,
        tx: &mut PgConnection,
        batch: &batch::Batch,
    ) -> Result<(), handler::HandlerError> {
        sqlx::query("UPDATE job_count SET n = n + $1")
            .bind(batch.len() as i64)
            .execute(&mut *tx)
            .await?;
        Ok(())
    }
}

async fn follow(store: store::Store) -> Result<(), Box<dyn std::error::Error>> {
    let handle = store
        .subscription(subscription_name!("job-count.v1"))
        .categories(non_empty![category!("jobs")])
        .start(subscription::Start::Beginning)
        .run_pg(JobCount)
        .spawn();

    // ... until the application stops:
    handle.shutdown().await?;
    Ok(())
}
```

Reference: <https://docs.rs/pges-subscribe>.

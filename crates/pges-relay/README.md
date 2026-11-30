# pges-relay

Publishes pges log events to a message broker. A relay is an at-least-once subscription handler: it maps each
batch to broker messages, publishes them, and returns only after the broker acknowledged every one, so the
subscription checkpoints after the broker has the batch. Applications reach this crate as `pges::relay`
through the [`pges`](https://docs.rs/pges) facade.

The wire contract, the guarantees and the broker setup are in
[docs/relay.md](https://github.com/binkynz/pges/blob/main/docs/relay.md).

## Features

- `kafka`: `kafka::KafkaSink`. It builds librdkafka from source, which needs a C toolchain and make.
- `nats`: `nats::NatsSink`, for NATS JetStream.

## Example

A typed mapper publishes the public `PublicOrder` for each placed order and keeps `Shipped` private. The sink
is `nats::NatsSink` or `kafka::KafkaSink`.

```rust,no_run
use serde::{Deserialize, Serialize};

use pges_postgres::store;
use pges_relay::{map, relay, sink};
use pges_subscribe::{subscription::StoreExt, subscription_name};

#[derive(Debug, Clone, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "orders")]
enum OrderEvent {
    #[event(name = "order.placed")]
    Placed { sku: String, quantity: u32 },
    #[event(name = "order.shipped")]
    Shipped,
}

#[derive(Debug, Clone, Serialize, Deserialize, pges_derive::Event)]
#[event(category = "public_orders")]
enum PublicOrder {
    #[event(name = "order.placed")]
    OrderPlaced { sku: String, quantity: u32 },
}

async fn relay_orders(
    store: store::Store,
    sink: impl sink::Sink + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    let mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(|event| match &event.event {
        OrderEvent::Placed { sku, quantity } => Some(PublicOrder::OrderPlaced {
            sku: sku.clone(),
            quantity: *quantity,
        }),
        OrderEvent::Shipped => None,
    });
    let running = store
        .subscription(subscription_name!("orders-relay.v1"))
        .category::<OrderEvent>()
        .run(relay::Relay::new(sink, mapper))
        .spawn();

    // ... until the application stops:
    running.shutdown().await?;
    Ok(())
}
```

Reference: <https://docs.rs/pges-relay>.

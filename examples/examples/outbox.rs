//! The transactional outbox, with a relay: an order row and its `OrderEvent` are written in one unit of
//! work, a relay publishes each placed order to NATS JetStream as the public `OrderPlaced` event, and a
//! consumer in another service reads the messages back and applies each order once, through `Dedupe`.
//!
//! The relay is an at-least-once subscription handler, so a restart can publish a run of messages again.
//! The consumer drops them by stream and version. The example feeds the consumer every message twice, as a
//! redelivery would.
//!
//! It needs a NATS server with JetStream: `NATS_URL` names one, or else a Docker container runs one. Run
//! it with `cargo run -p pges-examples --example outbox`.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use async_nats::jetstream::message::StreamMessage;
use sqlx::Executor as _;

use pges::core::{stream, version};
use pges::relay::{consume, dedupe, map, nats, relay};
use pges::subscribe::subscription::StoreExt as _;
use pges_examples::{harness, nats as server, shop, wait};

/// What other services see of an order: a public type of its own, in its own category, so the shop can change
/// `OrderEvent` without breaking them.
#[derive(Debug, Clone, PartialEq, pges::Event)]
#[event(category = "public_orders")]
pub enum PublicOrder {
    /// An order was placed.
    #[event(name = "order.placed")]
    OrderPlaced {
        /// What was ordered.
        sku: String,
        /// How many.
        quantity: u32,
    },
}

/// The shortest duplicate window the example accepts of the JetStream stream.
const MIN_DUPLICATE_WINDOW: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database.
pub async fn run() -> Result<()> {
    harness::run(outbox).await
}

async fn outbox(env: &harness::Env) -> Result<()> {
    let store = &env.store;
    env.pool
        .execute("CREATE TABLE orders (order_id uuid PRIMARY KEY, sku text NOT NULL, quantity int NOT NULL)")
        .await?;

    // The relay creates no JetStream streams: a stream captures the subjects, and its duplicate window
    // lets the server drop a message the relay publishes twice.
    let topic = server::Topic::create().await?;
    let subjects = format!("{}.>", topic.prefix);
    nats::ensure_stream(&topic.js, &topic.name, &subjects, MIN_DUPLICATE_WINDOW).await?;

    // Maps `OrderEvent` to `PublicOrder`; `Shipped` is not public, so the mapping skips it. The relay
    // publishes to `{prefix}.public_orders`.
    let mapper =
        map::Typed::new().map::<shop::OrderEvent, PublicOrder>(|event| match &event.event {
            shop::OrderEvent::Placed { sku, quantity, .. } => {
                Some(PublicOrder::OrderPlaced { sku: sku.clone(), quantity: *quantity })
            }
            shop::OrderEvent::Shipped => None,
        });
    let sink = nats::NatsSink::new(topic.js.clone(), topic.prefix.clone());
    let relay = store
        .subscription(pges::subscribe::subscription_name!("orders-relay.v1"))
        .category::<shop::OrderEvent>()
        .waker(env.waker())
        .run(relay::Relay::new(sink, mapper))
        .spawn();

    // Each order: the row and the event commit together, or neither does.
    let customer = stream::StreamId::new_v7();
    let mut orders = BTreeMap::new();
    for (sku, quantity) in [("brake-pad", 2), ("oil-filter", 1), ("wiper", 4)] {
        let order = stream::StreamId::new_v7();
        let mut work = store.begin().await?;
        sqlx::query("INSERT INTO orders (order_id, sku, quantity) VALUES ($1, $2, $3)")
            .bind(order.as_uuid())
            .bind(sku)
            .bind(i32::try_from(quantity)?)
            .execute(work.conn())
            .await?;
        let placed = [shop::OrderEvent::placed(customer, sku, quantity)];
        work.append(order, version::ExpectedVersion::NoStream, &placed).await?;
        work.commit().await?;
        orders.insert(order, (sku.to_owned(), quantity));
    }
    // A second event of the first order, not public: nothing is published for it.
    let first = *orders.keys().next().context("no orders")?;
    store.append(first, version::ExpectedVersion::Any, &[shop::OrderEvent::Shipped]).await?;

    // Four events: positions 1 to 4. The relay returns from a batch only after JetStream acknowledged
    // every message of it, so the checkpoint at 4 means the broker holds all three.
    wait::handled(&relay, wait::position(4)?).await?;
    relay.shutdown().await?;

    // The consumer, which would be another service: it decodes each message into `PublicOrder` and applies
    // an order once.
    let messages = topic.messages().await?;
    ensure!(messages.len() == 3, "expected 3 messages, found {}", messages.len());
    let mut consumer = Consumer::default();
    for message in &messages {
        consumer.receive(message)?;
        // A redelivery, as after a restart of the relay: dropped.
        consumer.receive(message)?;
    }
    ensure!(
        consumer.applied == orders,
        "the consumer applied {:?}, not {orders:?}",
        consumer.applied
    );
    ensure!(consumer.repeats == 3, "expected 3 repeats dropped, saw {}", consumer.repeats);
    println!(
        "{} orders applied once, {} repeats dropped",
        consumer.applied.len(),
        consumer.repeats
    );

    topic.delete().await
}

/// The consuming service: what it applied, and the versions it has seen.
#[derive(Default)]
struct Consumer {
    dedupe: dedupe::Dedupe,
    applied: BTreeMap<stream::StreamId, (String, u32)>,
    repeats: usize,
}

impl Consumer {
    fn receive(&mut self, message: &StreamMessage) -> Result<()> {
        let envelope = consume::decode::<PublicOrder>(&message.headers, &message.payload)?;
        let order = match envelope.body {
            consume::Body::Event(PublicOrder::OrderPlaced { sku, quantity }) => (sku, quantity),
            // A deletion is terminal: purge the order, and ignore any later message of its stream, which a
            // relay that lost its lease can still publish.
            consume::Body::Deleted => {
                if self.dedupe.is_deleted(&envelope.stream_id) {
                    self.repeats += 1;
                } else {
                    self.applied.remove(&envelope.stream_id);
                    self.dedupe.deleted(envelope.stream_id);
                }
                return Ok(());
            }
            other => anyhow::bail!("not an order.placed event: {other:?}"),
        };
        let version = envelope.version.context("an event without a version")?;
        if !self.dedupe.should_apply(&envelope.stream_id, version) {
            self.repeats += 1;
            return Ok(());
        }
        // A real consumer writes its state here, and records the version once that write is durable.
        self.applied.insert(envelope.stream_id, order);
        self.dedupe.applied(envelope.stream_id, version);
        Ok(())
    }
}

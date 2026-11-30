# The relay

`pges-relay` publishes the events of a store to a message broker, so services outside the database can follow
them. It is a subscription handler: it takes each batch of the log, maps it to broker messages, publishes
them, and returns once the broker has acknowledged every one. The subscription checkpoints after that. This
is the transactional outbox pattern with the log as the outbox: an application writes its tables and its
events in one unit of work, and the relay carries the events to the broker.

```text
unit of work ──▶ commit ──▶ sequencer ──▶ log ──▶ relay subscription ──▶ broker ──▶ consumers
                                                  map, publish, wait       Kafka or NATS JetStream
                                                  for acks, checkpoint
```

[`examples/examples/outbox.rs`](../examples/examples/outbox.rs) is a runnable version: an order row and its
event in one unit of work, a relay to NATS, and a consumer that applies each order once.

Enable it through the facade with `relay` (the relay, mappers, consumer decode, no sink), `relay-kafka` or
`relay-nats`, or depend on `pges-relay` with its features `kafka` and `nats`. `pges::relay` is the crate.

```rust,ignore
let mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(|event| match &event.event {
    OrderEvent::Placed { sku, quantity, .. } => Some(PublicOrder::OrderPlaced { sku: sku.clone(), quantity: *quantity }),
    OrderEvent::Shipped => None,
});
let sink = nats::NatsSink::new(jetstream, "shop");
let running = store
    .subscription(subscription_name!("orders-relay.v1"))
    .category::<OrderEvent>()
    .run(relay::Relay::new(sink, mapper))
    .spawn();
```

## Mapping

A mapper turns a batch into messages, in position order.

- `map::Raw` forwards every event as stored: its type name, schema version and bytes.
- `map::Typed` maps each category's events to a public event type with `Typed::map`. The public type has its
  own category, type names and schema versions, so the shop can change its internal events without breaking
  consumers. A mapping function returns `None` to keep an event private. An event of a category with no
  mapping fails the batch, unless `raw_for_unmapped` forwards it as stored: nothing is dropped silently.
- A stream deletion becomes a message of its own in both. `Typed::drop_deletions` turns that off. In typed
  mode a deletion is published also for a stream whose events the mapping always skipped. Other system events
  are not published.
- The `content-type` header is one value per mapper. Mappings whose public types use different codecs need a
  relay each.

Mapping must be deterministic: the same event always gives the same message. A relay that lost its lease and
its successor then publish identical messages, and a broker or a consumer that drops repeats by id sees them
as repeats. A mapping error stops the subscription (`HandlerError::Fatal`), as mapping the same events again
gives the same error.

## The wire contract

Every sink publishes the same messages: the same headers, ids and payload bytes, whether to Kafka or NATS.
Header values are strings. `crates/pges-relay/src/wire.rs` defines them.

| Header | Value |
|---|---|
| `pges-id` | the message id: `{stream}:{version}` for an event, `{stream}:deleted:{position}` for a deletion |
| `pges-stream` | the stream id, also the message key |
| `pges-category` | the stream's category in the store, also when a typed mapper publishes under another category |
| `pges-version` | the event's version in its stream (events only) |
| `pges-position` | the event's position in the store's log |
| `pges-commit` | the id of the commit that wrote the event (events only) |
| `pges-recorded-at` | when the commit was recorded, RFC 3339, UTC, fixed width: `2026-11-30T19:02:39.500Z` (events only) |
| `pges-type` | the event type name: as stored in raw mode, the public type's in typed mode; `$stream-deleted` for a deletion |
| `pges-schema-version` | the payload's schema version (events only) |
| `content-type` | the payload's media type, `application/json` unless the mapper sets another (events only) |
| `pges-correlation`, `pges-causation` | the commit's correlation and causation ids, when it has them (events only) |
| `traceparent` | the W3C trace context the commit was appended in, when it carried one (events only) |

A custom mapper may add headers of its own. Their names are visible ASCII without `:`, as NATS requires;
a sink refuses a batch with any other name as fatal and sends none of it (`wire::is_valid_header_name`).

A deletion message has an empty payload. A Kafka sink can send a tombstone, a null value, instead
([Kafka](#kafka)).

The destination is `{prefix}.{category}`, a Kafka topic or a NATS subject, where the category is the
mapped type's category in typed mode and the stream's category in raw mode. The message key is the stream id,
as text. A broker keeps a stream's messages in order when they share a key and a partition (Kafka) or a
JetStream stream (NATS), so a stream's messages must all go to one topic or one JetStream stream. A custom
`topic` or `subject` closure on a sink replaces the prefix rule.

| Guarantee | Test |
|---|---|
| A raw event's headers and bytes are as listed above. | `crates/pges-relay/tests/map.rs`, `raw_forwards_bytes_and_headers` |
| Headers for correlation, causation and trace are left out when the commit has none. | `crates/pges-relay/tests/map.rs`, `raw_omits_absent_metadata_headers` |
| `pges-recorded-at` has a fixed width and exactly three fraction digits. | `crates/pges-relay/tests/map.rs`, `recorded_at_is_fixed_width_utc_with_milliseconds`; `crates/pges-relay/src/wire.rs`, `tests::recorded_at_edges` |
| A deletion has the id `{stream}:deleted:{position}`, the type `$stream-deleted` and an empty payload. | `crates/pges-relay/tests/map.rs`, `deletion_becomes_tombstone_message`; on NATS `nats_publishes_deletion_with_id_and_empty_payload`, on Kafka `kafka_deletion_has_empty_payload_by_default` |
| A category with no mapping fails the batch, and `raw_for_unmapped` forwards it as stored. | `crates/pges-relay/tests/map.rs`, `unmapped_category_is_fatal`, `raw_for_unmapped_forwards_the_rest` |
| The mapped type's category is the destination, and `pges-category` stays the source category. | `crates/pges-relay/tests/map.rs`, `typed_maps_and_skips_none`, `typed_covers_two_categories_in_position_order` |

## Guarantees

**At least once.** The relay returns from a batch only after the sink has had every message acknowledged. A
sink error fails the batch, and nothing is checkpointed: the subscription retries it from the checkpoint
(transient errors) or stops (fatal ones). A crash before the checkpoint publishes the batch again. A lost
lease does the same: the successor starts from the last checkpoint while the old instance may still publish.

**Per-stream order, without gaps.** A broker may receive a run of a stream's versions twice (`v5 v6 v5 v6`),
but a retry never skips a version, and a stream's messages are never published with a later version
acknowledged after an earlier one failed. A consumer that drops what it has applied sees each stream's
versions in order. On Kafka one window remains, the late append described under [Kafka](#kafka).

- NATS publishes one stream's messages one at a time, each after the previous one's acknowledgement.
  Different streams are published concurrently.
- Kafka uses an idempotent producer with librdkafka's gapless guarantee.

Sharded subscriptions keep a stream in one shard, so the order holds across instances.

**Applied once, with a consumer that dedupes.** The relay does not deliver each event once. A consumer that
applies an event only when its version is above the last one it applied for the stream sees each event once,
in order. `consume::decode` reads a message into a typed `Envelope`, and `dedupe::Dedupe` keeps the last
version per stream in memory. A consumer that must dedupe across restarts keeps the version with its own
state, in the same transaction. The broker's own dedupe, JetStream's `Nats-Msg-Id` window, lowers the number
of repeats; it does not remove them.

**A deletion is terminal.** Treat a `Deleted` message as the end of its stream, and ignore every later message
of that stream. An event the consumer never saw can arrive after the deletion: from a relay instance that lost
its lease and finishes its batch, or from a [late Kafka append](#kafka). Its version is above the last applied
one, so the version alone would apply it and bring the stream back. `Dedupe::deleted` records the deletion,
and `should_apply` then refuses every version of the stream. A consumer that keeps its versions in its own
tables keeps a deleted mark for the stream rather than deleting its row.

| Guarantee | Test |
|---|---|
| A batch is published in full and acknowledged before the handler returns. | `crates/pges-relay/tests/relay.rs`, `relay_publishes_mapped_batch`, `end_to_end_with_subscription` |
| A sink error fails the batch: transient for a retry, fatal to stop. | `crates/pges-relay/tests/relay.rs`, `transient_sink_error_is_transient`, `fatal_sink_error_is_fatal` |
| After a failure, NATS acknowledges none of a stream's later messages. | `crates/pges-relay/src/nats.rs`, `tests::nats_failure_stops_the_stream_run`, `tests::streams_run_concurrently_and_each_in_order` |
| Kafka keeps a stream's order and key. | `crates/pges-relay/tests/kafka.rs`, `kafka_publishes_keyed_messages_in_order`, `kafka_full_queue_waits_and_keeps_order` |
| After a failed Kafka batch, the topic holds a prefix of each stream's run, and the retry appends the whole run. | `crates/pges-relay/tests/kafka.rs`, `kafka_fatal_producer_is_recreated`, `kafka_broker_error_mid_batch_leaves_a_prefix`, `kafka_timed_out_batch_lands_nothing_after_the_retry` |
| With sink failures part-way through batches and the relay killed twice, a consumer with `Dedupe` applies every stream's events once and in order. | `crates/pges-relay/tests/crash.rs`, `relay_survives_kill_and_retry` |
| Repeated messages are dropped by version, a deletion and an unknown type are read as such, and an older schema version is upcast. | `crates/pges-relay/tests/consume.rs`, `dedupe_drops_a_repeated_run`, `decode_reads_deletion`, `decode_reports_an_unknown_type`, `decode_upcasts_old_schema_version` |
| After a deletion, `Dedupe` applies no version of the stream, also one it has not seen. | `crates/pges-relay/tests/consume.rs`, `dedupe_ignores_versions_after_deletion` |
| Over random interleavings, batch cuts and sink failures, each stream reaches the sink without a gap, and a consumer with `Dedupe` applies each version once. | `crates/pges-relay/tests/property.rs`, `relay_publishes_each_stream_in_order_without_gaps` |
| Over random at-least-once deliveries, `Dedupe` applies a gap-free prefix of each stream's versions and nothing after its deletion. | `crates/pges-relay/tests/property.rs`, `dedupe_applies_a_gap_free_prefix_and_nothing_after_deletion` |
| A republished NATS batch is stored once within the duplicate window. | `crates/pges-relay/tests/nats.rs`, `nats_server_dedupes_republished_batch` |

Exactly-once delivery into Kafka is future work (phase 2): Kafka transactions, with the subscription's
position committed inside the transaction.

## Broker setup

The relay creates no Kafka topics and no JetStream streams. Create them first, with the partitions, storage,
replication and retention you want.

**Kafka.** Create `{prefix}.{category}` for each destination category. A message to a topic that does not
exist fails the batch as fatal (with topic auto-creation off). The partitioner hashes the key, so a stream
keeps its partition and its order while the topic's partition count stays the same. Adding partitions moves
streams to other partitions.

**NATS JetStream.** Create a JetStream stream that captures `{prefix}.>`. Set its duplicate window to at least
as long as the relay's retry delays, so the server drops the copies of a retried batch. Check both at startup
with `nats::ensure_stream(&js, name, "{prefix}.>", min_duplicate_window)`: it fails with
`EnsureError::Missing`, `EnsureError::NotCaptured` or `EnsureError::WindowTooShort`. The sink treats a stream
that does not answer as transient, because JetStream does not answer while it elects a leader or recovers. A
stream that was never created, or one that does not capture the subjects, fails only when the subscription
runs out of retries. A subject that is not a valid publish subject, and a message the server or
the stream refuses as too large, are fatal.

| Guarantee | Test |
|---|---|
| `ensure_stream` rejects a missing stream, a short duplicate window and subjects the stream does not capture. | `crates/pges-relay/tests/nats.rs`, `ensure_stream_rejects_short_window`, `ensure_stream_rejects_uncaptured_subjects` |
| A missing stream is transient; an invalid subject and an oversized message are fatal. | `crates/pges-relay/tests/nats.rs`, `nats_missing_stream_is_transient`, `nats_invalid_subject_is_fatal`, `nats_oversized_messages_are_fatal` |
| A missing Kafka topic and an oversized message are fatal. | `crates/pges-relay/tests/kafka.rs`, `kafka_unknown_topic_is_fatal`, `kafka_oversized_message_is_fatal` |
| A header name NATS cannot send fails the batch as fatal on both sinks, and nothing of it is sent. | `crates/pges-relay/tests/nats.rs`, `nats_invalid_header_names_are_fatal_and_send_nothing`; `crates/pges-relay/tests/kafka.rs`, `kafka_invalid_header_names_are_fatal_and_send_nothing`; `crates/pges-relay/src/wire.rs`, `tests::header_names` |
| A custom topic or subject replaces the prefix rule. | `crates/pges-relay/tests/kafka.rs`, `kafka_topic_closure_overrides_prefix`; `crates/pges-relay/tests/nats.rs`, `nats_subject_closure_overrides_prefix` |

## Kafka

`KafkaSink` sets `enable.idempotence`, `enable.gapless.guarantee`, `acks=all` and `message.timeout.ms=0`
itself, and refuses a configuration that sets them to anything else, or sets `transactional.id`. It keeps at
most five requests in flight per connection, the most an idempotent producer can have and still keep order.

- **Experimental setting.** The sink relies on librdkafka's `enable.gapless.guarantee` to stop the producer
  when a message fails, so no later message is written. librdkafka marks that setting experimental. The
  tests above run it against a real broker and a mock cluster, not against every Kafka version.
- **A failed batch retires the producer.** After a failure or a timeout the sink drops the messages not yet
  sent. A producer that is still healthy gets up to its `request.timeout.ms` (30 s by default) to finish the
  requests in flight; a producer stopped by a fatal error is purged without waiting. Then the sink destroys
  the producer and creates a new one for the next batch. A relay that keeps failing creates and destroys a
  producer for each failed batch.
- **How long a publish can take.** `delivery_timeout` (default 60 s) bounds the sending of a batch, and the
  retirement after a failure comes on top of it: a failed publish takes up to `delivery_timeout` plus
  `request.timeout.ms`, 90 s with the defaults. If a previous publish was dropped while its producer was
  retiring, the next one first waits for that retirement, up to another `delivery_timeout`, so a publish
  takes up to twice `delivery_timeout` plus `request.timeout.ms`, 150 s with the defaults. Size the
  subscription's retry delays and any alert on a slow batch for that.
- **The late-append window.** A request the broker appends after the client gave up on it can land after the
  retry's messages, so an older version can follow a newer one. That happens in four cases:
  - the wait for requests in flight ran out;
  - the connection broke with the request on the wire;
  - a fatal producer's requests were purged, and the broker may have stored the one that failed;
  - the sink was dropped mid-batch.

  Consumers that dedupe on the version drop such a message. A message that follows the stream's deletion is
  dropped only by treating the deletion as terminal ([Guarantees](#guarantees)).
- **Dropping the sink.** Dropping a `KafkaSink`, as when the relay's task is aborted or the process shuts down
  mid-batch, purges its requests in flight and waits up to 500 ms for them. That blocks the async worker
  thread for that long.
- **Tombstones.** `tombstones()` sends a stream deletion as a null value, so a compacted topic drops the
  stream's messages. A late message, as above, can follow the tombstone and bring the deleted stream back in a
  compacted topic. Do not rely on tombstones for that case until exactly-once publishing exists.

| Guarantee | Test |
|---|---|
| The sink retires a stopped producer and the next batch gets a new one. | `crates/pges-relay/tests/kafka.rs`, `kafka_fatal_producer_is_recreated` |
| A publish dropped while a producer retires makes the next publish wait for it, up to the delivery timeout. | `crates/pges-relay/tests/kafka.rs`, `kafka_publish_dropped_mid_retirement_makes_the_next_one_wait` |
| A deletion is an empty value by default and a null value with `tombstones()`. | `crates/pges-relay/tests/kafka.rs`, `kafka_deletion_has_empty_payload_by_default`, `kafka_tombstone_opt_in` |

The late-append window has no test: it needs a broker that appends a request after the client gave up, which
the test brokers do not do on demand.

## Republishing and resharding

**Republishing history.** A relay does not backfill: backfills are `run_pg` only. To republish the history,
for a new topic or a changed mapping, run a new relay subscription, with a name of its own, at
`Start::Beginning`, with the new destination. Consumers of the new destination see every event again.

**Resharding.** Changing a relay's shard count uses `redefine(start)` like any subscription.
`Start::Beginning` replays everything and the consumers drop the repeats. `Start::Now` skips what the
relay has not published yet.

**Retention.** A relay is a subscription, so retention applies as it does to any. If a category's retention
dropped events the relay had not published, the subscription stops with `CursorBeforeHorizon` (see
[Retention](concepts.md#retention)). A new relay at `Start::Retained` reads what was kept and skips the rest.

The Rust tests do not run a sharded relay, a redefine or a retention horizon through a relay; they are the
subscription's behavior, tested in `pges-subscribe`.

## Testing

A handler and a mapper can be tested without a broker through a `Sink` that records its messages. The
crate's own tests use `crates/pges-relay/tests/common/memory.rs`. The broker tests of the crate start a NATS
container and a Redpanda container; [testing.md](testing.md#faults) has the detail.

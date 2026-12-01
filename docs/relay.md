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
`relay-nats`, or depend on `pges-relay` with its features `kafka`, `nats` and `testing`. `pges::relay` is the
crate.

```rust,ignore
let mapper = map::Typed::new().map::<OrderEvent, PublicOrder>(|event| match &event.event {
    OrderEvent::Placed { sku, quantity, .. } => {
        Some(PublicOrder::OrderPlaced { sku: sku.clone(), quantity: *quantity })
    }
    OrderEvent::Shipped => None,
})?;
let sink = nats::NatsSink::new(jetstream, pges::relay::subject_prefix!("shop"));
sink.ensure_stream("SHOP", pges::core::interval!(2 min)).await?;
let running = store
    .subscription(subscription_name!("orders-relay.v1"))
    .category::<OrderEvent>()
    .run(pges::relay::Relay::new(mapper, sink))
    .spawn();
```

## Mapping

A mapper turns a batch into messages, in position order.

- `map::Raw` forwards every event as stored: its type name, schema version and bytes. The store does not
  record an event's codec, so its `datacontenttype` is configured: `application/json` unless
  `Raw::content_type` sets another, and per category with `Raw::category_content_type`.
- `map::Typed` maps each category's events to a public event type with `Typed::map`. The public type has its
  own category, type names, schema versions and codec, and its `Event::CONTENT_TYPE` labels the message, so
  the shop can change its internal events without breaking consumers. A mapping function returns `None` to
  keep an event private. A second mapping for one category is refused (`ConfigError::DuplicateMapping`). An
  event of a category with no mapping fails the batch, unless `Typed::unmapped(Unmapped::Raw(raw))` forwards
  it as stored: nothing is dropped silently.
- A media type starting with `application/cloudevents` is refused, by `Raw`'s setters and by `Typed::map` for
  the public type's `CONTENT_TYPE` (`ConfigError::StructuredContentType`): both bindings tell receivers to
  read such a `content-type` as a structured CloudEvent.
- A stream deletion becomes a message of its own. `Raw` forwards deletions unless `deletions(Deletions::Drop)`;
  `Typed` drops them unless `deletions(Deletions::Forward)`, because it would publish one for every deleted
  stream of a mapped category, also a stream whose events the mapping always skipped, and so the ids of
  streams that were never public. Other system events are not published.
- A custom mapper builds messages with `OutboundMessage::mapped`, `stored` or `deletion`, and may add
  extension attributes of its own with `add_extension` (one per name; a second replaces the first). Their
  names (`wire::ExtensionName`, literal `extension_name!`) are lower-case letters and digits, and cannot be
  `data`, a CloudEvents attribute, one of the relay's, or start with `pges`, so an extension never overwrites
  the contract. An event's type name is a `wire::TypeName`: not empty and not a `$` system name, so a custom
  mapper cannot make an event read as a deletion.

Mapping must be deterministic: the same event always gives the same message. A relay that lost its lease and
its successor then publish identical messages, and a broker or a consumer that drops repeats by id sees them
as repeats. A mapping error stops the subscription (`HandlerError::Fatal`), as mapping the same events again
gives the same error.

## The wire contract

Every message is a [CloudEvents 1.0](https://github.com/cloudevents/spec/blob/main/cloudevents/spec.md) event
in binary content mode: the event's data is the message's payload, and its attributes are headers. Every sink
publishes the same event, on its broker's protocol binding:

- **Kafka** ([binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/kafka-protocol-binding.md)):
  attribute `x` is header `ce_x`, except `datacontenttype`, which is `content-type`. Values are UTF-8 as
  they are. The record key is the stream id, as text.
- **NATS** ([binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md)):
  attribute `x` is header `ce-x`, `datacontenttype` included. Values are percent-encoded: space, `"`, `%`
  and every character outside visible ASCII, byte by byte of its UTF-8, `%XX` in upper case. The
  `Nats-Msg-Id`, which JetStream dedupes on, is the subject and the id, `{subject}|{id}`.
- **Both:** a message with a trace also carries the plain W3C `traceparent` and `tracestate` headers,
  unencoded on NATS too, which tracing instrumentations read. The decoder reads the CloudEvents attributes.

`crates/pges-relay/src/wire.rs` defines the attributes (`wire::Attribute`), and
`OutboundMessage::headers(binding)` renders them; a sink for another protocol maps
`OutboundMessage::attributes()` to its own binding.

| Attribute | Value |
|---|---|
| `specversion` | `1.0` |
| `id` | `{destination}:{stream}:{version}` for an event, `{destination}:{stream}:deleted:{position}` for a deletion |
| `source` | `pges:{category}`: the stream's category in the store, also when a typed mapper publishes under another category |
| `type` | the event type name: as stored in raw mode, the public type's in typed mode; `$stream-deleted` for a deletion |
| `subject` | the stream id, also the message key |
| `time` | when the commit was recorded, RFC 3339, UTC, fixed width: `2026-11-30T19:02:39.500Z` (events only) |
| `datacontenttype` | the payload's media type (events only) |
| `pgesposition` | the event's position in the store's log |
| `pgesversion` | the event's version in its stream (events only) |
| `pgescommit` | the id of the commit that wrote the event (events only) |
| `pgesschemaversion` | the payload's schema version (events only) |
| `pgescorrelation`, `pgescausation` | the commit's correlation and causation ids, when it has them (events only) |
| `traceparent`, `tracestate` | the W3C trace context the commit was appended in, when it carried one ([distributed tracing extension](https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/distributed-tracing.md); events only); left out when empty or holding a control character |

| Plain header | Value |
|---|---|
| `traceparent`, `tracestate` | the same trace as the attributes, sent as they are on both bindings, when they are visible ASCII and spaces |
| `Nats-Msg-Id` (NATS) | `{subject}\|{id}` |

Numbers are decimal strings: a version or position can exceed CloudEvents' 32-bit `Integer`. The destination
is the category a message is published under, the mapped type's in typed mode, so two relays that publish one
event under two categories, a raw one and a typed one say, give it two ids. Two relays that publish under one
category to two topics or subjects give it the same id; a consumer of both dedupes per topic or subject. On
NATS the `Nats-Msg-Id` carries the subject too, so one JetStream stream capturing several routes keeps each
route's messages and drops only each route's repeats. A deletion has no data: an empty payload, or on Kafka a
tombstone ([Kafka](#kafka)). A commit's trace that is empty or holds a control character is left out, so
every relayed message decodes. `decode` requires the `id` but does not parse it.

The destination is `{prefix}.{category}`, a Kafka topic or a NATS subject. The prefix is checked when it is
built (`kafka::TopicPrefix`, `nats::SubjectPrefix`, literals `topic_prefix!`, `subject_prefix!`), so a bad one
fails at startup, not on the first batch. A broker keeps a stream's messages in order when they share a key
and a partition (Kafka) or a JetStream stream (NATS), so a stream's messages must all go to one topic or one
JetStream stream. A custom route on a sink (`KafkaSink::topic`, `NatsSink::subject`, returning a checked
`kafka::Topic` or `nats::Subject`) replaces the prefix rule.

| Guarantee | Test |
|---|---|
| A raw event's attributes, Kafka headers and NATS headers, and its bytes, are as listed above. | `crates/pges-relay/tests/map.rs`, `raw_forwards_bytes_and_attributes`; `crates/pges-relay/src/wire.rs`, `tests::attribute_names_follow_cloudevents`; on NATS `nats_publishes_cloudevents_with_msg_id`, on Kafka `kafka_publishes_keyed_messages_in_order` |
| NATS values are percent-encoded as the binding says, and decode back. | `crates/pges-relay/src/wire.rs`, `tests::percent_encoding_follows_the_nats_binding`; `crates/pges-relay/tests/nats.rs`, `nats_percent_encodes_values_and_carries_extensions` |
| Attributes for correlation, causation and trace are left out when the commit has none. | `crates/pges-relay/tests/map.rs`, `raw_omits_absent_metadata_attributes` |
| `time` has a fixed width and exactly three fraction digits. | `crates/pges-relay/tests/map.rs`, `time_is_fixed_width_utc_with_milliseconds`; `crates/pges-relay/src/wire.rs`, `tests::time_edges` |
| A deletion has the id `{destination}:{stream}:deleted:{position}`, the type `$stream-deleted`, no `datacontenttype` and an empty payload. | `crates/pges-relay/tests/map.rs`, `deletion_becomes_a_deletion_message`; on NATS `nats_publishes_deletion_with_id_and_empty_payload`, on Kafka `kafka_deletion_has_empty_payload_by_default` |
| One event published under two categories gets two ids under one source, and one JetStream stream keeps both. | `crates/pges-relay/tests/map.rs`, `ids_are_unique_across_destinations`; `crates/pges-relay/tests/nats.rs`, `nats_keeps_one_event_relayed_to_two_destinations`; `crates/pges-relay/tests/kafka.rs`, `kafka_carries_extensions_and_ids_per_destination` |
| One event published under one category to two NATS prefixes captured by one JetStream stream is kept on both routes, and each route's repeats are dropped. | `crates/pges-relay/tests/nats.rs`, `nats_keeps_one_event_relayed_to_two_prefixes` |
| A commit's trace is sent as attributes and as plain headers; an empty or control-character one is left out, and the message decodes with no trace. | `crates/pges-relay/tests/map.rs`, `invalid_trace_values_are_left_out`; `crates/pges-relay/tests/consume.rs`, `an_invalid_commit_trace_round_trips_as_none`; on NATS `nats_sends_plain_trace_headers`, on Kafka `kafka_sends_plain_trace_headers` |
| A type name that is empty or a `$` system name, and an `application/cloudevents` media type, are refused when they are built. | `crates/pges-relay/tests/map.rs`, `type_names_exclude_system_and_empty_names`, `structured_content_types_are_refused` |
| A category with no mapping fails the batch, `Unmapped::Raw` forwards it as stored, and a second mapping for a category is refused. | `crates/pges-relay/tests/map.rs`, `unmapped_category_is_fatal`, `unmapped_raw_forwards_the_rest`, `a_second_mapping_for_a_category_is_refused` |
| The mapped type's category is the destination, its `CONTENT_TYPE` the `datacontenttype`, and `source` stays the source category. | `crates/pges-relay/tests/map.rs`, `typed_maps_and_skips_none`, `typed_covers_two_categories_in_position_order` |
| Raw mode's media type is configured per category. | `crates/pges-relay/tests/map.rs`, `raw_content_type_is_configured_per_category` |
| Typed mode drops deletions unless told to forward them; both modes drop them on `Deletions::Drop`. | `crates/pges-relay/tests/map.rs`, `typed_drops_deletions_by_default`, `deletions_drop_drops_them` |
| A custom mapper's extension is rendered after the relay's attributes, once per name, and a reserved or malformed name or value is refused when it is built. | `crates/pges-relay/tests/map.rs`, `outbound_message_constructors_and_extensions`; `crates/pges-relay/src/wire.rs`, `tests::extension_names`, `tests::extension_values` |
| The mappers emit one message per event and deletion, in the log's position order. | `crates/pges-relay/tests/property.rs`, `mappers_keep_position_order` |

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
in order. `consume::decode(binding, headers, payload)` reads a message into a typed `Envelope`, with the
commit's trace context to continue. `dedupe::Dedupe` keeps the last version per stream in memory:
`check(&envelope)` says `Apply`, `Repeat` or `AfterDeletion`, and `record(&envelope)` records an applied
event or deletion. A consumer that must dedupe across restarts keeps the version with its own state, in the
same transaction, through `Dedupe`'s low-level methods or its own table. Versions are per stream, so one
`Dedupe` serves one destination. The broker's own dedupe, JetStream's `Nats-Msg-Id` window, lowers the number
of repeats; it does not remove them.

**A deletion is terminal.** Treat a `Deleted` message as the end of its stream, and ignore every later message
of that stream. An event the consumer never saw can arrive after the deletion: from a relay instance that lost
its lease and finishes its batch, or from a [late Kafka append](#kafka). Its version is above the last applied
one, so the version alone would apply it and bring the stream back. `Dedupe::record` of a deletion marks the
stream, and `check` then answers `AfterDeletion` for every event of it, and `Repeat` for the deletion again. A
consumer that keeps its versions in its own tables keeps a deleted mark for the stream rather than deleting
its row.

| Guarantee | Test |
|---|---|
| A batch is published in full and acknowledged before the handler returns. | `crates/pges-relay/tests/relay.rs`, `relay_publishes_mapped_batch`, `end_to_end_with_subscription` |
| A sink error fails the batch: transient for a retry, fatal to stop. | `crates/pges-relay/tests/relay.rs`, `transient_sink_error_is_transient`, `fatal_sink_error_is_fatal` |
| After a failure, NATS acknowledges none of a stream's later messages; a batch past `delivery_timeout` fails as transient. | `crates/pges-relay/src/nats.rs`, `tests::nats_failure_stops_the_stream_run`, `tests::streams_run_concurrently_and_each_in_order`, `tests::a_batch_past_the_delivery_timeout_is_transient` |
| Kafka keeps a stream's order and key. | `crates/pges-relay/tests/kafka.rs`, `kafka_publishes_keyed_messages_in_order`, `kafka_full_queue_waits_and_keeps_order` |
| After a failed Kafka batch, the topic holds a prefix of each stream's run, and the retry appends the whole run. | `crates/pges-relay/tests/kafka.rs`, `kafka_fatal_producer_is_recreated`, `kafka_broker_error_mid_batch_leaves_a_prefix`, `kafka_timed_out_batch_lands_nothing_after_the_retry` |
| With sink failures part-way through batches and the relay killed twice, a consumer with `Dedupe` applies every stream's events once and in order. | `crates/pges-relay/tests/crash.rs`, `relay_survives_kill_and_retry` |
| On both bindings, a message decodes back to what was published: an event with its metadata and trace, a deletion, an unknown type, and an older schema version upcast. | `crates/pges-relay/tests/consume.rs`, `decode_round_trips_a_typed_message`, `decode_reads_deletion`, `decode_reports_an_unknown_type`, `decode_upcasts_old_schema_version` |
| A missing attribute is named, and a malformed one is reported with its value. | `crates/pges-relay/tests/consume.rs`, `missing_attribute_is_named`, `malformed_attribute_carries_its_value` |
| Every header carrier decodes, whatever the case of the header names. | `crates/pges-relay/tests/consume.rs`, `header_carriers_decode`, `nats_headers_decode`, `kafka_headers_decode` |
| `Dedupe::check` applies a version once, judges an unknown event by its version, and after a recorded deletion answers `AfterDeletion` for every event of the stream. | `crates/pges-relay/tests/consume.rs`, `dedupe_check_and_record`, `dedupe_drops_a_repeated_run`, `dedupe_ignores_versions_after_deletion` |
| Over random interleavings, batch cuts, sink failures and bindings, each stream reaches the sink without a gap, and a consumer that decodes each message and asks `Dedupe::check` applies each version once. | `crates/pges-relay/tests/property.rs`, `relay_publishes_each_stream_in_order_without_gaps` |
| Over random at-least-once deliveries, `Dedupe::check` and `record` apply a gap-free prefix of each stream's versions, the deletion once, and nothing after it. | `crates/pges-relay/tests/property.rs`, `dedupe_applies_a_gap_free_prefix_and_nothing_after_deletion` |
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
with `sink.ensure_stream(name, min_duplicate_window)`, which takes the subjects from the sink's own prefix: it
fails with `EnsureError::Missing`, `EnsureError::NotCaptured` or `EnsureError::WindowTooShort`. A sink with a
custom route checks the subjects it can return with `ensure_stream_captures`. The sink treats a stream that
does not answer as transient, because JetStream does not answer while it elects a leader or recovers. A
stream that was never created, or one that does not capture the subjects, fails only when the subscription
runs out of retries. A message the server or the stream refuses as too large is fatal. `delivery_timeout`
(default 60 s, as on Kafka) bounds a batch; each acknowledgement is also bounded by the JetStream context's
own timeout.

| Guarantee | Test |
|---|---|
| `ensure_stream` rejects a missing stream, a short duplicate window and subjects the stream does not capture, and a custom route's subjects are checked with `ensure_stream_captures`. | `crates/pges-relay/tests/nats.rs`, `ensure_stream_rejects_short_window`, `ensure_stream_rejects_uncaptured_subjects` |
| A missing stream is transient; an oversized message is fatal. | `crates/pges-relay/tests/nats.rs`, `nats_missing_stream_is_transient`, `nats_oversized_messages_are_fatal` |
| A missing Kafka topic and an oversized message are fatal. | `crates/pges-relay/tests/kafka.rs`, `kafka_unknown_topic_is_fatal`, `kafka_oversized_message_is_fatal` |
| A prefix, topic or subject a broker would refuse is refused when it is built. | `crates/pges-relay/src/kafka.rs`, `tests::topics_and_prefixes`; `crates/pges-relay/src/nats.rs`, `tests::subjects_and_prefixes` |
| A custom topic or subject replaces the prefix rule. | `crates/pges-relay/tests/kafka.rs`, `kafka_topic_route_overrides_prefix`; `crates/pges-relay/tests/nats.rs`, `nats_subject_route_overrides_prefix` |

## Kafka

`KafkaSink` sets `enable.idempotence`, `enable.gapless.guarantee`, `acks=all` and `message.timeout.ms=0`
itself, and refuses a configuration that sets them to anything else (`ConfigError::Conflict`), or sets
`transactional.id`. It keeps at most five requests in flight per connection, the most an idempotent producer
can have and still keep order, and refuses more (`ConfigError::InFlightOutOfRange`).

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
- **Tombstones.** `deletions(kafka::Deletions::Tombstone)` sends a stream deletion as a null value, which
  is how the CloudEvents Kafka binding writes an event without data, so a compacted topic drops the
  stream's messages. The default, `Deletions::EmptyValue`, sends an empty value. A late message, as above,
  can follow the tombstone and bring the deleted stream back in a compacted topic. Do not rely on tombstones
  for that case until exactly-once publishing exists.

| Guarantee | Test |
|---|---|
| The sink retires a stopped producer and the next batch gets a new one. | `crates/pges-relay/tests/kafka.rs`, `kafka_fatal_producer_is_recreated` |
| A publish dropped while a producer retires makes the next publish wait for it, up to the delivery timeout. | `crates/pges-relay/tests/kafka.rs`, `kafka_publish_dropped_mid_retirement_makes_the_next_one_wait` |
| A deletion is an empty value by default and a null value with `Deletions::Tombstone`. | `crates/pges-relay/tests/kafka.rs`, `kafka_deletion_has_empty_payload_by_default`, `kafka_tombstone_opt_in` |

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

A handler and a mapper can be tested without a broker. The feature `testing` adds `sink::Memory`, a sink that
records its messages and can fail part-way through a batch, and turns on pges-subscribe's batch builders
(`Batch::for_tests`, `RawEvent::for_tests`). A consumer's tests build an `Envelope` with `Envelope::new`. The
crate's own tests use the same. The broker tests of the crate start a NATS container and a Redpanda
container; [testing.md](testing.md#faults) has the detail.

## Versioning

The wire contract is versioned by `specversion` and by the attributes above; a change to an attribute's
meaning or format is a new attribute, never an edit. `KafkaSink::new` takes an `rdkafka::ClientConfig` and
`kafka::ConfigError::Producer` holds an rdkafka error, `NatsSink::new` takes an async-nats
`jetstream::Context`, and `consume::Headers` is implemented for both crates' header types. Both are before
1.0, so moving to a new minor version of either is a breaking release of pges-relay
([ADR 0019](decisions/0019-relay-wire-contract-cloudevents.md)).

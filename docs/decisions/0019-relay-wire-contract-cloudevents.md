# 19. The relay's wire contract is CloudEvents in binary content mode

Status: accepted. Supersedes the header part of [0018](0018-relay-at-least-once-handler.md).

## Context

Relayed messages are a persisted contract: once consumers parse them, the format cannot change. The first
draft used `pges-*` headers of its own, which every consumer had to learn. Its message id,
`{stream}:{version}`, also collided when two relays published one event to two destinations captured by one
JetStream stream.

## Decision

- Every message is a CloudEvents 1.0 event in binary content mode: data as the payload, attributes as
  headers. Relied on, from `cloudevents/spec` on `main` (commit `5391e18`, documents marked 1.0.3-wip,
  `specversion` 1.0): `cloudevents/spec.md`, `bindings/kafka-protocol-binding.md` (`ce_` prefix,
  `content-type`, UTF-8 values, no data as a null value), `bindings/nats-protocol-binding.md` (binary mode
  since NATS 2.2, `ce-` prefix for every attribute, percent-encoded values) and
  `extensions/distributed-tracing.md` (`traceparent`, `tracestate`).
- `source` is `pges:{category}`, the store category, never a host. The handler does not know the store, and
  ids stay unique without it (UUIDv7 stream ids). If the store is ever needed it comes as an added
  `pgesstore` extension, never as a change of `source`; `ExtensionName` keeps `pges*` free for it.
- `subject` is the stream id. `time` is the commit time. pges facts are extensions: `pgesposition`,
  `pgesversion`, `pgescommit`, `pgesschemaversion`, `pgescorrelation`, `pgescausation`, as decimal strings
  where a number can exceed CloudEvents' `Integer`.
- `type` is the type name, `$stream-deleted` for a deletion: a `$` name cannot collide with an application's
  (a reverse-DNS name could), and it is the store's own name. A `wire::TypeName` refuses `$` names in events.
- `id` is `{destination}:{stream}:{version}` or `{destination}:{stream}:deleted:{position}`, unique per
  source and destination category. `Nats-Msg-Id` is `{subject}|{id}`, not the bare id: two relays publishing
  under one category to two subjects of one JetStream stream would otherwise drop each other's messages.
- A deletion has no data. Kafka sends an empty value by default, so a compacted topic keeps the stream; the
  binding's form, a null value (tombstone), is opt-in. A strict reader sees zero-length data.
- The trace goes as the distributed tracing extension and also as the plain W3C `traceparent` and
  `tracestate` headers, unencoded, which tracing instrumentations read; the extension is not meant to replace
  them. Values the wire cannot carry (empty, control characters) are left out, so every message decodes.
- Custom metadata is an extension attribute (`wire::ExtensionName`, one per name), not a free header: each
  binding prefixes and encodes it like the contract's own, and the contract's names are reserved.
- An `application/cloudevents` media type is refused: receivers would read the message as structured mode.
- The mapping is written by hand, in `wire` and `OutboundMessage::headers`.
- rdkafka and async-nats types stay in the API; their new minor versions are breaking releases of
  pges-relay.

## Consequences

- Consumers in any language read messages with a CloudEvents SDK; pges consumers use `consume::decode`.
- The decoder needs the binding; values are percent-decoded on NATS only.
- A custom mapper adds checked extension attributes, which cannot shadow the contract's.
- `source` alone cannot tell two stores' categories apart.

## Alternatives

- `pges-*` headers: a format of our own for every consumer to learn, with no tooling.
- Structured content mode: wraps every payload in a JSON envelope, re-encoding non-JSON data and doubling
  parse work; binary mode keeps the payload bytes as stored and is the bindings' cheap path.
- `cloudevents-sdk`: pins rdkafka 0.38 and async-nats 0.42, older than ours (0.39, 0.53), and would put a
  third pre-1.0 crate in the API.
- Free custom headers: outside the contract, with value rules per broker.
- `Nats-Msg-Id` equal to the CloudEvents id: collides across routes of one category in one stream.
- Boxing the rdkafka and async-nats types: hides little, as configuration and headers are theirs anyway.

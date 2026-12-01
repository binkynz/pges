# 18. The relay is an at-least-once subscription handler

Status: accepted.

## Context

Applications that write to pges want their events on Kafka or NATS JetStream, in order per stream, without
running a connector. A subscription already brings leases, fences, shards, checkpoints and retries. A broker
cannot join the PostgreSQL transaction that moves a checkpoint, so delivery from `run` is at least once.

## Decision

- One crate, `pges-relay`, with one feature per sink (`kafka`, `nats`). librdkafka and async-nats are optional,
  and the facade adds the crate only behind its `relay` features.
- `pges_relay::Relay` is a `run` handler. It maps a batch, publishes it through a `sink::Sink`, and returns
  once the broker acknowledged every message, so the checkpoint follows the acknowledgements.
- A sink keeps each stream gapless: no later message of a stream is acknowledged before an earlier one that
  failed. NATS publishes a stream's messages one at a time. Kafka relies on librdkafka's idempotent producer
  and its experimental `enable.gapless.guarantee`, with librdkafka's message timeout off.
- One wire contract for every sink: the stream id as key, CloudEvents attributes as headers, typed or raw
  payloads ([0019](0019-relay-wire-contract-cloudevents.md), [relay.md](../relay.md#the-wire-contract)).
- Consumers dedupe on the stream's version. A stream deletion is terminal: nothing of the stream is applied
  after it, as a late or fenced publish can follow it.
- No exactly-once into Kafka in the first release. It needs the relay's position inside the Kafka
  transaction, which is planned as phase 2.

## Consequences

- A consumer may see a run of a stream's versions twice, but never a skipped version.
- A Kafka request the broker appends after the client gave up can put an older version after a newer one.
  `Dedupe` drops it, and a deletion's terminal mark drops one that follows the deletion.
- Compacted Kafka topics can bring a deleted stream back until phase 2.
- The sinks' tests need brokers in Docker; property tests cover order and dedupe without one.

## Alternatives

- One crate per sink on a shared core: two more crates for little isolation gain.
- A standalone relay binary configured by file: packaging and configuration to maintain; it can wrap the
  crate later.

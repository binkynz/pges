# 10. Append partition routing

Status: accepted.

## Context

`streams` is hash-partitioned ([ADR 8](0008-partition-by-category-then-time.md)). PostgreSQL 18 locks every
partition of a generic plan before it prunes. The plan cache keeps a generic plan in some cases, such as tables
analyzed nearly empty or `plan_cache_mode = force_generic_plan`. An append through `streams` can then lock
every partition and its index. That makes appends slow and can exhaust the lock table.

## Decision

- A single append names its stream's hash partition (`streams_pNNN`). The crate computes PostgreSQL's hash
  routing for the stream id on the client.
- `Store::open` checks the routing against the server with probe ids. Any mismatch, missing grant on a
  partition, or partition outside the store's schema makes the store use `streams` instead.
- Routing prepares one statement per partition. It is used only while those statements fit the pool's sqlx
  statement cache with 36 entries to spare: `stream_partitions + 36 <= statement_cache_capacity`.
- When they do not fit, a single append goes through `streams` with one prepared statement. It never sends
  unprepared partition statements.
- `StoreConfig::append_routing` set to `AppendRouting::Streams` turns routing off.
- `append_many` always goes through `streams`. It runs with `plan_cache_mode = force_custom_plan`, set inside
  its transaction, so its plan prunes to the partitions the batch touches.
- Routing is fixed when the store opens.

## Consequences

- A routed append locks the same few relations whatever the statistics or the role's plan cache mode.
- Prepared partition statements cost plan-cache memory on every connection.
  [operations.md](../operations.md#sizing) gives the sizing rule.
- With the default cache of 100 entries, the default 64 partitions route. More partitions need a larger cache,
  or fall back.
- A pool shared by many stores may want `AppendRouting::Streams`, to keep its cache for other statements.
- `append_many` plans every batch, which costs planning time but bounds its locks.

## Alternatives

- `plan_cache_mode = force_custom_plan` on the role: a deployment setting the crate cannot guarantee.
- Appending a batch stream by stream: more round trips, and a second lock order that can deadlock.

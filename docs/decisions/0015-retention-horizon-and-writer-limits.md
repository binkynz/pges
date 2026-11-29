# 15. Retention: whole leaves, a horizon, and writer limits

Status: accepted.

## Context

Retention must drop old events cheaply and safely. Deleting rows one by one is slow and bloats tables. A drop
must not lose a commit that is still being written or not yet sequenced. Subscribers must not skip dropped
events silently, and reads must not return part of a stream.

## Decision

- Each category has a policy: `Forever`, `Window` or `SnapshotAndTruncate`. `Window` drops whole leaves; it
  has no archive step.
- `Admin::apply_retention` drops whole time leaves ([ADR 8](0008-partition-by-category-then-time.md)), oldest
  first, never single rows.
- A leaf goes only when its upper bound is past `keep` plus `max_clock_skew`, and past `max_txn_age` plus twice
  the skew. Every commit in it must also be sequenced.
- `Window` refuses a leaf while a stream in it had a commit within `keep`. `SnapshotAndTruncate` needs a
  snapshot of each such stream at or after its last version in the leaf.
- Before the drop, retention raises each stream's floor version, then records the category's horizon and start
  position in one transaction.
- Retention refuses to run while the sequencer is halted. It also refuses unless every writer role's
  `transaction_timeout` is at most `max_txn_age`.
- Each store records its writer limits, `max_clock_skew` and `max_txn_age`. Appends, retention and resequence
  read the same values. A writer may set a smaller skew, never a larger one.
- Writer limits only rise. `Admin::set_writer_limits` refuses a lower value with `Lowering`.

## Consequences

- A read below a stream's floor fails with `Truncated` instead of returning part of the stream.
- A subscription whose cursor is behind the horizon fails with `CursorBeforeHorizon`. It must rebuild, from
  `Start::Retained` or snapshots.
- New subscriptions at `Start::Retained`, and backfills, read each category from its start position.
- A limit raised by mistake stays raised. Lowering is unsafe even after every wider writer stops: commits
  written under the larger value stay out of order in the log.
- A log partition goes only once none of its rows can name a commit that still exists. A `Forever` category
  pins every log partition it writes to; `Admin::prune_log` removes other categories' dead rows.
- [concepts.md](../concepts.md#glossary) defines horizon, start position and floor version.

## Alternatives

- Lowering the horizon to the oldest kept commit: running subscriptions would skip dropped commits.
- Raising writer limits automatically when a wider writer opens: races a retention run, and needs `UPDATE` on
  `pges.stores` for writers.

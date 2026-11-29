# 8. Partition by category, then by time

Status: accepted.

## Context

Categories in one store differ in volume, lifetime and retention. Short-lived categories should be dropped whole,
not deleted row by row. Stream lookups and appends must stay fast as streams grow into the billions.

## Decision

- `commits` is LIST-partitioned by category. Each category partition is RANGE-partitioned by commit id into
  time leaves. A commit id is a UUIDv7, so its range is a time range.
- A category's bucket, `Day` or `Month`, sets its leaf width.
- Each category partition has `PRIMARY KEY (commit_id)`. `commits` itself has no key, so a commit id is unique
  within a category.
- `streams` and `snapshots` are HASH-partitioned by stream id. The number of partitions, `stream_partitions`,
  is fixed when the store is created.
- `log` is RANGE-partitioned by position.
- Names built from a category put `__` right after it (`commits_<cat>__<suffix>`). Category names may not
  contain `__`, so no generated name collides with another category's.
- `Admin::maintain` creates leaves and log partitions ahead of time. An append never runs DDL, and there is no
  default partition.
- Retention drops whole leaves ([ADR 15](0015-retention-horizon-and-writer-limits.md)).

## Consequences

- Each category gets its own indexes, vacuum and retention.
- A lookup by commit id names its category, so it touches one category's leaves.
- An append whose commit id no leaf covers fails with `AppendError::NoPartition`. `maintain` must run on a
  schedule, and `Admin::partition_headroom` reports how far ahead it is.
- Lock counts and planning grow with leaves, so a category should keep a bounded number of live leaves.
- Changing `stream_partitions` means a new store.
- [schema.md](../schema.md) has the naming rules and the partition layout.

## Alternatives

- Partition names by category id (`commits_<id>`): unambiguous, but operators and tests use category names.
- A default partition, or leaves created on append: an append would run DDL, and stray rows block attaching.

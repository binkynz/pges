# 3. One row per commit

Status: accepted.

## Context

An append writes one or more events to one stream at an expected version. Storing a row per event multiplies
index entries, WAL and log rows by the batch size. Readers almost always want the whole batch. The store also
needs one place that decides whether an append's expected version still holds.

## Decision

- An append writes one `commits` row. It holds the stream id, the category, the commit id, the event count and
  the last version. The events are packed into one payload ([ADR 13](0013-payload-frame-and-upcasting.md)).
- `streams` holds each stream's current version and newest commit id. It is the concurrency authority: an append
  updates its stream's row under a row lock, or inserts it for a new stream.
- The `streams` update and the `commits` insert are one statement, so an append is one round trip.
- The sequencer writes one `log` row per commit ([ADR 4](0004-single-sequencer-gap-free-log.md)).
- A commit's versions and a log row's positions are ranges. PostgreSQL 18 virtual columns expose them as
  `int8range` (`commits.versions`, `log.positions`), computed from the last value and the event count.
- There is no table per aggregate type and no typed payload column. Typed tables are read models.

## Consequences

- Hot tables stay narrow, and their row counts track appends, not events.
- A commit holds at most 32,767 events, the range of its `int2` event count.
- An append whose expected version does not hold matches no `streams` row and writes nothing. The row lock
  serializes appends to one stream only.
- Reads and subscriptions decode a whole commit at once. A reader that needs one event still reads its commit.
- `log` has no stream id. Anything that must find a stream's log rows goes through `commits`.

## Alternatives

- One row per event: more rows, index entries and WAL per append, and a per-event version check.
- A version check by `SELECT ... FOR UPDATE`, then `INSERT`: two round trips per append.

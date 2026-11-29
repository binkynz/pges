# 4. One sequencer and a gap-free log

Status: accepted.

## Context

Commits get their ids before they commit, and writers commit in any order. A subscriber reading by commit id
could pass a commit that becomes visible later and miss it for good. Subscribers need a position that only
grows in the order commits became visible, with no holes to wait on.

## Decision

- One sequencer per database writes the log. `pges.sequencer` is a single row holding the lease, the fence,
  the source's resume token and the halt reason.
- A sequencer takes the lease by bumping the fence and renews it on a timer. Each batch checks the fence in
  its own transaction, so a deposed leader cannot write. Standbys wait for the lease to lapse or be released.
- The sequencer reads committed appends from a source ([ADR 5](0005-logical-source-default-outbox-fallback.md))
  and assigns positions in source order. Positions are per store, gap-free and in commit order.
- A source delivers a commit only once it is visible on the primary. A reader that finds a log row always
  finds its commit.
- One database uses one kind of source. A trigger on `pges.stores` enforces it with SQLSTATE `PGE02`, which
  migrations report as `MigrateError::OutboxMismatch`.

## Consequences

- Subscribers keep one cursor per store, or per shard. They never wait on a gap.
- There is no order across stores.
- Within one category, positions have gaps: other categories' commits sit between them.
- Sequencing throughput is one process per database. It is bound by the database's WAL rate, not by commits
  per second.
- A sequencer must run for subscribers to see anything. Appends do not depend on it.
- A standby takes over after a graceful shutdown at once, and after a crash when the lease expires.
- The trigger holds for every writer of `pges.stores`, not only the migration runner.
- The protocol is specified in TLA+ in `spec/`.

## Alternatives

- Read by commit id with a visibility delay: misses commits that commit later than the delay.
- A database sequence per append: positions follow allocation, not commit order, and leave gaps on rollback.

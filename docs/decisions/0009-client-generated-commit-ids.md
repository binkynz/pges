# 9. Client-generated commit ids

Status: accepted.

## Context

A writer can lose the reply to an append that committed. Retrying it blindly appends the events twice, or fails
with a version conflict that hides the success. Retention and resequence also need a time order for commits
that does not depend on when the sequencer saw them.

## Decision

- Every commit has a UUIDv7 commit id chosen by the client. The crate generates one unless the caller sets it
  with `Append::commit_id`.
- Commit ids increase within a stream: an append's id must be above the stream's `last_commit_id`.
- An append whose id is at or below `last_commit_id` writes nothing. If that id is the stream's stored commit,
  the append returns `Outcome::Deduplicated`, however late the retry comes.
- The database checks each new id against its own clock. An id more than the writer's `max_clock_skew` away
  from the statement's timestamp fails with `CommitIdSkew`. A value that is not a UUIDv7 is refused.
- A generated id that falls behind the stream's `last_commit_id` is replaced. The crate locks the stream row
  and picks the new id under the lock, so it cannot fall behind again.
- A caller's id is never replaced. If it falls behind, the append fails with `CommitIdOutOfOrder`.

## Consequences

- Retrying an append with the same commit id is idempotent, also after a lost connection.
- A commit id bounds its commit time to within the skew. Retention and resequence rely on that bound
  ([ADR 15](0015-retention-horizon-and-writer-limits.md), [ADR 7](0007-halt-on-slot-loss.md)).
- `Store::handle` deduplicates commands by commit id. A command that already applied returns its stored commit
  without deciding again.
- Writers need clocks within `max_clock_skew` of the database.
- On a hot stream, some appends run again with a new id under the row lock.
- A commit id is unique within a category, not across a store.

## Alternatives

- Server-generated ids: a retry after a lost reply cannot be told apart from a new append.
- Retrying with fresh ids without the row lock: later appends keep overtaking one that waits.

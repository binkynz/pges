# 7. Halt on slot loss, recover with resequence

Status: accepted.

## Context

A replication slot can be lost. It can be invalidated for keeping too much WAL, or dropped. A promoted standby
can also bring a copy of the slot that is ahead of the stored token. Each case means the slot will not deliver some commits again.
A sequencer that quietly creates a new slot skips those commits. Their subscribers never see them, and nothing
reports it.

## Decision

- The sequencer never recreates a lost slot. Every time the logical source opens, it checks the slot before
  `START_REPLICATION`.
- Each `SlotLost` case is a halt: an invalidated slot, a missing slot while a token is stored, and a slot
  confirmed past the stored token. So is a new slot whose snapshot already holds commits.
- A halt is recorded in `pges.sequencer.halted`. Every sequencer then refuses to start.
- An operator recovers with `resequence` (`LogicalSource::resequence`, or `pges-sequencer resequence`). It
  creates a new slot and finds, as of its snapshot, every commit with no log row. It searches each store's
  commits from `max_txn_age + 2 × max_clock_skew` before its newest sequenced commit.
- Resequence writes those log rows in commit id order, stores the slot's consistent point as the token, and
  clears the halt, in one transaction.

## Consequences

- No commit is skipped or sequenced twice, provided writer transactions are capped at `max_txn_age`.
  Resequence refuses to run unless every listed writer role has that cap.
- Every sequencer must be stopped while resequence runs. It takes the sequencer lease to keep them out.
- Recovered commits are ordered by commit id, not commit order. Order within a stream holds; order across
  streams is best effort.
- Retention scans the recovered range whole ([ADR 15](0015-retention-horizon-and-writer-limits.md)).
- After a standby promotion, read models built above the promoted log may hold events the log no longer has.
  They need a rebuild or a rewind.
- [operations.md](../operations.md) has the runbooks.

## Alternatives

- Recreate the slot automatically: skips commits silently.
- Halt on any timeline change: halts on every clean switchover, where nothing was lost.

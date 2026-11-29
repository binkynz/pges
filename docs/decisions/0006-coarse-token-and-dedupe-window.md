# 6. A coarse token and a dedupe window

Status: accepted.

## Context

A source resumes from a token: for logical replication, the end LSN of the last transaction sequenced. Storing
the token with every batch costs a row update and a synchronous commit per batch. Storing it rarely means a
restarted source replays commits that are already in the log. Those replays must not get a second position.

## Decision

- The sequencer stores the source's token, and the coarse high-water marks (`pges.stores.last_position`,
  `categories.last_position`), at most once per `token_interval`. The default is one second.
- The token commits with `synchronous_commit = on`. The source is acknowledged only after that commit, so a
  slot is never confirmed past log rows a crash could lose.
- When a term starts, the sequencer seeds a dedupe window with the commit ids of the log rows above the coarse
  store mark. A replayed commit found in the window is dropped.
- The window tracks the replay by position. A replayed row ends the replay of the rows before it, and a new
  commit ends it all.
- Until the replay ends, the coarse mark is written just below the oldest row the source may still replay.
  The next term then seeds its window with every such row.
- The outbox needs no token: a drained row is gone in the same transaction as its log row.

## Consequences

- A busy sequencer writes the token about once a second, not once per batch.
- A restart replays up to one `token_interval` of commits. The sequencer reads them and drops them.
- Positions are never assigned twice, across crashes and takeovers, because the window always covers what the
  source can replay.
- The coarse marks lag the log by up to one `token_interval`. Readers use the log, not the marks.
- `TokenInterval::EveryBatch` stores the token with every batch. A restart then replays nothing already
  sequenced, at the cost of a write per batch.

## Alternatives

- A token per batch: one synchronous token write per batch, for every batch.
- Replication origins, committing the token with the log rows: need grants the sequencer role may not have.

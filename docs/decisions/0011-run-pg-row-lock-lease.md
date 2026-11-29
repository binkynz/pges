# 11. In `run_pg`, the subscription row lock is the lease

Status: accepted.

## Context

A subscription instance holds a lease on its shard: a fence and an expiry in its `subscriptions` row. A `run_pg`
handler writes its read model in the same transaction as the checkpoint, so delivery is exactly once. Renewing
the lease on a second connection while the handler runs updates the same row. Under REPEATABLE READ or
SERIALIZABLE, the checkpoint then fails with a serialization error on every attempt once a batch outlasts
half the lease.

## Decision

- A `run_pg` batch's first statement locks its shard's row (`FOR NO KEY UPDATE`), fenced, in the batch's
  transaction. The lock is the lease until the transaction ends.
- Nothing renews the lease beside the handler. The checkpoint moves the cursor and renews the lease, and it
  commits with the handler's writes.
- Acquire skips locked rows, and a redefine waits for the running batch. The fence cannot move during a batch.
- The handler picks its isolation level with `PgHandler::isolation()`, applied in the `BEGIN`.
- The lock statement returns the transaction's id. The checkpoint moves the cursor only in that transaction.
  A handler that ended it with a raw `COMMIT` or `ROLLBACK` fails the batch with a fatal error.
- The lock statement sets TCP keepalives from the lease, local to the transaction. A vanished client's lock
  then ends within about one lease.

## Consequences

- `run_pg` needs one store connection per instance, not two.
- A deposed instance cannot run a handler to completion only to roll back: a takeover is found before the
  handler runs.
- A holder that hangs inside its handler while connected keeps the shard. `idle_in_transaction_session_timeout`
  on the role bounds a holder stuck between statements, if handlers never pause that long.
- Keepalives do not cover Unix sockets, or a proxy that answers the server's probes. A proxy needs its own
  timeouts.
- The checkpoint compares the stored cursor, so a stale batch rolls back instead of applying twice.
- `run` keeps the side renewal, because its handler's writes are not in a pges transaction.

## Alternatives

- Leases in a separate row or table: the checkpoint still checks the fence, and every lease statement changes.
- Forcing READ COMMITTED: removes isolation levels handlers may need for their own reads.

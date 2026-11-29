# 17. Trust boundary and bounded lock waits

Status: accepted.

## Context

pges coordinates through locks any connected role can see or take. Advisory keys are visible to every role in
`pg_locks`. `NOTIFY` needs no privilege. A function resolves names through its caller's `search_path` unless it
pins one. Administration that waits on a lock forever can also drain a store's pool.

## Decision

- Every role that can connect to the database is trusted for availability, not for data. Such a role can delay
  migrations or maintenance, but cannot change or read what its grants forbid.
- Give pges a database of its own, and run `REVOKE CONNECT ON DATABASE <db> FROM PUBLIC`. Grant `CONNECT` only
  to pges's roles.
- The migration lock is the `pges` row of `pges.scopes`, taken `FOR UPDATE`, which needs `UPDATE`. An advisory
  key guards only the first shared migration, before the table exists. The maintenance lock is an advisory key
  per store, because `Admin` holds it across transactions.
- Migrations and `Admin` operations try their lock, with a backoff of 10 ms to 250 ms, up to a total wait. The
  default wait is 60 s (`MigrateConfig::lock_wait`, `Admin::with_lock_wait`).
- A wait that runs out fails with `LockTimeout`, naming the holder's pid and role.
- A waiting `Admin` operation returns its pooled connection between tries.
- Functions the migrations create pin `search_path = pg_catalog, pg_temp` and name every pges object with its
  schema.

## Consequences

- A role that holds a key blocks the first migration or every `Admin` call. It shows up as `LockTimeout`,
  never as a hang.
- Tries are not fair, and a freed lock is noticed up to 250 ms late. Neither matters for migrations or
  maintenance.
- A function in `public` cannot stand in for a built-in that a pges function calls.
- Pinning `search_path` costs a setting save and restore per call, once per appended commit.
- Wake-up notices are untrusted ([ADR 12](0012-wakeups-are-hints.md)).
- [operations.md](../operations.md#roles-and-grants) lists the roles and grants.

## Alternatives

- `lock_timeout` around a queued wait: the waiter keeps its pooled connection, and the DDL needs it restored.
- A dedicated connection for `Admin`: skips the pool's `after_connect`, where a deployment may `SET ROLE`.

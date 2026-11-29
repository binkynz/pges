# 14. Frozen migrations, expand then contract

Status: accepted.

## Context

pges is a library. Its schema lives in the application's database, and several processes of different
releases run against it during a rolling deploy. A migration must never break the release that is still
running. A database must also refuse a crate release that no longer matches its schema.

## Decision

- Migrations are SQL files embedded in `pges-postgres`. Each belongs to a scope: the shared `pges` scope, each
  store, and each store's outbox (`<store>.outbox`).
- `pges.migrations` records every applied migration with its checksum. `pges.scopes` records each scope's
  schema version and `min_compatible`.
- Released migrations are frozen. Migration 0001 is frozen from 0.2.0 on. A test pins each released
  migration's checksum.
- Every schema change is a new migration, written expand then contract. A release that expands keeps
  `min_compatible` at or below the previous release, so that release keeps working.
- A later release contracts: it raises `min_compatible` once no supported release needs the old shape.
- A crate checks its scopes when a store opens: `SchemaBehind` when migrations are missing, `CrateTooOld`
  below `min_compatible`, `ChecksumMismatch` for an edited migration.
- Every lease renewal and acquire, of the sequencer and of subscriptions, repeats the compatibility check in
  the same statement. A refused holder stops with `CrateTooOld` and releases its lease.

## Consequences

- Upgrades are rolling, one release at a time. [operations.md](../operations.md#upgrading) has the steps.
- A long-running sequencer or subscriber of an unsupported release stops within one renewal. A newer standby
  takes over.
- Appends and reads hold no lease, so they are checked only at open.
- An edited released migration fails every existing database with `ChecksumMismatch`.
- 0.1.x was a preview with no upgrade path: its databases must be recreated.
- The migration lock is a row of `pges.scopes`, so taking it needs `UPDATE` on that table.

## Alternatives

- Make a contracting migration wait for old lease holders: a schema change, and it blocks the migration
  instead of stopping the old process.
- A separate compatibility query per renewal: one more round trip each.

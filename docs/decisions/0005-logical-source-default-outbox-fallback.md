# 5. Logical replication by default, the outbox as fallback

Status: accepted.

## Context

The sequencer needs every committed append, in commit order, exactly once
([ADR 4](0004-single-sequencer-gap-free-log.md)). Logical replication delivers commits in WAL commit order
and costs writers nothing extra. It needs `wal_level = logical` and a role with `REPLICATION`, which some
hosted databases do not grant. The published replication clients did not cover TLS with channel binding, or
pulled in OpenSSL.

## Decision

- The default source is logical replication through pges's own client, `pges-replication`. It speaks the
  replication protocol and the subset of pgoutput the sequencer needs.
- TLS uses rustls with the `ring` provider. There is no OpenSSL and no `aws-lc-rs`, so builds need no
  cmake, nasm or system TLS library.
- The outbox is the fallback for databases without logical decoding. Appends also insert into the store's
  `pending` table. A trigger notifies the source on `pges__outbox`, and the source drains `pending` in the
  same transaction that writes the log rows.
- The outbox is an option script with its own versioned scope, `<store>.outbox`. A store chooses it at
  creation.
- `Source` is a public trait. The sequencer is generic over it, so other sources can live outside the
  published crates.
- Cargo features exist only for heavy dependencies. The logical source is a default feature
  (`source-logical`); the outbox has no feature, because it adds no dependency.

## Consequences

- An outbox append writes one more row and sends a `NOTIFY`. PostgreSQL serializes notifying commits on a
  server-wide lock, so the outbox does not suit high write rates.
- The logical source holds a replication slot. Slot loss is a halt ([ADR 7](0007-halt-on-slot-loss.md)).
- pges maintains a replication client, including its TLS and SCRAM channel binding.
- Every dependency is published on crates.io, so the crates can be published.
- [operations.md](../operations.md) lists each source's server settings and grants.

## Alternatives

- A published logical replication crate: lacked TLS with channel binding, or needed OpenSSL.
- Polling `pending` on a timer: adds latency at idle and load at rest; the trigger replaced it.

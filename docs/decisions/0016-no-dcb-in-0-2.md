# 16. No DCB in 0.2

Status: accepted.

## Context

Dynamic Consistency Boundaries (DCB) condition an append on tags across streams, instead of on one stream's
version. They suit some domains, but need their own schema: tag tables, indexes and a different append
statement. An unused DCB column or table in migration 0001 would be frozen with it, as
[ADR 14](0014-frozen-migrations-expand-contract.md) describes. It would constrain a later design before anyone uses it.

## Decision

- 0.2 has no DCB: no schema, no column and no API.
- DCB may come later as an option script with its own versioned scope, as the outbox does with `<store>.outbox`
  ([ADR 5](0005-logical-source-default-outbox-fallback.md)).

## Consequences

- Concurrency control is per stream: the expected version on `streams`
  ([ADR 3](0003-one-row-per-commit.md)). A rule across streams needs one stream that owns it, or `append_many` with an
  expected version per stream.
- Migration 0001 carries nothing for DCB, so freezing it commits to nothing about DCB.
- Adding DCB later is additive. A store opts in, and stores without it are unchanged.
- An option scope gets its own checksums and `min_compatible`, so it can evolve apart from the store schema.

## Alternatives

- Ship the DCB schema now without an API: freezes a design nobody has used.
- Keep the unreleased `opt_dcb.sql` script: no public option created a DCB store, so it was untested surface.

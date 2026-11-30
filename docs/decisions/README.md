# Decisions

Each file records one decision that shapes pges: its context, the decision, its consequences, and the
alternatives it was chosen over. The other docs say what pges does; these say why.

| ADR | Decision |
|---|---|
| [0001](0001-sqlx.md) | sqlx for every connection but the replication stream; crate code never begins a savepoint through sqlx. |
| [0002](0002-sql-files-and-typed-statements.md) | Every statement is a `.sql` file with a header, rendered from typed values and checked against PostgreSQL 18. |
| [0003](0003-one-row-per-commit.md) | One `commits` row per append; `streams` decides concurrency; versions and positions are ranges. |
| [0004](0004-single-sequencer-gap-free-log.md) | One leased, fenced sequencer per database gives gap-free per-store positions in commit order. |
| [0005](0005-logical-source-default-outbox-fallback.md) | Logical replication through `pges-replication` by default; the outbox where logical decoding is off. |
| [0006](0006-coarse-token-and-dedupe-window.md) | The resume token is stored about once a second; a dedupe window drops replayed commits. |
| [0007](0007-halt-on-slot-loss.md) | A lost or ahead slot halts the sequencer; an operator recovers with `resequence`. |
| [0008](0008-partition-by-category-then-time.md) | `commits` by category, then time; `streams` and `snapshots` by hash; `log` by position. |
| [0009](0009-client-generated-commit-ids.md) | Client-generated UUIDv7 commit ids make retries idempotent and bound commit time. |
| [0010](0010-append-partition-routing.md) | Single appends name their hash partition when the statements fit the cache; `append_many` uses custom plans. |
| [0011](0011-run-pg-row-lock-lease.md) | A `run_pg` batch locks its subscription row; the lock is the lease. |
| [0012](0012-wakeups-are-hints.md) | Wake-ups are hints and the log is the truth; the gRPC watch has its own versioned crate. |
| [0013](0013-payload-frame-and-upcasting.md) | Opaque payloads in a versioned frame; fixed type names; strict upcast chains; unknown events decode as `Unknown`. |
| [0014](0014-frozen-migrations-expand-contract.md) | Released migrations are frozen; changes expand then contract, checked by `min_compatible`. |
| [0015](0015-retention-horizon-and-writer-limits.md) | Retention drops whole leaves past the writer limits, records a horizon, and limits only rise. |
| [0016](0016-no-dcb-in-0-2.md) | No DCB in 0.2; it may return as an option script with its own scope. |
| [0017](0017-trust-boundary-and-bounded-lock-waits.md) | Connected roles are trusted for availability only; lock waits are bounded; functions pin `search_path`. |
| [0018](0018-relay-at-least-once-handler.md) | The relay is an at-least-once `run` handler with gapless sinks; consumers dedupe by version and treat deletions as terminal. |
| [0019](0019-relay-wire-contract-cloudevents.md) | Relayed messages are CloudEvents 1.0 in binary mode on the Kafka and NATS bindings; ids include the destination. |

## When to write one

Write an ADR when a change:

- picks between designs that a later contributor might reasonably reopen;
- changes a persisted shape, a protocol, or a guarantee the docs promise;
- adds a dependency or a rule that every crate must follow.

Bug fixes, renames and tuning do not need one. Put their reasoning in the commit message or the SQL header.

## How to write one

- Name it `NNNN-slug.md`, with the next free number.
- Keep it to about 300 words, in four sections: Context, Decision, Consequences, Alternatives.
- List at most two alternatives, one line each.
- Put no dates in the body. Git has the history.
- Do not edit a decision that was replaced. Write a new ADR, and mark the old one `Status: superseded by NNNN`.
- Link to rustdoc, SQL headers and the other docs for detail; do not repeat it.

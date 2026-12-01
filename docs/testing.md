# pges — testing

## Backends

Tests need PostgreSQL 18 with `wal_level = logical`. `pges-testing` picks a server once per process, in this
order:

1. `PGES_TEST_DATABASE_URL`, if set.
2. `PGES_TEST_BACKEND=docker` or `=local`, which forces that backend.
3. The local cluster from `pg-up`, if its socket exists in `./.pg` (or `PGES_PG_DIR`).
4. A Docker container named `pges-test-pg18`, started through testcontainers and reused across runs.

`cargo test` needs no configuration. The chosen backend is printed once, visible with `--nocapture`.

## Running

With Docker only:

```sh
cargo test
```

The first run pulls `postgres:18` and starts the container. Later runs reuse it. Remove it with
`docker rm -f pges-test-pg18`.

With Nix:

```sh
nix develop        # pinned Rust toolchain, PostgreSQL 18, cargo-nextest, cargo-deny
pg-up              # throwaway cluster in ./.pg on a unix socket; tests find it automatically
cargo nextest run  # or cargo test
pg-down            # stop; pg-down --clean also deletes ./.pg
```

`cargo nextest` runs one process per test, so use it with `pg-up` or another long-lived server. It does not
run doctests. `cargo test` runs the README examples as doctests; `pges-examples` includes the workspace
README, which is outside every published package.

### Examples

`cargo test` also runs every example in `examples/examples/`: `examples/tests/run.rs` includes each one as a
module and calls its `run()`. Each example makes its own database, on `PGES_TEST_DATABASE_URL`, else on
`DATABASE_URL`, else on the server `pges-testing` picks. `run()` drops the database and its slots, even when
the example fails. The `outbox` example also needs a NATS server with JetStream: `NATS_URL` names one, or else
it starts the `pges-test-nats` container (see Faults, Brokers).

## Isolation

- The shared `pges` migrations are applied once to a template database. Its name includes a hash of the
  migrations' checksums, so editing one builds a new template.
- Each test gets its own database, cloned from the template (`TestDb::new`). It creates its stores and
  categories through the `pges-testing` helpers, and ends with `TestDb::cleanup`.
- `TestDb::cleanup` fails if a replication slot is left, so a test notices it.
- A `TestDb` dropped without `cleanup` drops its slots and its database. A killed process runs no `Drop`, so
  the first `TestDb::new` of each process drops `t_*` databases more than an hour old.
- Slot names and `application_name` are server-wide. Tests derive slot names from their database. A test that
  finds or ends sessions by name also filters on `datname = current_database()`.
- `pges-testing` takes advisory key `726637` while it builds a template database.
- The test server runs with `fsync`, `synchronous_commit` and `full_page_writes` off. Tests that read logical
  decoding output set `synchronous_commit = on` in their session, because decoding sees only flushed WAL.

To clean up the shared `pg-up` cluster by hand, wait until no tests run. Then drop inactive `pges_*` slots,
then the `t_*` databases:

```sql
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
WHERE slot_name LIKE 'pges\_%' AND NOT active;
SELECT format('DROP DATABASE %I WITH (FORCE)', datname) FROM pg_database WHERE datname LIKE 't\_%' \gexec
```

## Rules

- A test fails when a component recovers from an error it did not expect: any sequencer
  `Status::Recovering`, or any subscription `State::Recovering`. Recovery loops hide bugs. Tests that expect
  a recovery say so.
- A test of a timing-sensitive property must be able to fail. Check it by breaking the code once and
  watching the test fail.
- Each transactional future gets a drop test ([Cancellation](#cancellation)).
- Ordering guarantees get property tests.

### Cancellation

`pges_testing::cancel` drops a future at each of its await points, then checks that no connection is left
in a transaction or holding a lock. Its rustdoc describes the harness.

### Compile-fail tests

The trybuild `tests/compile_fail.rs` snapshots hold rustc's wording, so they run only on the toolchain CI
pins (`TOOLCHAIN`, 1.97.1). To move to a new stable, bump the ci.yml pin and the `TOOLCHAIN` constants, then
re-bless with `TRYBUILD=overwrite cargo test --test compile_fail`.

## Faults

**Fail points.** `pges-postgres`, `pges-sequencer` and `pges-subscribe` have a `failpoints` feature, built on
the `fail` crate. Without the feature the points compile to nothing. Each crate's `tests/failpoint.rs` turns a
point on with `fail::cfg("<name>", "1*panic->off")`. The task that reaches it panics once, as a dying process
would. The test then checks the invariants after a restart or takeover.

| Point | Where |
|---|---|
| `sequencer-batch-read` | the source gave a batch; nothing is written |
| `sequencer-batch-written` | the log rows are written; the batch has not committed |
| `sequencer-batch-committed` | the batch committed; the token may not be stored or acked |
| `sequencer-release` | a leader shutting down, before it releases its lease |
| `subscribe-handled` | the handler applied a batch (`run_pg` and `run`); the checkpoint has not moved |
| `subscribe-renew` | before a lease renewal on the side |
| `append-before-commit` | an append in its own transaction, before `COMMIT` |

```sh
cargo test -p pges-sequencer --features failpoints --test failpoint
```

**Network faults.** `pges_testing::proxy::Proxy` runs in process. It drops connections and holds bytes in one
direction. `pges_testing::toxiproxy::ToxicProxy` runs [Toxiproxy](https://github.com/Shopify/toxiproxy) for
latency, resets, cuts after N bytes and bandwidth limits. It needs Docker on Linux, whatever the test backend.
`PGES_TEST_CPUSET` pins its container to given CPUs. Each crate's `tests/toxic.rs` uses it.

**Brokers.** pges-relay's `tests/nats.rs` and `tests/kafka.rs` (features `nats`, `kafka`) start reused
containers, `pges-test-nats` and `pges-test-redpanda`; `PGES_TEST_CPUSET` pins them too. Redpanda listens on
the fixed host port 29392, as it must advertise its address before it starts, so the Kafka tests fail when
another process holds that port. The port is below Linux's ephemeral range, which outgoing connections use.

## Mutation testing

`cargo-mutants` runs by hand, never in CI. Run it on code whose tests need no database, with those tests:

```sh
cargo mutants -p pges-core --all-features -- --lib --test event --test fuzz
cargo mutants -f crates/pges-sequencer/src/logical/progress.rs -f crates/pges-sequencer/src/logical/pending.rs -- --lib
cargo mutants -f crates/pges-subscribe/src/read/plan.rs -- --lib
cargo mutants -f crates/pges-postgres/src/append/classify.rs -- --lib
```

`--shard k/n` splits a long run. A mutation run that is killed leaks its databases and slots; clean them up
as above.

## CI

`.github/workflows/ci.yml` has six jobs:

- `lint`: formatting, `ci/literals.sh`, clippy, and rustdoc with `-D warnings`. It also builds each crate's
  docs and runs its doctests with no features, then with each feature alone.
- `test`: the workspace with all features, then the library crates on their default features. Feature
  unification in a workspace run would otherwise hide code paths that exist only without a feature.
- `msrv`: `cargo check` of the workspace on Rust 1.94.
- `deny`: `cargo deny check`.
- `semver`: `cargo-semver-checks` against each crate's newest release. A breaking change fails it unless
  the workspace version has the next minor version. It skips `pges-relay` until the crate's first release,
  as crates.io has no baseline for it.
- `upgrade`: builds a database with the previous release from crates.io, then runs
  `crates/pges/tests/upgrade.rs` on it. The test migrates, reads, appends, and resumes the sequencer and a
  subscription. `ci/upgrade.sh` refuses a pin older than 0.2.0, since 0.1.x has no upgrade path.

`lint` and `test` use Rust 1.97.1, the toolchain of the compile-fail snapshots. The tests start their own
PostgreSQL container, because GitHub service containers cannot set `wal_level = logical`. The relay's tests
also start NATS and Redpanda containers on the runner's Docker, and its `kafka` feature builds librdkafka
from source with the runner's C toolchain.
`.github/workflows/release.yml` runs CI on the tagged commit and publishes only when it passes.

## Stress and nightly runs

`.github/workflows/stress.yml` runs every night and on demand. It is not a required check. It finds races
that a single run rarely hits.

The `stress` job runs the tests in `.github/stress/tests.txt` over and over, one test per process, several at
once. The server is held to few CPUs. Two profiles run side by side, each with a 45-minute budget:
`slow-server` and `starved-runner`. A manual run takes a budget of 1 to 75 minutes and a filter.

`tests.txt` lists the tests where repetition adds signal, one per line: package, target, test name or `*`,
and an optional weight. The script fails if a line names a test that does not exist. Add each new
concurrency test to the list.

`.github/stress/run.sh` starts its own `postgres:18` container and runs `STRESS_JOBS` workers until
`STRESS_BUDGET_SECS` is over. It prints a table per test and exits 1 if any run failed. A run that fails
because the server stopped counts as `server-lost` and ends the job. Run it locally with a short budget:

```sh
STRESS_BUDGET_SECS=180 STRESS_JOBS=2 STRESS_FILTER='append_many|retry_lock' .github/stress/run.sh
```

`STRESS_PG_CPUS`, `STRESS_PG_CPUSET`, `STRESS_CPU_HOGS` and `STRESS_OUT` set the rest.

The `invariants` job runs `crates/pges-subscribe/tests/invariants.rs` with 16 random seeds, plus the
synchronous-standby case. A seed fixes the schedule of a random workload: appends, retention, and crashed
sequencers and subscriptions. The job summary lists the seeds first. Replay a failure with
`PGES_INVARIANTS_SEEDS=<seed>,`.

pges-relay's `crash` test (`relay_survives_kill_and_retry`) takes a seed too. The seed fixes where its sink
fails and where the relay crashes. `PGES_RELAY_CRASH_SEED=<seed>` sets it; without it the test uses a fixed
seed. The test prints the seed it used.

## TLA+ specification

`spec/Pges.tla` models the sequencer, the logical source and subscriptions, with crashes, stalls and
takeovers. TLC checks that positions are gap-free and follow commit order, and that the log is the WAL's
commits in order. It also checks that `run_pg` applies each position exactly once, and that a reader never
passes a commit it did not see. `spec/Relay.tla` models the relay on top of a given log: instances that
compete for the shard, publish a batch to NATS or Kafka and checkpoint after every acknowledgement, with
crashes, failed publishes, a holder that stalls past its lease and Kafka's late appends, and a consumer that
applies the broker's messages through `Dedupe`. TLC checks that the checkpoint never passes a message the
broker lacks, that the broker never stores a stream's version without the one before it, and that the
consumer applies each stream's versions once, in order, and nothing after the stream's deletion.
`spec/README.md` lists every property.

```sh
spec/tlc.sh                 # every configuration
spec/tlc.sh Pges.cfg        # one
```

The script runs TLC in Docker and fails unless each configuration ends as expected.
`NoVisibilityWait.cfg` must violate `NoGap`, which shows why the sequencer waits for visibility.
`RelayVersionOnly.cfg` must violate `NothingAfterDelete`, which shows why `Dedupe` treats a deletion as
final. The spec is checked by hand, not in CI.

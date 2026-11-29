# pges-bench

Benchmarks for pges. Not published. Results are not kept in this repository.

## Running

```sh
cargo run -p pges-bench --release -- <command> --help
cargo run -p pges-bench --release -- append
cargo run -p pges-bench --release -- --database-url $URL sequencer
```

Each result is a JSON line on stdout. The first line describes the machine and the server settings. A table
of the results follows on stderr.

Every command except `scale` and `server` runs in a scratch database, dropped afterwards with its replication
slot. The database is created:

- on the server of `--database-url`, whose role needs `CREATEDB`, `REPLICATION` for the logical source, and
  `pg_checkpoint` for `append`'s `CHECKPOINT`;
- otherwise on the server `pges-testing` picks: `PGES_TEST_DATABASE_URL`, the local `pg-up` cluster, or
  Docker.

The test servers run with `fsync`, `synchronous_commit` and `full_page_writes` off. Their WAL and latency
figures do not describe a durable server, so use [a durable server](#a-durable-server) for numbers that
matter. WAL counters are server-wide, so run on a server nothing else writes to.

## Commands

| Command | Measures |
|---|---|
| `append` | Append throughput and p50/p99/p99.9 latency: one hot stream against `--streams` streams, single appends against batches and `append_many`, at each `--concurrency`. Also WAL bytes, records and full-page images per event. |
| `sequencer` | For the logical and the outbox source, at payloads below and above the TOAST threshold: throughput draining a backlog, then the lag from an append returning to the watch announcing its position, at `--rate`. |
| `outbox-notify` | Append throughput of an outbox store against a store without the outbox, at each `--concurrency`. It shows the cost of the server-wide NOTIFY lock. |
| `read` | The catch-up rate of a subscription over `--events` events, and `load` latency for streams of each of `--lengths` events. |
| `partitions` | Category and store-wide reads as a category's daily leaves grow (`--leaves`): catch-up rate, planning and execution time, plan-cache memory, relation locks, and lock-manager waits under `--readers`. |
| `wake` | Commit-to-handler lag for many live subscriptions, woken by the in-process watch or the gRPC watch, while writers append at `--rate`. Also the connections in use and any `Recovering` states. |
| `scale` | Appends, loads, catch-up, the sequencer and retention in a large, lasting database ([Scale](#scale)). |
| `command` | `Store::handle` against a plain append at each `--concurrency`: distinct streams, one hot stream (attempts per command, conflicts), and snapshots every 100 events. Throughput and p50/p99/p99.9 latency. |
| `run-pg` | A `run_pg` projection upserting a row per event: events/s draining `--events` at each of `--batch-sizes` (sharded too with `--shards`), then append-to-commit lag at `--rate`. |
| `retention-load` | `Admin::apply_retention` dropping old leaves while writers, `load`s and a subscription run: each run's time, and append, load and lag p50/p99/max against a phase without retention. |
| `server` | Not a measurement: starts or stops [a durable server](#a-durable-server) to benchmark. |

Notes on method:

- `append` runs `ANALYZE` after its prefill, as autovacuum would. `--statistics autovacuum` skips it, so the
  appends start with the plans the prefill cached.
- `append` runs a `CHECKPOINT` first, unless `--checkpoint skip`.
- `append`, `outbox-notify`, `load`, `command`, `run-pg`'s lag run and `retention-load` run unmeasured for
  `--warmup` first, so connections are open and statements prepared.
- The sequencer's writers are an open loop. A call's latency counts from when it was due, so a stall shows in
  the calls it delayed. Each append's position is read back from the log by commit id, so the lag is exact
  per event.
- `partitions` also runs a one-statement category read (`bench/sql/partitions/category_read_lateral.sql`), to
  compare with the two-step read the crates use.

## Scale

`scale` needs `--database-url`. It works in the database `--database` (default `pges_scale`), which `fill`
creates and nothing drops. Drop it, or stop the server, when you are done.

```sh
pges-bench --database-url $URL scale fill --streams 100000000
pges-bench --database-url $URL scale append --streams existing --concurrency 1,16,64
pges-bench --database-url $URL scale load
pges-bench --database-url $URL scale catch-up --scope store --from 0.5
pges-bench --database-url $URL scale drain
pges-bench --database-url $URL scale retention --category jobs --keep-days 7
```

| Action | Does |
|---|---|
| `fill` | Generates a store of `--streams` streams, with their commits and log rows, in SQL. |
| `append` | Appends to random existing or new streams; with `--batch`, `append_many` of that many streams. |
| `load` | Times `load` of random existing streams. |
| `catch-up` | Times a category or store-wide subscription catching up from a share of the log. |
| `drain` | Bootstraps the logical source, resequences, appends a backlog, and times the sequencer draining it. |
| `retention` | Sets a window retention on one category and times `Admin::apply_retention`. |

`fill` writes three categories:

- `orders`: monthly leaves, single-event commits;
- `audit`: monthly leaves, 10-event commits;
- `jobs`: daily leaves, single-event commits.

Commits are spread evenly in time, up to a minute before the fill. Rows go into the tables the crate created,
but not the way appends write them. Inserts are multi-row, `streams` rows are never updated, and log rows are
written in commit id order. `--content streams` writes only `streams` rows, to compare `--stream-partitions`
counts.

`drain` and `retention` need the writer role (`--writer-role`, default `postgres`) to cap its transactions:
`ALTER ROLE postgres SET transaction_timeout = '1h'`. `drain` leaves its replication slot behind. Drop the slot
before long runs, or it holds WAL.

## A durable server

`pges-bench server start` creates the container `pges-bench-durable`, on port 54330 of 127.0.0.1, and keeps it
until `pges-bench server stop`. `--name` and `--port` change them. Its data lives in a Docker volume on the
host's disk. Benchmark it with `--database-url postgres://postgres:postgres@127.0.0.1:54330/postgres`.

- `--replica async` or `--replica sync` adds a streaming hot standby.
- `pges-bench server settings` lists the settings, with `fsync`, `synchronous_commit` and
  `full_page_writes` on, as in production.
- `--set name=value` overrides a setting or adds one. Add `--set wal_keep_size=64GB` to read the WAL of a run
  longer than a checkpoint with `pg_walinspect`.

The container shares the machine with the benchmark client, so its numbers describe that machine. Its WAL
flush latency bounds a single writer's commits per second.

Numbers are a baseline for one machine and one configuration, to compare changes against. They are not
targets. `tests/smoke.rs` runs each command for about a second under `cargo test`, so the benchmarks keep
compiling and working.

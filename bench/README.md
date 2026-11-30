# pges-bench

Benchmarks for pges. Not published. The results of a [published run](#published-run) are kept in
`bench/results/<commit>/` and summarised in [docs/benchmarks.md](../docs/benchmarks.md).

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
| `gap-free` | Whether the sequencer earns its complexity. pges against two simpler gap-free logs on plain tables: positions from a one-row frontier locked until commit, and a transaction-id watermark that reads below the snapshot's xmin. Events/s delivered to a tailing reader, catch-up time, append latency, commit-to-reader visibility, and server and client CPU, at each `--writers`, `--events-per-commit` and `--rate`. `pges-append-only` is pges's append with no sequencer or reader, to separate append cost from ordering cost. The table arms' readers poll, or also wake on NOTIFY (`--wakes`). `--long-transaction` holds an unrelated transaction open meanwhile and reports the visibility of the commits it overlapped. The reader's view is checked for missing, duplicate and reordered events. |
| `sync-replica` | Append latency and sequencer lag with a synchronous standby (`synchronous_standby_names`, `synchronized_standby_slots`, a failover slot) against the same run with it asynchronous. Needs a primary whose standby streams as `pges_standby` through the slot `pges_standby`; it toggles the mode with `ALTER SYSTEM`, over `--rounds` that alternate the order. `--standby-host` records where the standby runs. |
| `failover` | The delivery gap while a lease changes hands, with writers appending at `--rate`: two sequencers, or two instances of one subscription (sharded or not, `run_pg` or `run`), the holder stopped cleanly or crashed. Takeover time, the new leader's first logged position, commit-to-delivery lag, and missing and duplicate deliveries. |
| `scale` | Appends, loads, catch-up, the sequencer and retention in a large, lasting database ([Scale](#scale)). |
| `command` | `Store::handle` against a plain append at each `--concurrency`: distinct streams, one hot stream (attempts per command, conflicts), and snapshots every 100 events. Throughput and p50/p99/p99.9 latency. |
| `run-pg` | A `run_pg` projection upserting a row per event: events/s draining `--events` at each of `--batch-sizes` (sharded too with `--shards`), then append-to-commit lag at `--rate`. |
| `retention-load` | `Admin::apply_retention` dropping old leaves while writers, `load`s and a subscription run: each run's time, and append, load and lag p50/p99/max against a phase without retention. |
| `server` | Not a measurement: starts or stops [a durable server](#a-durable-server) to benchmark. |
| `report` | Not a measurement: writes the results of [a published run](#published-run) as `docs/benchmarks.md`. |
| `cpu-class` | Not a measurement: prints the CPU's vendor and microarchitecture, as the results name it. |

Notes on method:

- `append` runs `ANALYZE` after its prefill, as autovacuum would. `--statistics autovacuum` skips it, so the
  appends start with the plans the prefill cached.
- `append` runs a `CHECKPOINT` first, unless `--checkpoint skip`.
- `append`, `outbox-notify`, `load`, `command`, `run-pg`'s lag run, `retention-load` and `gap-free` run
  unmeasured for `--warmup` first, so connections are open and statements prepared.
- The sequencer's writers are an open loop. A call's latency counts from when it was due, so a stall shows in
  the calls it delayed. Each append's position is read back from the log by commit id, so the lag is exact
  per event.
- `gap-free`'s table arms append with one statement per transaction, the cheapest form of each design.
  Their readers read again `--poll-interval` after a read that was not full, or sooner on a NOTIFY.
- `gap-free` without `--rate` is a closed loop: each arm runs at its own maximum, which gives throughput.
  Compare latencies from `--rate` runs (`bench/run.sh`'s `gap-free-paced` and `gap-free-long` steps), where
  every arm carries the same load and a stall delays the appends due behind it. `gap-free-paced` adds a
  `capacity` rate, 70% of the slowest correct reader arm's closed-loop maximum in the run's `gap-free`
  step, and an `overload` rate. A row is `sustained` only if it appended at least 99% of its target and its
  reader caught up within a second; the page marks the latencies of any other row as not steady-state.
- `gap-free` runs each case `--repeats` times, rotating the arm order, after a CHECKPOINT and `--settle`;
  each record is the median. `server_cpu_cores` is the PostgreSQL process tree's, read from `/proc`; it is
  null when the server is elsewhere or in a container.
- `gap-free`'s sequencer arm wakes its reader through the in-process watch, in the sequencer's own process.
  A subscriber in another process pays for a NOTIFY or gRPC wake-up, as `wake` shows.
- The watermark arm's horizon is server-wide: any open transaction holds it back, which `gap-free-long`
  measures. That step runs the sequencer with the logical source only.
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

- `--replica async` or `--replica sync` adds a streaming hot standby, `pges_standby`, on the physical slot
  `pges_standby`. It synchronises failover slots; `sync-replica` runs against either.
- `pges-bench server settings` lists the settings, with `fsync`, `synchronous_commit` and
  `full_page_writes` on, as in production.
- `--set name=value` overrides a setting or adds one. Add `--set wal_keep_size=64GB` to read the WAL of a run
  longer than a checkpoint with `pg_walinspect`.

The container shares the machine with the benchmark client, so its numbers describe that machine. Its WAL
flush latency bounds a single writer's commits per second.

Numbers are a baseline for one machine and one configuration, to compare changes against. They are not
targets. `tests/smoke.rs` runs each command for about a second under `cargo test`, so the benchmarks keep
compiling and working.

## Published run

`bench/run.sh` produces the numbers in [docs/benchmarks.md](../docs/benchmarks.md). Run it as root on a
dedicated, freshly installed Ubuntu 24.04 machine, from a checkout of the commit to measure:

```sh
git clone https://github.com/binkynz/pges && cd pges && git checkout <commit>
bench/run.sh            # everything; bench/run.sh --help lists the options
```

It installs PostgreSQL 18 from the PGDG repository, build tools and the Rust toolchain CI pins. It builds
`pges-bench --release` and configures the main cluster with `pges-bench server settings`, sized for the
machine's memory. The settings go to `/etc/postgresql/18/main/conf.d/pges-bench.conf`. The benchmarks
connect as the `postgres` user over the Unix socket.

For `sync-replica`, a second cluster on the same machine is the synchronous standby; it is removed
afterwards. Each command's JSON lines, exact command and log go to `bench/results/<commit>/`.
`machine.txt` and `machine.json` describe the machine and the server. They name the CPU by vendor and
microarchitecture (`pges-bench cpu-class`), never by model, because a provider's custom parts name it.
Last, `pges-bench report` writes `docs/benchmarks.md`.

- A step whose results exist is skipped, so after a failure run it again. `--force` reruns everything.
- `--quick` is a dry run at tiny sizes into `bench/results/<commit>-quick/`; it leaves `docs/` alone.
- `PGES_BENCH_COMMANDS` picks the steps, `PGES_BENCH_SCALE_STREAMS` sizes `scale fill` (100M by default),
  and `PGES_BENCH_ARGS_<STEP>` replaces a step's options.
- `PGES_BENCH_URL` benchmarks an existing server instead, without installing or configuring anything.

What it does not do: tune the kernel or the file system, put WAL on a disk of its own, or run the standby
on another machine. `scale` keeps its database `pges_scale`; drop it when done.

Commit the run's `bench/results/<commit>/` (its `.jsonl`, `.cmd` and `machine.*` files; logs are ignored)
with the regenerated `docs/benchmarks.md`, so every number on the page can be traced to its raw result.

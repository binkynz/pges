# Benchmarks

Results are pending: no run is published. `bench/run.sh` produces them on a dedicated machine, and `pges-bench report` writes this page from them ([Published run](../bench/README.md#published-run)).

Each section will give the exact command, the commit, the machine, the PostgreSQL version and settings, and whether a standby was synchronous. Its table will give each case's throughput, its p50, p99 and max latency, and results such as takeover times and missing events.

## What these numbers do not show

- Variance. Each scenario ran once, on one machine. Another run, or another machine of the same type, gives other numbers.
- A network. The benchmark client runs on the database's machine and connects over the Unix socket, so it adds no network round trip and competes with the server for CPU.
- A remote standby. Unless a section says otherwise, the `sync-replica` standby runs on the same machine. Its synchronous commits wait for a local flush, not a network round trip, and it competes for CPU and disk.
- Months of use. The runs last seconds to minutes. Bloat, autovacuum on large tables, months of partitions, backups and WAL archiving are absent, except for what `scale fill` generates.
- A live history. `scale fill` writes rows in bulk, not through appends, so its tables have no dead tuples or HOT chains.
- Real data. Events are synthetic, of fixed sizes, spread uniformly over random streams. Real workloads have hot streams, skew and larger payloads.
- Host or database failures. `failover` stops a task inside one process while PostgreSQL stays up. It shows neither a lost host, a network partition, nor a promoted standby.
- Delivery to remote subscribers, except in `wake`. The sequencer lag ends at the in-process watch.
- TLS, a connection pooler, or other work on the server.

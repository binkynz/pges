# Operations

How to deploy and run pges. Terms such as store, category, leaf and horizon are defined in the
[glossary](concepts.md#glossary). The Rust API is documented on [docs.rs](https://docs.rs/pges).

## Deploy checklist

1. Give pges a database of its own. Run `REVOKE CONNECT ON DATABASE <db> FROM PUBLIC`, and grant `CONNECT`
   to the pges roles only ([Trust boundary](#trust-boundary)).
2. Create the roles: owner, writer, sequencer and subscriber ([Roles and grants](#roles-and-grants)).
3. Apply the [PostgreSQL settings](#postgresql-settings) and the [role settings](#role-settings). Restart
   the server if a setting needs it.
4. As the owner, create each store with `migrate::run`, or with `Store::open` and
   `AutoMigrate::CreateOrMigrate`. Both also create the shared schema `pges`. Later releases migrate with
   `pges-sequencer migrate` ([Upgrading](#upgrading)).
5. Grant the store privileges ([Grants](#grants)). Do it before the first category is registered.
6. With the logical source, run `pges-sequencer bootstrap`. It creates the publication and the replication
   slot. Run it before any writer starts, so the slot exists before the first append.
7. Start two or more sequencers ([The sequencer binary](#the-sequencer-binary)). One leads; the others
   stand by.
8. Start the writers, then the subscribers.
9. Schedule the [jobs](#scheduled-jobs): `Admin::maintain`, `apply_retention`, `prune_log` and
   `freeze_closed_partitions`.
10. Set up the [alerts](#what-to-monitor).

A sequencer that starts after writers have appended, with no slot yet, halts with `CommitsBeforeSlot`.
So does a `bootstrap` run at that point. [Resequence](#slot-lost) to recover.

## PostgreSQL settings

| Setting | Value | Why |
|---|---|---|
| `wal_level` | `logical` | The default logical source decodes the WAL. The outbox source does not need it. |
| `max_replication_slots`, `max_wal_senders` | Room for one more of each per pges database | The logical source holds one slot and one replication connection. |
| `max_slot_wal_keep_size` | Below the free WAL disk | A stuck slot cannot fill the disk. When it fires, the slot is invalidated and the sequencer halts. |
| `idle_replication_slot_timeout` | Well above the longest expected sequencer outage | An abandoned slot is invalidated instead of holding WAL forever. |
| `synchronous_standby_names` | The standby you would promote. Never `*`, never the sequencer's `application_name`. | See [Synchronous replication](#synchronous-replication). |
| `synchronized_standby_slots` | The physical slot of that standby | Decoding then sends a commit only once that standby has flushed it. |
| `sync_replication_slots` (on the standby) | `on`, with `hot_standby_feedback = on`, `primary_slot_name`, and `dbname` in `primary_conninfo` | The standby keeps a copy of a failover slot, so the slot survives promotion. |
| `logical_decoding_work_mem` | Set it explicitly, for example 256MB to 1GB | The sequencer receives whole transactions; larger ones spill to disk. |
| `wal_compression` | `lz4` or `zstd` | PG18 enables data checksums by default, so hint-bit writes log full-page images. |
| `max_wal_size` | Sized from the expected WAL rate | Otherwise WAL volume, not `checkpoint_timeout`, triggers checkpoints. |
| `max_locks_per_transaction` | Above the default when categories have many live leaves | In PG18 it also sets the fast-path lock slots per backend. |
| `hot_standby_feedback` (read replicas) | `on`, with a `statement_timeout` on catch-up readers | A long snapshot on a replica holds back pruning on the primary. |

### Role settings

Set these with `ALTER ROLE … SET`, optionally `IN DATABASE`, or with `ALTER DATABASE … SET`.

| Role | Setting | Value | Why |
|---|---|---|---|
| writer | `transaction_timeout` | Not 0, at most the store's `max_txn_age` | Retention and `resequence` refuse to run otherwise. |
| writer | `idle_in_transaction_session_timeout` | At most `max_txn_age` | An idle open transaction pins the slot's WAL. |
| writer | `plan_cache_mode` | Not `force_generic_plan` | A generic plan through `streams` locks every partition. |

[`limit::check_writer_roles`](https://docs.rs/pges-postgres/latest/pges_postgres/limit/fn.check_writer_roles.html)
reads `transaction_timeout` the way retention and `resequence` do. It does not see a value set only in
`postgresql.conf` or by a session's `SET`.

On the client, give each writer pool a sqlx `statement_cache_capacity` that fits the store's statements
([Sizing](#statement-cache)).

### Synchronous replication

The sequencer's replication connection must not be a synchronous standby. So its `application_name` must
not match any name in `synchronous_standby_names`, and that setting must not be `*`. The default
`application_name` is `pges`; set another with `?application_name=` in the replication URL.

If it matched, commits would wait for the sequencer to confirm them. The sequencer confirms a commit only
after it has stored a token past it, so sequencing and writes would stall together.

With a synchronous standby, one writer stuck waiting for it holds back sequencing. The sequencer hands out
a transaction only once it is visible on the primary, and keeps WAL order. Every commit after the stuck one
waits too. The sequencer logs a warning every 10 seconds while it waits. The wait ends when the writer's
does.

Promote only a standby listed in both `synchronous_standby_names` and `synchronized_standby_slots`. With a
quorum such as `ANY k`, promote one of the standbys that confirmed. Promoting an asynchronous standby can
halt the sequencer with `SlotLost::Ahead` ([Standby promoted](#standby-promoted)).

## Roles and grants

Role names are up to you. pges needs four roles:

- **owner**: owns the schema `pges`, the store schemas and the publication `pges`. It runs migrations and
  every `Admin` operation.
- **writer**: appends, reads streams, saves snapshots and deletes streams.
- **sequencer**: sequences the log. With the logical source it needs the `REPLICATION` attribute and a
  `pg_hba.conf` entry for the database.
- **subscriber**: runs subscriptions and backfills.

The migrations grant nothing. The grants below are what `crates/pges-subscribe/tests/roles.rs` runs with,
for a store named `es`.

### Trust boundary

Every role that can connect is trusted for availability, not for data. Such a role can take pges's advisory
lock keys and hold them. Then `Admin` operations, or the first shared migration, fail with `LockTimeout`.
The error names the holder's pid and role. No wait is unbounded, and no data goes wrong.

The reserved keys are `hashtext('pges.migrate')`, held only before `pges.scopes` exists, and
`hashtext('pges.maintain.' || <store>)` per store. The migration lock proper is a row of `pges.scopes`, which
needs `UPDATE` on that table to take. Keep untrusted roles out of the database
([decision 0017](decisions/0017-trust-boundary-and-bounded-lock-waits.md)).

### Owner

The owner runs `pges-sequencer migrate`, `migrate::run_shared` and `migrate::run_all`. These refuse with
`MigrateError::SharedSchemaNotOwned` unless `current_user` owns the schema `pges`. A login role that inherits
from a NOLOGIN owner runs `SET ROLE <owner>` first. Being a superuser is not enough.

Creating a store for the logical source adds its `commits` to the publication `pges`. That needs the
privileges of the publication's owner, which is the role that first migrated the database. Without them,
store creation fails with SQLSTATE `42501`.

A store creator that does not own `pges` creates stores with `migrate::run_store` after the owner ran
`run_shared`. It needs `UPDATE` on `pges.scopes`.

### Grants

```sql
-- Every role
GRANT USAGE ON SCHEMA pges, es TO writer, subscriber, sequencer;

-- Reads, including category partitions created later
ALTER DEFAULT PRIVILEGES FOR ROLE owner IN SCHEMA es GRANT SELECT ON TABLES TO writer, subscriber;
GRANT SELECT ON ALL TABLES IN SCHEMA es TO writer, subscriber;
GRANT SELECT ON pges.stores, pges.scopes, pges.migrations TO writer, subscriber;

-- Writer
GRANT INSERT, UPDATE ON es.streams TO writer;
GRANT INSERT ON es.commits, es.event_types TO writer;
GRANT INSERT, UPDATE ON es.snapshots TO writer;
GRANT DELETE ON es.commits, es.snapshots TO writer;
GRANT INSERT ON es.deleted_commits TO writer;
GRANT EXECUTE ON FUNCTION pges.check_commit_id(uuid, interval) TO writer;

-- Subscriber
GRANT SELECT, INSERT, UPDATE ON es.subscriptions, es.backfills TO subscriber;
GRANT SELECT, INSERT, UPDATE, DELETE ON es.subscription_members TO subscriber;

-- Sequencer
GRANT SELECT ON pges.sequencer, pges.scopes, pges.stores, es.categories, es.log TO sequencer;
GRANT INSERT ON es.log TO sequencer;
GRANT UPDATE (last_position) ON es.categories, pges.stores TO sequencer;
GRANT UPDATE (fence, lease_until, leader, halted, source, source_token) ON pges.sequencer TO sequencer;

-- Logical source
GRANT SELECT ON es.commits TO sequencer;

-- Outbox source, instead
GRANT INSERT ON es.pending TO writer;
GRANT SELECT, DELETE ON es.pending TO sequencer;
```

Notes on these grants:

- Stream and subscription reads name each category's partition directly. PostgreSQL checks the table a
  statement names, so the default privileges must cover partitions that `register_category` creates later.
- A writer whose `streams` grants do not reach every partition still works. Its appends go through
  `streams` instead of naming the partition.
- The sequencer gets column-level `UPDATE` only. A table-level grant would let it change a store's limits or
  a category's retention.
- `pges-sequencer resequence` also needs `UPDATE (resequenced_from, resequenced_through)` on each store's
  `categories`.
- If every sequencer instance runs as the same role, ending a previous leader's walsender needs nothing
  more. Otherwise grant `pg_signal_backend`.
- If the publication is missing, the logical source creates it. That needs `CREATE` on the database and
  membership in the owner's role. Give it back afterwards with `ALTER PUBLICATION pges OWNER TO owner`.
- A subscriber reading from a replica needs `SELECT` on the store tables there, and nothing else.

## Writer limits

Each store has two writer limits: `max_clock_skew` and `max_txn_age`. They default to 5 s and 1 h. Writers
use the store's values. A writer may set a smaller skew, never a larger one. Raise the limits with
`Admin::set_writer_limits` before you lengthen `transaction_timeout`. Limits cannot be lowered, so raise
them only when you must.

Retention and `resequence` compute their safety margins from these limits
([decision 0015](decisions/0015-retention-horizon-and-writer-limits.md)). A writer transaction open longer
than `max_txn_age` can be missed or sequenced twice by `resequence`.

## The sequencer binary

Build it from the `pges-sequencer` crate with the `bin` feature:

```sh
cargo install pges-sequencer --features bin,watch-notify
```

Add `watch-grpc` for the gRPC watch server, and `watch-grpc-tls` to serve it over TLS. `bin` does not turn
on `watch-notify`. Without the default `source-logical` feature, only the outbox source is built.

Run one sequencer per host, two or more per database. A lease elects the leader. Every option can also be
set through the environment variable `pges-sequencer --help` names.

### Subcommands

| Command | What it does | Exit status |
|---|---|---|
| `pges-sequencer` | Runs the sequencer until SIGINT or SIGTERM. | 0 after a clean shutdown; 1 on an error |
| `pges-sequencer migrate` | Migrates the shared schema and every store, then prints one line per scope. Run it as the owner. | 0 when every scope is current or ahead; 1 otherwise |
| `pges-sequencer migrate --status` | Only prints the report. | As above |
| `pges-sequencer bootstrap` | Creates the publication and the slot if they are missing. | 0 or 1 |
| `pges-sequencer resequence` | Recovers a halted database ([Slot lost](#slot-lost)). | 0 when it recovered; 1 when it refused or failed |

`bootstrap` and `resequence` exist only with `source-logical`. The `migrate` report lists each scope's
schema version, `min_compatible`, this release's newest migration, its state and its pending migrations.

### Options

| Option | Variable | Default |
|---|---|---|
| `--database-url` | `PGES_DATABASE_URL` | Required |
| `--source logical\|outbox` | `PGES_SOURCE` | `logical` when built with `source-logical` |
| `--replication-url` | `PGES_REPLICATION_URL` | The database URL |
| `--slot` | `PGES_SLOT` | `pges_<oid of the database>` |
| `--failover`, `--no-failover` | `PGES_FAILOVER=on\|off` | An existing slot keeps its setting; a new one has no `FAILOVER` |
| `--leader` | `PGES_LEADER` | None. The address shown in `pges.sequencer.leader`. |
| `--batch-size` | `PGES_BATCH_SIZE` | 1000 |
| `--lease-ttl` | `PGES_LEASE_TTL` | `10s` |
| `--renew-interval` | `PGES_RENEW_INTERVAL` | Half the lease |
| `--acquire-interval` | `PGES_ACQUIRE_INTERVAL` | `1s` |
| `--token-interval` | `PGES_TOKEN_INTERVAL` | `1s`; `0s` stores the token with every batch |
| `--retry-interval` | `PGES_RETRY_INTERVAL` | `1s` |
| `--recheck-interval` (outbox) | `PGES_RECHECK_INTERVAL` | `1s` |
| `--notify on\|off` | `PGES_NOTIFY` | `on`, with `watch-notify` |
| `--grpc-listen` | `PGES_GRPC_LISTEN` | None: no gRPC server |
| `--grpc-max-streams` | `PGES_GRPC_MAX_STREAMS` | 10000 |
| `--grpc-tls-cert`, `--grpc-tls-key` | `PGES_GRPC_TLS_CERT`, `PGES_GRPC_TLS_KEY` | None: plain HTTP/2 |
| `--grpc-tls-client-ca` | `PGES_GRPC_TLS_CLIENT_CA` | None: no client certificate required |
| `--max-connections` | `PGES_MAX_CONNECTIONS` | 4; at least 2 |
| `migrate --lock-wait` | `PGES_LOCK_WAIT` | `60s` |
| `resequence --writer-role` | `PGES_WRITER_ROLES`, comma-separated | Required |

Rules for the options:

- Durations take a whole number and a unit: `250ms`, `10s`, `1m` or `2h`. Each is at most 30 days.
- `--renew-interval` must be shorter than `--lease-ttl`.
- The slot, replication URL and failover options belong to the logical source. `--recheck-interval`
  belongs to the outbox source. Passing the other source's option exits 2.
- A shared environment file must not set the other source's variables. A non-empty `PGES_FAILOVER` counts.
- `--failover` and `--no-failover` override `PGES_FAILOVER`. A run applies them only to a slot it creates.
  `bootstrap` also changes an existing slot, which fails while a sequencer streams from it.
- `--grpc-listen` takes a socket address or a host name and port. A host name is served on every address
  it resolves to.
- The TLS files are read and checked before anything connects.

### Exit status and signals

| Status | Meaning |
|---|---|
| 0 | Stopped cleanly: the batch finished, the token was stored and the lease released. |
| 1 | The run stopped on an error, or the gRPC server failed. The error is logged once. |
| 2 | An invalid option. Nothing connected. |
| 101 | A panic. The lease stays until it expires; then a standby takes over. |
| 130, 143 | A second SIGINT or SIGTERM during shutdown. The process exits without releasing the lease. |

Send a second signal only when a clean shutdown hangs, for example while the database is unreachable.

Logs go to stderr. `RUST_LOG` filters them; the default is `info`. Every status change is logged:
standing by, leading, recovering and run ended.

## Scheduled jobs

Run these as the owner, through [`Admin`](https://docs.rs/pges-postgres/latest/pges_postgres/admin/struct.Admin.html).
Each takes the store's maintenance lock, so jobs of one store never overlap.

| Job | How often | What it refuses or skips |
|---|---|---|
| `maintain` | Hourly | Nothing; it is idempotent. Fails with `NameTaken` if another relation has a partition's name. |
| `apply_retention` | Daily, or per bucket | The whole run while the sequencer is halted, or while a writer role's `transaction_timeout` is unset or above `max_txn_age`. Per leaf: see below. |
| `prune_log` | After `apply_retention`, per short-lived category | Keeps log rows whose commit still exists, and rows above the stored high-water mark. |
| `freeze_closed_partitions` | Daily, off-peak | Skips partitions that are all frozen. Reports a partition another vacuum holds as `busy`. |

`maintain` creates time leaves three buckets ahead and the next log partition when the newest one is half
used. If it stops running, appends fail with `AppendError::NoPartition` once the leaves run out.

`apply_retention` drops a leaf once its policy stops keeping it, it is fully sequenced, and no append can
reach it. It refuses a leaf with a `RefusalReason`:

- `NotSequenced`: some commits are not sequenced yet. It is tried again on the next run.
- `MissingSnapshots`: snapshot-and-truncate streams lack a recent snapshot.
- `LiveStreams`: a `Window` category has streams with recent commits. Use `SnapshotAndTruncate` there.
- `Busy`: a row lock stayed held for over a second, for example by a long unit of work.
- `UnsupportedPolicy`: the category's policy is not supported by this release.

A refused leaf stops that category for the run; other categories go on.

`freeze_closed_partitions` reads each partition autovacuum missed and writes about half its size in WAL.
Give it its own off-peak schedule.

Every job fails with a `LockTimeout` variant when another session holds the maintenance lock past the lock
wait, 60 s by default. Give a scheduled `maintain` a wait longer than the longest job it may overlap, with
`Admin::with_lock_wait`. See [A lock held by another session](#a-lock-held-by-another-session).

## What to monitor

### Sequencer

- **Status.** Alert on `Halted` and `Abandoned`, on exit status 1 or 101, and on `Recovering` that lasts
  more than a few minutes. In-process users read it from `Sequencer::watch`; the binary logs it.
- **Halt flag.** Alert when `halted` is set:

  ```sql
  SELECT halted, leader, lease_until FROM pges.sequencer;
  ```

- **Leader.** Alert when `lease_until` stays in the past: no sequencer leads.

### Replication slot

```sql
SELECT slot_name, wal_status, safe_wal_size, invalidation_reason,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS behind_bytes
FROM pg_replication_slots
WHERE slot_name LIKE 'pges%';
```

Alert when:

- `behind_bytes` passes a fraction of `max_slot_wal_keep_size`;
- `wal_status` is `extended` or `unreserved`, or `safe_wal_size` is low;
- `invalidation_reason` is set. The sequencer halts; follow [Slot lost](#slot-lost).

### Subscriptions

Alert on a subscription that stays in `State::Recovering`, and on `Status::lag()` that keeps growing.

A subscription behind a category's horizon fails with `CursorBeforeHorizon`. Keep every subscription's lag
well below the shortest retention `keep` of the categories it reads. This query lists subscriptions
retention has already passed:

```sql
SELECT s.name, s.shard, s.position, c.name AS category, c.horizon_position
FROM es.subscriptions s
JOIN es.categories c
  ON c.category_id = ANY (s.category_ids) OR cardinality(s.category_ids) = 0
WHERE s.shard < s.shards
  AND s.position < c.horizon_position
  AND c.horizon_position > s.skip_through;
```

### Partitions

- **Headroom.** Call `Admin::partition_headroom`. Alert when `CategoryHeadroom::below_one_bucket` holds,
  or when `LogHeadroom::remaining` falls below `LOG_PARTITION_POSITIONS / 4`. Either means `maintain` has
  stopped.
- **Freezing.** Call `Admin::partition_ages`. Alert well before `autovacuum_freeze_max_age` on a closed
  partition that is not all frozen. Anti-wraparound vacuum would then read and rewrite it.

Both read the catalog only and take no lock.

### Transactions

Alert on transactions older than `max_txn_age`:

```sql
SELECT pid, usename, now() - xact_start AS age
FROM pg_stat_activity
WHERE xact_start < now() - interval '1 hour';  -- the store's max_txn_age
```

A long transaction pins the slot's WAL and holds back vacuum. A writer transaction past `max_txn_age`
breaks the margins retention and `resequence` rely on.

### Jobs

Alert when a scheduled job fails, and on any `LockTimeout`.

## Runbooks

### Sequencer halted

The binary exits 1 and logs the error. Act on the error:

| Error | Action |
|---|---|
| `RunError::Halted`, or `SourceError::Halt` with a `SlotLost` | [Slot lost](#slot-lost) |
| `RunError::SchemaBehind` | Run the new release's `pges-sequencer migrate`, then start the sequencers. |
| `RunError::CrateTooOld` | Deploy a release the database supports ([Upgrading](#upgrading)). |
| `RunError::SourceMismatch` | Start the sequencer with the source that wrote the token (`--source`). |
| `Corrupt`, `UnknownStore`, `InvalidStoreName`, `PositionOverflow` | Investigate the named store before you restart. |

Retention refuses to run while `pges.sequencer.halted` is set.

### Slot lost

A slot lost to `max_slot_wal_keep_size`, `idle_replication_slot_timeout` or a drop halts the sequencer. So
does a slot created after the first commits. Every sequencer then refuses to start.

1. Make sure every sequencer is stopped.
2. Run `resequence` with every writer role:

   ```sh
   pges-sequencer resequence --database-url "$URL" --writer-role app_writer
   ```

3. Start the sequencers. They resume from the new slot.

`resequence` replaces the slot, sequences the commits the old slot never delivered, and clears the halt.
It refuses with `NotHalted`, `LeaseHeld` or `SlotInUse` while a sequencer still runs. It refuses with
`WriterRole` unless every writer role caps `transaction_timeout` at `max_txn_age`. If it fails, run it again;
it is safe to repeat.

Recovered commits are positioned in commit id order, so only order within a stream is kept
([decision 0007](decisions/0007-halt-on-slot-loss.md)).

### Standby promoted

Promoting a standby that had the failover slot but not the sequencer's last transactions halts with
`SlotLost::Ahead`. Run `resequence` against the new primary, as in [Slot lost](#slot-lost).

The old primary handed out positions the new one does not have. After `resequence`, those positions belong
to other commits. Rebuild every read model fed from positions above the promoted log's newest row, as after
any restore.

A synchronous standby set up as in [Synchronous replication](#synchronous-replication) avoids this halt.

### Subscription stopped with CursorBeforeHorizon

Retention dropped events the subscription had not read. Its read model cannot catch up.

1. Create a new subscription under a new name, such as `jobs-board.v4`, with `Start::Retained`. It reads
   every event retention kept.
2. Seed the state the dropped events built from snapshots or another projection.
3. Switch readers to the new read model, then stop the old subscription.

To prevent it, alert on lag as in [Subscriptions](#subscriptions).

### A lock held by another session

A `LockTimeout` names the lock and the holder's pid and role.

1. Look the pid up in `pg_stat_activity`.
2. If it is a migration or `Admin` job, let it finish, then run your operation again.
3. Otherwise end it with `SELECT pg_terminate_backend(<pid>)`.

The holder is unknown when a session took the migration lock in a savepoint it has since released. The lock
lasts until that session's transaction ends.

## Sizing

### Stream partitions

`StoreDefinition::stream_partitions` is fixed when the store is created. Keep the default 64 up to about 1B
streams. More partitions make `append_many` batches lock more partitions. Creating thousands of partitions
needs a larger `max_locks_per_transaction`.

### Statement cache

A single append names its stream's partition only while the statements fit each connection's sqlx
`statement_cache_capacity`. That needs at least `stream_partitions + 36` entries per store on the pool. The
sqlx default of 100 fits 64 partitions. Each partition statement holds about 130 KB of plan cache per
connection.

When they do not fit, `Store::open` falls back to `AppendRouting::Streams`. Set that yourself to save the
memory.

### Leaves and buckets

Aim for at most 100 to 200 live leaves per category. Prefer `Bucket::Month` for categories with retention.
A leaf's retention cost grows with the number of streams in it, and the probes run one at a time. Time
`apply_retention` on a store of real size before you rely on its schedule.

Raise `max_locks_per_transaction` when categories carry many live leaves.

### One store or several

Categories in one store share its log, its positions and its partitions. Commits are already split per
category, so most growth stays per category. Three things do not:

- **Log partitions.** A log partition is dropped only when every category in it is past retention. A
  category that keeps its commits pins every log partition, so a short-lived category in the same store
  never frees its log rows. `prune_log` deletes them early.
- **Horizons.** A store-wide subscription stops at the highest horizon of any category. One category with
  short retention can stop it.
- **Locks and planning.** A category read and `maintain` work over the store's partitions. Many categories
  with many live leaves raise both.

A separate store fixes all three. It has its own tables, log, positions and retention. What it gives up is
one order across the stores: a subscription follows one store. Appends to two stores in the same database
can still commit together: wrap the same transaction once per store with `UnitOfWork::wrap`.

A separate store does not isolate throughput. One sequencer orders every store in a database, through one
replication slot, so a burst of writes in one store delays positions in the others. Put a high-volume store
in a database of its own when that matters; it then has its own slot and sequencer.

Split by default along bounded contexts. Also split off short-lived, high-volume categories, and categories
whose retention differs a lot from the rest.

### Connection pools

| Process | Pool |
|---|---|
| Sequencer | One for the leader, plus what the source uses, plus one for `NOTIFY` with `watch-notify`. The binary defaults to 4. |
| `resequence`, `bootstrap` | 3 and 2. The replication connection is extra. |
| Subscription | 1 for `run_pg` or `run`, 1 more for a `NotifyWaker` on the store's pool, and 1 more per shard a sharded instance may hold. Below the first two, it fails at start with `PoolTooSmall`. |
| Backfill | 1 per lane. A smaller pool fails with `PoolTooSmall`. |

A shared pool needs room for all its users together.

### gRPC watch streams

Each running instance of a subscription with a gRPC waker holds one watch stream. Set `--grpc-max-streams`
above the total. A stream past the limit is refused with `RESOURCE_EXHAUSTED`, and the
waker retries.

### Throughput

- The logical source decodes every WAL record of the database, payloads included. Its limit is the
  database's WAL rate, not commits per second.
- Keep high-volume read models in a separate database, so their WAL does not compete with decoding.
- Outbox appends commit one at a time, because each takes a server-wide lock for its `NOTIFY`. At high write
  rates use the logical source.

## Upgrading

### Versioning

[Stability](../README.md#stability) covers crate versions.

The database is versioned per scope: the shared schema `pges`, each store, and each store's outbox scope
`<store>.outbox`. `pges.scopes` records each scope's `schema_version` and `min_compatible`.

- Migrations are embedded in the crate and checksummed. An edited migration fails with `ChecksumMismatch`.
- Migrations expand, then contract. Release N leaves the schema usable by N-1. A later release raises
  `min_compatible`, and older releases stop working.
- Migration 0001 is frozen. Later schema changes are new migrations
  ([decision 0014](decisions/0014-frozen-migrations-expand-contract.md)).

Payloads, event versions and the watch protocol have their own rules. See
[`frame::Format`](https://docs.rs/pges-core/latest/pges_core/frame/enum.Format.html),
[`Event`](https://docs.rs/pges-core/latest/pges_core/event/trait.Event.html) and
[`pges-watch-proto`](https://docs.rs/pges-watch-proto). Switch `StoreConfig::write_format` only after every
reader supports the new format.

### Rolling upgrade

1. Upgrade one release at a time.
2. As the owner, run the new release's `pges-sequencer migrate`, or `migrate::run_all`. A store created by
   another role fails with SQLSTATE `42501`; migrate it with `migrate::run_store` as its owner first.
3. Check that `pges-sequencer migrate --status` exits 0.
4. Roll out the new release's processes.
5. Finish rolling out a release before a later one that contracts runs its migrations.

What each process does when the schema and the release disagree:

- `Store::open` fails with `OpenError::SchemaBehind` while a scope is behind. It fails with
  `OpenError::CrateTooOld` when the database has retired the release.
- A running sequencer or subscription checks at every lease renewal and attempt to take the lease. It
  releases its lease and stops with `RunError::CrateTooOld` or `SubscribeError::CrateTooOld`. The
  `SchemaBehind` variants work the same way.
- A refused standby does not take the lease and does not retry. Only a supported release takes over.
- Appends, reads and backfills hold no lease, so they are not checked after `Store::open`.

The sequencer checks every store, so one store not yet migrated stops it.

### From 0.1

0.2.0 has no upgrade path from 0.1.x. A database created by 0.1.x fails with `ChecksumMismatch` for scope
`pges`. Recreate it with 0.2.0.

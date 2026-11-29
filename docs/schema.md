# pges — schema

This document covers the database layout: names, tables, column order, migrations, and how partitions are
created and dropped. The DDL lives in `crates/pges-postgres/migrations/`: `pges/` for the shared schema and
`store/` for each store, with the `opt_outbox.sql` option script. The statements the crates run live in SQL
files, and each file's header is that statement's reference ([Statements](#statements)). Terms such as store,
category, leaf and horizon are defined in the [glossary](concepts.md#glossary).

## Naming

| Thing | Rule | Example |
|---|---|---|
| Shared schema | `pges` | `pges.stores`, `pges.sequencer` |
| Store schema | the store's name, one per bounded context | `ops_es` |
| Tables | plural nouns, no prefix inside a store schema | `streams`, `commits`, `log` |
| Ids | `<thing>_id` | `stream_id`, `commit_id`, `category_id` |
| Stream versions | `version`, `last_version`, `floor_version` | |
| Store positions | `position`, `last_position`, `horizon_position`, `start_position` | |
| Ranges | plural of the thing, always virtual | `versions`, `positions` |
| Small enums | `int2` with a CHECK and a comment, not Postgres enums | `state`, `retention` |
| Category partitions | `commits_<category>` | `commits_jobs` |
| Time leaves | `commits_<category>__<yyyymm[dd]>` | `commits_jobs__202611` |
| Log partitions | `log_<first position / 10^8>`, at least 4 digits | `log_0042` |
| Hash partitions | `<table>_p<remainder>`, padded to 3 digits or to the digits of the highest remainder | `streams_p007`, `streams_p0007` |
| Indexes | `<table>_<purpose>` | `log_by_category` |
| Leaf indexes | `<leaf>_s` for the unique `(stream_id, last_version)` index | `commits_jobs__202611_s` |
| Category partition keys | `commits_<category>__pkey` | `commits_jobs__pkey` |
| Objects on `commits` itself | `commits__<name>` | |
| Attach constraints | `bound` | |
| Constraints over several columns | `<table>_<purpose>` | `categories_retain_for`, `scopes_window` |
| Replication slot | `pges_<oid of the database>`, unless `LogicalConfig::slot` names another | `pges_16384` |
| Publication | `pges`, in every database | |
| Store notifications | channel `pges_<store>` | `pges_ops_es` |
| Outbox wake-ups | channel `pges__outbox`, payload the store name | |

Small enums use `int2` because a Postgres enum needs DDL to extend.

Store and category names match `^[a-z][a-z0-9_]{0,39}$`. Every generated name then fits PostgreSQL's 63-byte
limit, which would otherwise truncate it silently. The longest is the `<leaf>_pkey` that PostgreSQL derives
for a leaf of a 40-character category: exactly 63 bytes. Store names also exclude `pges`, `public`,
`information_schema`, `pg_*` and the SQL keywords that cannot name a schema unquoted.
`crates/pges-postgres/src/ident.rs` builds every name and tests the longest case.

Category names also exclude `__`, which separates the category from the rest of every name built from it.
Tables and indexes share one namespace, so without the separator one category's partition could take another
category's leaf name. With it, every derived name has `__` right after the category, so it never collides
with a category partition `commits_<cat>`. For the same reason, anything created on `commits` itself is named
`commits__<name>`. `ident::tests` checks that names built from similar categories never collide.

Slot names are server-wide, so the slot name comes from the database's oid. It is computed at start and never
stored in a migration, because a database cloned from a template would inherit it. The channel `pges__outbox`
has two underscores, so it is never a store's `pges_<store>` channel.

`stream_partitions` is a `u16`, so the longest hash partition name is `snapshots_p65534`.

## Column order

Postgres stores each row as a 23-byte header, padded to 24, followed by the columns in declared order. Each
column is aligned to its type: `int8`, `timestamptz`, `interval` and `xid8` to 8 bytes, `int4` and longer
varlenas to 4, `int2` to 2, `uuid` and `bool` to 1. The rules:

1. NOT NULL fixed-width columns first, widest alignment first: 8-byte, then `uuid`, then `int4`, then
   `int2` and `bool`.
2. Nullable fixed-width columns next.
3. Variable-width columns (`text`, `bytea`, arrays) last.
4. Virtual generated columns are not stored, so they go at the end for readability.

This removes padding. Postgres can also cache the byte offset of every column up to the first nullable or
variable-width one, which speeds up decoding. The saving is a few bytes per row, which matters on billions of
rows. `crates/pges-postgres/tests/column_order.rs` checks every table against these rules.

| Table | Fixed part | Row size before variable columns |
|---|---|---|
| `commits` | `last_version` 8, `commit_id` 16, `stream_id` 16, `category_id` 4, `event_count` 2, `format` 2 | 24 + 48 = 72 bytes, then `payload` |
| `log` | `last_position` 8, `commit_id` 16, `category_id` 4, `event_count` 2 | 24 + 30, padded to 56 bytes |
| `streams` | `version` 8, `floor_version` 8, `stream_id` 16, `first_commit_id` 16, `last_commit_id` 16, `category_id` 4, `state` 2 | 24 + 70, padded to 96 bytes, then `stream_key` if set |

Add 4 bytes per row for the line pointer.

Event type ids are not a column: an `int4[]` would cost about 25 bytes of array header per row. The types
travel inside the payload frame, and subscribers filter after decoding.

## Tables

| Table | Written by | Shape | Holds |
|---|---|---|---|
| `pges.migrations` | migration runner | one row per applied migration per scope | checksum; `crate_version`, the pges-postgres release that applied it |
| `pges.scopes` | migration runner | one row per scope | `schema_version`, `min_compatible` |
| `pges.stores` | runner, sequencer, admin | one row per store | coarse store high-water mark, `outbox` flag, default retention for new categories, writer limits `max_clock_skew` and `max_txn_age` |
| `pges.sequencer` | sequencer, resequence | one row | lease, fence, `source`, `source_token`, `halted` |
| `categories` | admin, sequencer, resequence | one row per category | coarse category high-water mark, retention policy, horizon and start position, scan start, bucket, the range resequence wrote |
| `event_types` | crate, outside the caller's transaction | one row per type name | ids, cached by the client |
| `streams` | append path | one row per stream, HASH(`stream_id`) | version, first and last commit id, floor version, state, key |
| `commits` | append path | one row per append, LIST(`category_id`), then RANGE(`commit_id`) | the events, in one payload frame |
| `log` | sequencer | one row per commit, RANGE(`last_position`) | store order |
| `pending` | append path, sequencer | queue, outbox stores only | commits the sequencer has not drained |
| `deleted_commits` | `delete_stream`, retention | one row per deleted commit, key (`category_id`, `commit_id`) | lets reads tell a deleted commit from corruption |
| `snapshots` | append path (`snapshot_after`), `save_snapshot` | latest per stream, HASH(`stream_id`) | state, state version, `format` |
| `subscriptions` | subscribers | one row per shard; shard 0 for an unsharded subscription | cursor, lease, fence, definition, `skip_through` |
| `subscription_members` | sharded subscriptions | one row per running instance | liveness, for each instance's share of the shards |
| `backfills` | backfills | one row per lane | lane cursor, end, lane count, categories |

Notes:

- `stream_partitions` (`StoreDefinition::stream_partitions`, default 64) sets the number of hash partitions of
  `streams` and `snapshots`. It is fixed for the life of the store. [Sizing](operations.md#sizing) says how to
  choose it.
- `streams` and `snapshots` partitions are created with `fillfactor = 70` and
  `autovacuum_vacuum_scale_factor = 0.02`. `streams` partitions also get
  `autovacuum_vacuum_insert_scale_factor = 0.05`, as leaves and log partitions do.
- All stores of a database share one `outbox` value ([One source kind per
  database](#one-source-kind-per-database)).
- A `subscriptions` row with `shard >= shards` is retired.
- `snapshots.format` 1 means the state is encoded with `serde_json`.
- `halted` is cleared only by `pges-sequencer resequence` ([Sequencer
  halted](operations.md#sequencer-halted)).

## Migrations

The migrations are embedded in `pges-postgres` as `migrate::SHARED`, `migrate::STORE` and `migrate::OUTBOX`.
Each set belongs to a scope: `pges` for the shared schema, `<store>` for a store, and `<store>.outbox` for a
store's outbox option. The runner applies them through `migrate::run`, `run_shared`, `run_store`, `run_all`,
`pges-sequencer migrate`, or an auto-migrating `Store::open`. `migrate::status` reports each scope against the
embedded migrations and takes no lock. The runner's own statements are in `crates/pges-postgres/sql/migrate/`.
The `migrate` rustdoc covers the API and its errors.

### How the runner applies a migration

- Each migration runs in its own transaction, holding the migration lock, so concurrent runners apply it once.
- The migration lock is the `pges` row of `pges.scopes`, locked `FOR UPDATE SKIP LOCKED`. Only roles with
  `UPDATE` on `pges.scopes` can take it. Before that table exists, the advisory lock `hashtext('pges.migrate')`
  stands in for it.
- The runner tries the lock and never waits in the server. It sleeps between tries, for at most
  `MigrateConfig::lock_wait` in all (60 s by default). Then it fails with `MigrateError::LockTimeout`, naming
  the holder.
- A run that finds every migration applied takes no lock.
- Each migration's transaction sets `lock_timeout = '1s'` and `TimeZone = 'UTC'`. A statement that waits
  longer for a table lock fails, and the runner rolls back and retries the migration. It makes up to 8
  attempts, then fails with `MigrateError::Failed`.
- A migration of a store's scopes also holds the store's [maintenance lock](#maintenance-lock). Maintenance
  then never adds a leaf while a migration changes the store.
- Store migrations run with `SET LOCAL search_path` set to the store, then `pg_temp`, so their SQL uses
  unqualified names.
- After each migration the runner records it in `pges.migrations` with its checksum and `crate_version`. It
  then sets the scope's `schema_version` and `min_compatible` from the embedded migration.
- `migrate::run_all` runs the shared migrations, then each store's and its outbox scope's, stores in name
  order. It creates no store.

### Checks

- An applied migration is compared with the embedded text by its SHA-256 checksum. An edited one fails with
  `ChecksumMismatch`, naming the scope.
- A crate whose newest migration for a scope is below that scope's `min_compatible` fails with `CrateTooOld`.
- `run_shared` refuses a schema `pges` owned by a role other than `current_user`, with
  `SharedSchemaNotOwned`. A schema's owner could replace its tables, so pges migrates only a schema it owns.
  [Roles and grants](operations.md#roles-and-grants) says which role migrates.
- `run_store` alone does not check ownership. Before it changes anything, it checks that the shared scope
  matches the crate, as `Store::open` does.
- `Store::open`, lease renewals and lease acquires check each scope's version window again.
  [Upgrading](operations.md#upgrading) describes what a running process does when a check fails.

### Store creation

Store creation is one transaction. It runs `CREATE SCHEMA`, inserts the `pges.stores` row with the outbox
flag and the writer limits, then applies every store migration. With the outbox it also applies every outbox
migration, starting with `opt_outbox.sql`. A crash or a failed migration therefore leaves no store behind.

`opt_outbox.sql` is version 1 of the store's outbox scope `<store>.outbox`. It inserts its own `pges.scopes`
row, and the runner records it like any migration. A store created without the outbox never gets the scope.
Scopes of options this crate does not know are not compared.

### Functions

Every function the migrations create sets `search_path = pg_catalog, pg_temp` and names pges objects with
their schema: `pges.check_one_source_kind`, `pges.uuidv7_floor`, `pges.check_commit_id` and
`<store>.notify_pending`. A caller's `search_path`, or a function another role creates in `public`, then
cannot change what they call. None is `SECURITY DEFINER`, so each runs with its caller's privileges.

### Migration 0001 is frozen

From the 0.2.0 release on, the shared and store `0001_init.sql` and `opt_outbox.sql` are never edited again.
Every later schema change is a new migration (`0002_<name>.sql`, or the next outbox migration). An edit would
fail every existing database with `ChecksumMismatch`. `crates/pges-postgres/tests/released.rs` pins each
released checksum. A database created by 0.1.x fails with `ChecksumMismatch` for scope `pges` and must be
recreated.

Releases change the schema by expand and contract. A new migration keeps the previous release working. Its
`min_compatible` stays at or below the newest released version of its scope until a later release contracts.

### Writing a migration

- Columns need nothing more than `ALTER TABLE`. It reaches every attached leaf, and new leaves are created
  `LIKE commits`.
- A migration that alters `subscriptions` waits for every running `run_pg` batch. Each batch locks its
  subscription's row for the whole batch, which holds a `RowShareLock` on the table. Most `ALTER TABLE` forms
  need `AccessExclusiveLock`, and every new batch queues behind the waiting `ALTER`. Run such a migration
  while subscriptions are stopped. Backfills lock their lane's `backfills` row the same way.
- Migrations that need steps outside a transaction, such as `CREATE INDEX CONCURRENTLY` on `commits`, are not
  supported yet.
- Maintenance never revisits an existing leaf. A change to every leaf's shape must update existing leaves in
  the migration, and the templates in `crates/pges-postgres/sql/leaf/` in the same release.

### One source kind per database

A database holds stores of one kind: all with the outbox, or none. The trigger `pges.check_one_source_kind` on
`pges.stores` enforces it for every writer of the table, not only the runner. After an insert, or an update of
`outbox`, it locks the migration lock row and raises `PGE02` if another store has a different `outbox` value.
`PGE02` maps to `MigrateError::OutboxMismatch`, and nothing is created.

Because the trigger takes the migration lock, two READ COMMITTED transactions adding stores of different kinds
serialize, and the second sees the first's row. The sequencer's updates of `last_position` do not fire the
trigger.

### Outbox wake-ups

`opt_outbox.sql` adds a statement-level trigger on `pending`, `notify_pending`. After an insert that enqueued
at least one row, it runs `pg_catalog.pg_notify('pges__outbox', <store>)` to wake the outbox source. A
statement that enqueued nothing, such as a failed expected-version check, does not notify. NOTIFY makes outbox
commits serialize on a server-wide lock ([Sizing](operations.md#sizing)).

## Statements

Every statement is a file `crates/<crate>/sql/<group>/<name>.sql`. The file's header says what the statement
does, what its `$n` parameters are, and why it has that shape. Each crate lists its statements in a hidden
registry, `sql::statement::ALL`. Its `tests/statement.rs` checks every file against the registry, and every
query's Rust parameter and column types against PostgreSQL 18.

Statements use fully qualified names. A store's statements are rendered once per store, at `Store::open`.
Statements that name a leaf or a log partition are rendered when it is handled. Stream and category reads
target `<store>.commits_<cat>` directly, so their plans hold only that category's leaves.
[ADR 0002](decisions/0002-sql-files-and-typed-statements.md) records why statements live in files.

| Crate | Group | Statements for |
|---|---|---|
| pges-postgres | `append/` | single appends (`head`, `commit`, `commit_outbox`), `append_many` (`many_head`, `many_commit`), stream locks, partition routing, and classifying a failed append |
| pges-postgres | `category/` | registering a category, creating and attaching its partition, listing categories, changing the bucket |
| pges-postgres | `delete/` | `delete_stream`: mark the stream deleted, delete its commits and its snapshot |
| pges-postgres | `event_type/` | registering event types and loading their ids |
| pges-postgres | `freeze/` | `freeze_closed_partitions`: find closed partitions, read their frozen state, vacuum them |
| pges-postgres | `leaf/` | creating a time leaf: the list to create, the table, compression, its index, its bound, attach |
| pges-postgres | `limit/` | the store's writer limits and a writer role's `transaction_timeout` |
| pges-postgres | `log/` | log partitions: create, attach, list, find pinned ones, prune rows, vacuum |
| pges-postgres | `maintain/` | the maintenance lock, its session settings, and naming its holder |
| pges-postgres | `migrate/` | the migration runner: locks, holders, scopes, checksums, store creation |
| pges-postgres | `open/` | `Store::open`: the shared schema and the store's row |
| pges-postgres | `partition/` | detaching, dropping and inspecting partitions, and `partition_headroom` |
| pges-postgres | `read/` | stream reads: the head, then the commits |
| pges-postgres | `retention/` | `apply_retention` and `prune_log`: eligible leaves, the scan, the policy checks, floors, horizon |
| pges-postgres | `snapshot/` | reading and saving snapshots |
| pges-postgres | `unit_of_work/` | checking that a unit of work's transaction is still usable |
| pges-sequencer | `lease/` | the lease: acquire, renew, release, the fence, the stored token, halting |
| pges-sequencer | `log/` | writing log rows and the high-water marks, reading the log head and tail |
| pges-sequencer | `logical/` | the logical source: publication, slot, stores, ending the slot's old walsender |
| pges-sequencer | `notify/` | `NOTIFY` of each store's new positions |
| pges-sequencer | `outbox/` | the outbox source: draining `pending` and probing for missed wake-ups |
| pges-sequencer | `resequence/` | `resequence`: the search window, orphan commits, the ranges it wrote |
| pges-sequencer | `transaction/` | transaction settings for batches and exported snapshots |
| pges-subscribe | `backfill/` | backfill lanes: create, hold, advance, checkpoint |
| pges-subscribe | `read/` | category and store-wide reads, horizons, deleted commits, event types |
| pges-subscribe | `replica/` | replica reads: the replay and insert positions |
| pges-subscribe | `subscription/` | subscription rows: create, acquire, renew, checkpoint, shard membership, release |
| pges-subscribe | `transaction/` | `BEGIN` at each isolation level, and checking a batch's transaction |

### Reading the log

A category read takes a page of the category's log after the cursor, up to the store's head, then fetches
those commits by id. The horizon check is part of the log statement, so retention cannot drop a leaf between
the check and the read. A read of several categories reads each one up to the same head. It then merges
the pages at a cut, the lowest last position of any full page. A page stops at a log row whose commit the
reader cannot see yet, and the next read starts there. The `pges_subscribe` rustdoc describes the guarantees.

## Partition maintenance

`Admin::maintain` runs on a schedule and is idempotent. It creates time leaves ahead of time and the next log
partition. It never drops data. [Scheduled jobs](operations.md#scheduled-jobs) says how often to run each
operation.

### Maintenance lock

Every `Admin` operation that changes partitions or retention holds the store's maintenance lock for its
session: `pg_try_advisory_lock(hashtext('pges.maintain.' || store))`. These are `maintain`,
`register_category`, `change_bucket`, `set_retention`, `set_default_retention`, `apply_retention`, `prune_log`,
`set_writer_limits` and `freeze_closed_partitions`. Only one runs per store at a time.

- The lock is tried, never waited for in the server. Between tries the operation returns its connection to the
  pool, so waiting operations cannot drain the store's pool.
- After its lock wait (`Admin::with_lock_wait`, 60 s by default) the operation fails with its error's
  `LockTimeout` variant, naming the holder.
- With the lock, the session sets `TimeZone = 'UTC'`, `lock_timeout = '1s'` and `jit = off`.
- DDL that times out on a lock (55P03) is retried with backoff, up to 8 attempts.

### What maintenance never does

- It runs no DDL on a leaf that already exists.
- It finds and finishes partitions left unfinished by an interrupted run. A leaf left detached is dropped and
  created again. An attached leaf that still has its `bound` constraint loses it.
- A partition counts as present only under the parent maintenance expects. A name taken by any other relation
  fails registration, `change_bucket` and `maintain` with `NameTaken`. Nothing is dropped, skipped or attached
  under that name. The same check covers `commits_<cat>__pkey` and `<leaf>_s`.

### Detached, then attached

New partitions are created detached, then attached. `CREATE TABLE … PARTITION OF` takes ACCESS EXCLUSIVE on
the parent, and queued behind a long read it would block every append. `ATTACH PARTITION` takes SHARE UPDATE
EXCLUSIVE. A matching `bound` CHECK constraint lets the attach skip its validation scan, and the constraint is
dropped after the attach. Each attach still invalidates cached plans.

### Category registration

`Admin::register_category` runs in one transaction. It inserts the `categories` row, then creates the category
partition and its first leaves. No reader or writer sees the category before its partitions exist. An append
in between fails with `UnknownCategory`.

- An existing category keeps its row, its retention and its bucket.
- The retention comes from `CategoryConfig::retention`, or from the store's default when that is `None`.
- A DDL lock timeout aborts the transaction, so the whole transaction is retried, up to 8 attempts.

The category partition `commits_<cat>` is partitioned by commit id. Its primary key is `(commit_id)`, named
`commits_<cat>__pkey`, and each leaf gets a copy when it is attached. `commits` itself has no key, and
`category_id` is constant within the partition.

### Time leaves

Each category's `commits_<cat>` is split into time leaves, one per bucket of commit ids: a day or a month.
Maintenance creates leaves from the later of the newest leaf's upper bound and the bucket holding
`now() - 1 hour`. It creates up to `admin::LEAVES_AHEAD` (3) buckets past the current one, so retries have
slack.

Each new leaf is created detached, with `autovacuum_freeze_min_age = 0` and
`autovacuum_vacuum_insert_scale_factor = 0.05`. It then gets lz4 payload compression, its unique
`(stream_id, last_version)` index `<leaf>_s`, and its `bound` CHECK, and is attached. The unique index is per
leaf, because a partitioned unique index must include the partition key. It backs up the `streams` row lock
within a bucket, and serves stream reads.

Bounds are UTC: `date_trunc` of the bucket's unit at UTC, written with an explicit offset, as in
`pges.uuidv7_floor('2026-12-01 00:00:00+00')`. Leaf names use the bucket's suffix, `YYYYMMDD` or `YYYYMM`.

Statements that read a leaf's bound from the catalog match only a 36-character commit id. The planner may read
the bound of every partition in the database, and a log partition's bound is a position.

### Changing the bucket

`Admin::change_bucket` sets the category's bucket, then creates the leaves the new bucket needs. The new
bucket applies from the upper bound of the newest leaf, so leaves never overlap or leave gaps. It therefore
takes effect only after the existing leaves run out. If the first new leaf does not start on a bound of the new
bucket, it ends at the next bound. It is named by its lower bound, as `YYYYMMDD`. `register_category` never
changes an existing bucket.

### Log partitions

The log is partitioned by position, 10^8 positions per partition, across all categories of the store. The
first is `log_0000`. Maintenance creates the next one when the store passes half of the newest one. Log
partitions are created the same way as leaves, with the same reloptions.

### Closed partitions

A partition is closed when no append can still write to it:

- a time leaf whose upper bound is more than `max_txn_age + 2 × max_clock_skew` in the past, and that
  retention is not detaching;
- a full log partition other than the newest.

`Admin::freeze_closed_partitions` runs `VACUUM (FREEZE, ANALYZE)` on a closed partition only when it needs it.
A partition needs it when some of its pages are not all-frozen, or when it holds dead rows. The counts cover
the table and its TOAST table. A `delete_stream` in a frozen leaf clears its page's all-frozen bit, which the
dead-row count catches. Each partition takes the maintenance lock in its own session. A vacuum that keeps
timing out on its lock is reported in `FreezeReport::busy`.

`Admin::partition_ages` lists every partition with its pages, all-frozen pages, dead rows,
`age(relfrozenxid)` and `mxid_age(relminmxid)`. It reads only the catalog and takes no maintenance lock.

## Retention

`Admin::apply_retention` drops whole leaves of categories with the Window or SnapshotAndTruncate policy. It
runs outside a transaction and is separate from `maintain`. The window-then-archive policy (code 2) is refused
as `UnsupportedPolicy`.

Before any leaf, it fails with `SequencerHalted` while `pges.sequencer.halted` is set. It reads the store's
recorded writer limits; every `max_txn_age` and `max_clock_skew` below is the recorded value. It checks each
role in `RetentionConfig::writer_roles` against `max_txn_age`, failing with `RetentionError::WriterRole`.

Per category, it first drops the leaves an interrupted run left detached. A leaf is eligible once its upper
bound is older than `keep + max_clock_skew`, and older than `max_txn_age + 2 × max_clock_skew`. The skew
check on appends means no new row can go into such a leaf. Eligible leaves are taken oldest first, and the
first refusal stops the category:

1. **Fully sequenced?** In one REPEATABLE READ snapshot, the scan reads the category's log rows from
   `retention_scan_from` to a stop position. The stop position is the first log row of a commit that started
   after every commit of the leaf ended. The scan returns the leaf's horizon and the first position that
   stays. It also returns whether every commit of the leaf has a log row, and the next scan start. A leaf
   with an unsequenced commit is refused as `NotSequenced`.
2. **Policy.** Window refuses a leaf while a stream with commits in it is not deleted and had a commit within
   `keep` (`LiveStreams`). SnapshotAndTruncate refuses a leaf while a stream in it has no snapshot at or above
   its last version in the leaf (`MissingSnapshots`). A refusal names at most `REPORTED_STREAMS` (100) streams.
3. **Floors.** Each stream's floor is raised to its last version in the leaf. This runs in transactions of
   1000 streams, locking rows in stream id order as `append_many` does, so the two cannot deadlock.
4. **Horizon.** The category's horizon is raised to the scan's horizon. Its start position is raised to the
   lower of the new horizon and the first position that stays. Both only rise.
5. **Drop.** The leaf is detached concurrently, then dropped. Then the category's `deleted_commits` rows for
   the leaf are forgotten, and the scan start rises.

Rules that hold the steps together:

- The horizon, the start position and the floors are recorded before anything disappears. A subscription
  behind the horizon fails with `CursorBeforeHorizon`, and a read below a floor fails with `Truncated`.
- The scan start moves only after the drop. A run interrupted before the drop scans the leaf again.
- Steps 2 and 4 check `halted` again in their own transactions.
- A row lock held past the session's `lock_timeout` in steps 3 or 4 refuses the leaf as `Busy`. The run goes
  on with the next category and the log partitions.
- A detach that fails in either phase leaves the horizon recorded and the scan start unmoved. The next run
  finishes a pending detach with `FINALIZE`.
- Positions follow commit order except inside the range that `resequence` wrote. The scan covers that range
  whole until retention passes it.

### Log partitions of dropped commits

`apply_retention` and `prune_log` both end by dropping old log partitions, oldest first. A log partition is
dropped only when all of these hold:

- it is not the newest, and it is full;
- it has no row above its category's `retention_scan_from`;
- it has no row above the store's coarse high-water mark.

A category with no rows in a partition does not pin it. A category that keeps its commits pins every log
partition it writes to. [Sizing](operations.md#sizing) says when to give such categories their own store.

`Admin::prune_log(category)` deletes that category's log rows up to its `retention_scan_from`, in batches of
10,000. It then vacuums each partition that lost rows. It stops at `retention_scan_from`, not at the horizon,
because rows between the two can belong to commits that still exist. It also keeps any row whose commit is
still in the category partition, and any row above the store's coarse high-water mark. The sequencer's next
term continues from that mark, so deleting rows above it could hand their positions out again.

## Roles

[Roles and grants](operations.md#roles-and-grants) lists the roles pges needs and their grants.

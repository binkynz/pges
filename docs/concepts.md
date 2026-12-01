# Concepts

This page explains the ideas behind pges. The API reference is on [docs.rs](https://docs.rs/pges).
[operations.md](operations.md) covers running pges, and [schema.md](schema.md) the tables. Each term is
defined in the [glossary](#glossary).

## What pges is

pges is an event store for Rust on PostgreSQL 18 or later. An application records what happened as events
in streams. It rebuilds state by replaying a stream, and keeps read models up to date by following events
in order.

pges gives these properties:

- Appends to one stream use optimistic concurrency: an append names the version it expects.
- Each store has one log, with a gap-free position for every event, in commit order.
- A projection in the same database applies every event exactly once.
- Retention is set per category, and drops old data a whole partition at a time.

pges does not shard across PostgreSQL clusters: one cluster is the unit. It does not query payloads in SQL.
Payloads are opaque bytes, and queries go to read models.

## Stores and categories

A **store** is one PostgreSQL schema with a fixed set of tables. It is the unit of ownership, grants and
position numbering. A typical application has one store per bounded context.

A **category** groups the streams of one aggregate type, such as `orders`. In Rust, a category is one enum
with `#[derive(pges::Event)]`, and each variant is one event type. Register a category with
`Admin::register_category` before appending to it.

Each category has its own partitions of the commits table, so it gets its own indexes, vacuum and
retention. Inside a category, commits are split by time into **leaves**. The category's **bucket** sets the
span of a leaf: a day or a month. `Admin::maintain` creates leaves ahead of time, so run it on a schedule
([Scheduled jobs](operations.md#scheduled-jobs)). [schema.md](schema.md) has the layout and
[ADR 0008](decisions/0008-partition-by-category-then-time.md) the reasons.

## Streams, versions and commits

A **stream** is the history of one aggregate, such as one order. Its id is a UUID. `StreamId::new_v7` makes
a new one. `StreamRef::from_key` derives one from a natural key, such as an order number, and stores the key.

A stream's events have **versions** 1, 2, 3 and so on. Each append passes an **expected version**:
`NoStream`, `Exact(v)` or `Any`. When the stream does not match, the append fails with a conflict and writes
nothing.

A **commit** is one append: one or more events to one stream, written atomically. pges stores one row per
commit, not per event, and an append is one statement. [ADR 0003](decisions/0003-one-row-per-commit.md)
explains why.

Every commit has a **commit id**, a UUIDv7 that the client generates. An append run again with the same
commit id returns the first result instead of appending twice. So a retry after a lost connection is safe.
The server refuses ids too far from its clock. The store's **writer limits** set how far
([Writer limits](operations.md#writer-limits)).

`Store::append_many` appends to several streams in one transaction. A **unit of work** is a transaction
that holds appends and deletions together with the caller's own statements.

## Reading and commands

| Need | API |
|---|---|
| A stream's events | `Store::read_stream` |
| An aggregate's state | `Store::load` |
| An aggregate's state, from its snapshot | `Store::load_snapshotted` |
| Load, decide and append, again on a conflict | `Store::handle` |
| Appends and your own writes in one transaction | `Store::begin`, a `UnitOfWork` |
| Every event of some categories, in order | a [subscription](#subscriptions) |
| Queries and search | read-model tables, kept by [projections](#projections) |

An **aggregate** is state folded from a stream's events, through the `Aggregate` trait. `Store::handle`
runs a command. It loads the aggregate, calls your `decide` closure, and appends the events it returns at
the loaded version. On a conflict it loads and decides again. Give the command a commit id to make it safe
to run again.

A **snapshot** stores an aggregate's state at one version, so a load replays only the events after it.
Each stream has at most one. An aggregate that implements `Snapshotted` declares a state version and when to
save snapshots. A snapshot of an older state version is upcast or ignored, never misread.

## The log and the sequencer

Stream reads see an append as soon as it commits. Subscribers need more: one order across all streams that
never skips a commit. The **log** gives them that.

Each store has its own log. A log row names one commit and holds its **positions**, one per event. Positions
start at 1 and are **gap-free**: none is skipped or reused, also across restarts and failover. They follow
commit order: if one append could see another's commit, it comes later. Within one category positions have
gaps, because other categories took the numbers between. A cursor only needs to increase, so this is fine.

The **sequencer** writes the log. It reads committed appends from a source and assigns positions in
batches. It runs as the `pges-sequencer` binary or inside an application. Subscribers see a commit only once
the sequencer has written its log row. The built-in sources hand out a commit only once it is visible. So a
reader that finds a log row also finds its commit.

A **source** tells the sequencer which commits exist. A database uses one kind:

- The **logical source** reads commits in WAL commit order from a logical replication slot. It is the
  default, and needs `wal_level = logical`.
- The **outbox source** drains a queue that each append writes to. It is for databases without logical
  replication. A store must be created with the outbox to use it.

[ADR 0005](decisions/0005-logical-source-default-outbox-fallback.md) explains the choice.

One sequencer leads per database; others stand by. The leader holds a **lease**, a row it renews on a timer.
Each new leader starts a **term** and raises the **fence**, a counter that every batch checks. A leader that
lost its lease without noticing therefore cannot write. A clean shutdown releases the lease, so a standby
takes over at once. [ADR 0004](decisions/0004-single-sequencer-gap-free-log.md) has the design, and the
protocol is model checked in TLA+ ([spec/README.md](../spec/README.md)).

The sequencer **halts** on a fault it must not repair alone, such as a lost replication slot. Every sequencer
then refuses to start until an operator runs `pges-sequencer resequence`. The runbooks are
[Sequencer halted](operations.md#sequencer-halted) and [Standby promoted](operations.md#standby-promoted);
[ADR 0007](decisions/0007-halt-on-slot-loss.md) has the reasons.

The sequencer announces each store's **high-water mark**, its newest position, through **wakers**. A
waker is only a hint: the log table is the truth.

## Subscriptions

A **subscription** follows one or more categories of a store, or all of them, in position order. It is a
named **cursor**, the position of the last event it handled. Moving the cursor is a **checkpoint**.

Run a subscription in one of two ways:

- `run_pg` hands each batch to a `PgHandler` inside a transaction. The handler's writes and the checkpoint
  commit together, so a projection in the same database applies each event exactly once.
- `run` hands each batch to a `Handler` and checkpoints after it returns. Delivery is at least once, so the
  handler must be idempotent. Use it for anything outside the database.

One instance of a subscription runs at a time, holding a lease; the others stand by. Every checkpoint is
fenced, so an instance that lost its lease cannot move the cursor.

A **sharded** subscription splits its streams into **shards**, each with its own cursor and lease. Running
instances share the shards fairly. Events of one stream stay in order.

A subscription that lists its categories reads each one and merges them in position order. A store-wide
subscription reads the log alone, so it also picks up categories registered later. Either kind can read
from a streaming replica, waiting until the replica has caught up with the batch.

`Start` sets where a new subscription begins: the beginning, now, a position, or `Start::Retained`. The
`pges_subscribe` docs on [docs.rs](https://docs.rs/pges-subscribe) have the rest.

## Relay

A **relay** publishes a store's events to a message broker, Kafka or NATS JetStream, so services outside the
database can follow them. It is a `run` subscription whose handler maps each batch to messages (CloudEvents,
so any consumer can read them), publishes them and returns after the broker acknowledged every one. Delivery
is at least once, per stream in order, and a consumer that dedupes on the stream's version applies each event
once. Write your tables and your events in one unit of work, and the relay carries the events out: the
transactional outbox. [relay.md](relay.md) has the wire contract, the guarantees and the broker setup.

## Projections

A **projection** is a subscription that writes a **read model**, such as a table to query. Change a read
model in the cheapest way that works:

1. **The value derives from columns already in the read model.** Write a SQL migration that fills it. No
   events are read.
2. **The value is in events but not yet projected.** Deploy the new handler, then run a backfill for the
   past.
3. **The value is in no event.** No replay can recover it. Old rows keep a default, and new events carry
   the value.
4. **The model's shape or meaning changes.** Build a new read model from the start beside the old one, then
   switch readers to it.

A **backfill** replays some categories once, up to a fixed position, through a handler. It splits each page
by stream into **lanes** that run in parallel; a stream's events stay in order. Each lane checkpoints in its
handler's transaction, so a stopped backfill resumes where it stopped. Guard the backfill's writes, so they
never overwrite a newer value from the live handler. The `backfill` module docs show the guard.

## Constraints and uniqueness

An append checks rules of its own stream, such as the expected version. Rules that span streams, such as
"one customer per email address", need one of the patterns below.

**A natural key as the stream.** `StreamRef::from_key` derives the stream id from a key and the category,
so each key names one stream per category. Append its first events with `ExpectedVersion::NoStream`.
Creating it again with the same key then fails with a conflict. This fits keys that never change, such as a
customer number: a deleted stream's id stays taken, and a changed key would need a new stream.

**Your own constraint table.** A key that can change, such as an email address, needs a reservation table.
It holds one row per key with the stream id, and the `UNIQUE`, foreign key or `CHECK` constraints you need.
Write the row through `UnitOfWork::conn` in the unit of work that appends the events. Both commit or neither
does, so the table is never behind the events. Normalise the key first, since `Ann@x.com` and `ann@x.com`
are two keys to a `UNIQUE` constraint.

- Insert with `INSERT … ON CONFLICT DO NOTHING RETURNING`, and treat no row as a taken key. A statement that
  fails aborts the transaction, and `UnitOfWork::commit` then returns `TransactionError::Aborted`.
- At READ COMMITTED, the default, a concurrent insert of the same key waits for the other transaction, then
  sees its outcome.
- To change a key, insert the new row, delete the old one and append the change, all in one unit of work.
- To delete the stream, delete its rows and call `UnitOfWork::delete_stream` in one unit of work. The
  deletion needs a READ COMMITTED transaction, so it never misses a snapshot saved meanwhile.

The two combine: a stream keyed by an immutable id, such as a customer number, and a reservation table for
the keys that change.

**Read-model constraints are not validation.** A projection runs after the event committed, so its
constraint cannot reject the command. A projection that violates one fails its batch, and the subscription
retries or stops. Check rules before appending, with one of the patterns above.

**No foreign keys onto pges's tables.** They are internal and partitioned. Retention drops their partitions,
and `delete_stream` deletes a stream's commits and snapshot, so a foreign key would block or break both.
Store stream ids in your tables as plain `uuid` columns.

## Retention

Each category has a **retention policy**. A store has a default, which a category takes when it is
registered:

| Policy | Use it for | Effect |
|---|---|---|
| `Forever` | anything; the default | nothing is dropped |
| `Window { keep, then: Drop }` | short-lived streams | leaves older than `keep` are dropped |
| `SnapshotAndTruncate { keep }` | long-lived streams | leaves older than `keep` are dropped once every stream in them has a recent snapshot |

`Admin::apply_retention` applies the policies; run it on a schedule. It drops a leaf only when the leaf is
fully sequenced and past the writer limits. [ADR 0015](decisions/0015-retention-horizon-and-writer-limits.md)
has the reasons.

Dropping events moves three marks. Each stream's **floor version** rises: a read below it fails with
`ReadError::Truncated`, so load from the snapshot. Each category records a **horizon**, the newest position
it dropped. A subscription whose cursor is behind the horizon stops with `CursorBeforeHorizon` and must be
rebuilt. Each category also records a **start position**, where its kept events begin. A new subscription
at `Start::Retained`, and a backfill, read from there and skip what is gone.

### Deleting a stream

For personal data, prefer **crypto-shredding**: encrypt the sensitive fields with a key per person, then
delete the key. That also covers replicas and backups.

When that is not possible, `Store::delete_stream` deletes a stream's commits and snapshot at once. It
leaves a **tombstone**, a `$stream-deleted` system event, so projections can purge their rows. Later appends
and reads of the stream fail. The deletion does not reach replicas' history or backups.
`UnitOfWork::delete_stream` deletes inside a READ COMMITTED unit of work, so the deletion commits with your
own writes.

## Event versioning

Each event type has a fixed **type name**, which is stored, and a **schema version**. Rename a variant
freely, but never its type name. Raise the schema version for any change other than a new field with a
default. Old events are never rewritten. An **upcaster** turns each older version into the current one when
it is decoded. A type or version the code does not know decodes as unknown. Loading an aggregate fails on
it by default, so write a new type or version only once every reader knows it. The
[`pges::Event`](https://docs.rs/pges/latest/pges/derive.Event.html) derive has the attributes, and
[ADR 0013](decisions/0013-payload-frame-and-upcasting.md) the reasons.

## Glossary

| Term | Definition | More |
|---|---|---|
| store | A PostgreSQL schema holding one event store; it numbers its own positions. | [Stores](#stores-and-categories) |
| category | The streams of one aggregate type; one event enum. | [Stores](#stores-and-categories) |
| stream | The history of one aggregate, named by a UUID. | [Streams](#streams-versions-and-commits) |
| stream key | A natural key, such as an order number, that a stream id is derived from. | [Streams](#streams-versions-and-commits) |
| version | An event's number within its stream, from 1. | [Streams](#streams-versions-and-commits) |
| expected version | The version an append requires: `NoStream`, `Exact(v)` or `Any`. | [Streams](#streams-versions-and-commits) |
| commit | One append: one or more events to one stream, stored as one row. | [Streams](#streams-versions-and-commits) |
| commit id | A client-generated UUIDv7; reusing it makes a retried append return the first result. | [Streams](#streams-versions-and-commits) |
| type name | The stored, fixed name of an event type. | [Versioning](#event-versioning) |
| schema version | The version of an event type's stored shape. | [Versioning](#event-versioning) |
| upcaster | A function that turns an older schema version into the current one. | [Versioning](#event-versioning) |
| aggregate | State folded from a stream's events. | [Reading](#reading-and-commands) |
| snapshot | An aggregate's stored state at one version, with a state version. | [Reading](#reading-and-commands) |
| unit of work | One transaction holding appends, deletions and the caller's own statements. | [Streams](#streams-versions-and-commits) |
| log | A store's table of positions, one row per sequenced commit. | [Log](#the-log-and-the-sequencer) |
| position | An event's gap-free number in its store's log, in commit order. | [Log](#the-log-and-the-sequencer) |
| high-water mark | The newest position the sequencer has written, per store and per category. | [Log](#the-log-and-the-sequencer) |
| sequencer | The process that writes the log. | [Log](#the-log-and-the-sequencer) |
| source | How the sequencer learns of commits: logical or outbox. | [Log](#the-log-and-the-sequencer) |
| replication slot | The PostgreSQL slot the logical source reads commits from. | [operations.md](operations.md) |
| token | The source's stored resume point. | [ADR 0006](decisions/0006-coarse-token-and-dedupe-window.md) |
| lease | A renewed claim that lets one instance lead; others stand by. | [Log](#the-log-and-the-sequencer) |
| term | One leader's time holding the lease. | [Log](#the-log-and-the-sequencer) |
| fence | A counter each new term raises; writes of an older term fail. | [Log](#the-log-and-the-sequencer) |
| halt | The sequencer's stop on a fault that needs an operator. | [Sequencer halted](operations.md#sequencer-halted) |
| resequence | The recovery that sequences what a lost slot never delivered. | [ADR 0007](decisions/0007-halt-on-slot-loss.md) |
| subscription | A named cursor that follows categories in position order. | [Subscriptions](#subscriptions) |
| cursor | The position of the last event a subscription handled. | [Subscriptions](#subscriptions) |
| checkpoint | Storing a subscription's new cursor. | [Subscriptions](#subscriptions) |
| shard | One part of a sharded subscription, with its own cursor and lease. | [Subscriptions](#subscriptions) |
| waker | A hint that new positions may exist. | [Log](#the-log-and-the-sequencer) |
| `run_pg` | Delivery in the projection's transaction: exactly once. | [Subscriptions](#subscriptions) |
| `run` | Delivery to any handler: at least once. | [Subscriptions](#subscriptions) |
| projection | A subscription that writes a read model. | [Projections](#projections) |
| read model | Tables built from events, for queries. | [Projections](#projections) |
| backfill | A one-off replay of some categories up to a position. | [Projections](#projections) |
| lane | One of a backfill's parallel parts, split by stream. | [Projections](#projections) |
| leaf | One time partition of a category's commits. | [Stores](#stores-and-categories) |
| bucket | A leaf's time span: a day or a month. | [Stores](#stores-and-categories) |
| log partition | One partition of a store's log; dropped once nothing in it is needed. | [schema.md](schema.md) |
| retention policy | What a category keeps: `Forever`, `Window` or `SnapshotAndTruncate`. | [Retention](#retention) |
| horizon | The newest position retention dropped in a category. | [Retention](#retention) |
| start position | Where a category's kept events begin. | [Retention](#retention) |
| floor version | The newest version of a stream that retention dropped. | [Retention](#retention) |
| reservation table | Your own table that claims a key for a stream, written in the same unit of work. | [Constraints](#constraints-and-uniqueness) |
| tombstone | The `$stream-deleted` event that a deleted stream keeps. | [Deleting a stream](#deleting-a-stream) |
| scope | A set of migrations with its own version: shared, store or outbox. | [schema.md](schema.md) |
| `min_compatible` | The lowest schema version a crate may know and still use a scope. | [Upgrading](operations.md#upgrading) |
| writer limits | A store's `max_clock_skew` and `max_txn_age`. | [Writer limits](operations.md#writer-limits) |
| headroom | How much room the partitions created ahead have left. | [operations.md](operations.md) |
| metadata | A commit's correlation id, causation id, actor, trace and string pairs. | [README](../README.md#metadata) |
| ambient scope | Metadata set once per request for every append inside it. | [README](../README.md#metadata) |

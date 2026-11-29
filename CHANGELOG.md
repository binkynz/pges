# Changelog

All notable changes to the pges crates. The crates are released together, with one version. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crates follow
[semantic versioning](https://semver.org/) as Cargo applies it before 1.0: a minor version may break the API.

## [Unreleased]

### Added

- `Store::handle`, `UnitOfWork::handle` and `WrappedUnitOfWork::handle` (module `command`): handle a command
  on one stream. It loads the aggregate (from its snapshot with `.snapshots()`), calls a `decide` closure
  with its state, and appends the events it returns at the loaded version; after a version conflict it loads
  and decides again, up to `RetryPolicy::max_attempts` times. `.commit_id(id)` makes it safe to run again
  after an unknown outcome: a run that finds its commit id in the stream returns that commit as
  `Deduplicated` without deciding. Errors are `HandleError::{Rejected, Conflict, Load, Append}`. In a unit
  of work it loads in the transaction, so it sees the transaction's own appends and needs no second pooled
  connection.
- `UnitOfWork::load`, `UnitOfWork::load_snapshotted` and the same on `WrappedUnitOfWork`: load an aggregate
  in the unit of work's transaction, seeing its own appends. `load_snapshotted` there saves no snapshot;
  write one with the append's `snapshot_after`. A load dropped before it completes, or failed with a database
  error, fails the unit of work, as an append does. On a pool of one connection held by the unit of work, a
  load that must register its event types fails with the new `LoadError::NoSpareConnection`.
- `RunError::is_retried`: whether the sequencer retries after an error, as `SubscribeError::is_retried` does
  for a subscription.
- `pges-testing`: `replica::Pair::start_synchronous`, a production-like primary with a synchronous standby.
- `pges-testing`: `toxiproxy::ToxicProxy`, a Toxiproxy proxy (a Docker container) between a test and the
  server, with latency, reset, cut-after-bytes, timeout and bandwidth toxics.
- A `failpoints` feature in `pges-postgres`, `pges-sequencer` and `pges-subscribe`: named fail points (the
  `fail` crate) where crash tests stop the process, after a batch is read or written, before an append's
  commit, before a subscription's checkpoint. For tests only; without the feature they compile to nothing.
- `Snapshotted::upcast_snapshot`: reads a snapshot of a lower state version, so raising `SNAPSHOT_VERSION`
  does not strand streams that retention truncated. It defaults to ignoring the snapshot.
- `RetentionConfig::snapshot_versions` (and `with_snapshot_version`): the lowest snapshot state version
  snapshot-and-truncate retention counts for a category.
- `DbError::outcome_unknown`: whether a failed operation may still have taken effect, because its connection
  ended. An append retried after such an error must reuse its commit id.
- `migrate::run_all` migrates the shared schema and every existing store, without their definitions.
  `migrate::status` reports each scope's schema version against the crate's migrations.
- `pges-sequencer migrate` runs `migrate::run_all` and prints each scope's status; `--status` only prints it.
- `RunError::SchemaBehind` and `SubscribeError::SchemaBehind`: a sequencer or subscription stops, and takes
  or keeps no lease, while a scope's schema is older than the crate needs. `migrate::schema_behind` names
  the scope.
- `subscription::Builder::missing_commit_timeout` and `backfill::Builder::missing_commit_timeout`: how long
  a log row's commit may stay missing before the read fails with `Corrupt`. The default stays 10 s.
- `pges-sequencer` options that take a duration also accept hours (`2h`).
- `MigrateError::SharedSchemaBehind`: the shared schema is older than the crate needs (`migrate::run_store`).
- `StreamId`, `CommitId`, `CorrelationId` and `CausationId` implement `Serialize`/`Deserialize` (as their
  UUID), `FromStr`, and conversions to and from `Uuid`: `From` both ways, except `TryFrom<Uuid>` for
  `CommitId`, which accepts only a UUIDv7 (as do its `FromStr` and `Deserialize`; the new
  `commit::CommitIdError` says why). `StoreId` and `CategoryId` serialize as their number.
- Subscriptions and backfills log, through `tracing`, a handler's transient error before retrying the batch,
  each recovery of a subscription, and a lease release or shard group leave that failed.
- `#[derive(Event)]` takes `write_version` and `downcast(N => f, ...)` on a variant, so a release can read a
  new schema version while it still writes the previous one, until every reader decodes the new one.
  `codec::json::encode_downcast` and `codec::json::Downcaster` do the same for hand-written impls.
- The name types (`StoreName`, `CategoryName`, `SubscriptionName`) share one set of constructors and
  conversions: `new` (a `const fn` for a `&'static str`), `parse(impl Into<String>)`, `FromStr`,
  `TryFrom<String>`, `AsRef<str>`, `Display` and `as_str`. `CategoryName` gains `FromStr`,
  `TryFrom<String>` and `AsRef<str>`; `StoreName` and `SubscriptionName` gain `TryFrom<String>`.

### Changed

- `load_snapshotted` of a truncated stream whose snapshot has another state version, not upcast, fails with
  the new `LoadError::SnapshotStateVersion` instead of `ReadError::Truncated`.
- A migration statement waits at most one second for a table lock. The runner then rolls the migration back
  and retries it, and fails after about 13 seconds, instead of queueing appends behind a long reader.
- Store migrations hold the store's maintenance lock, so they never run while an `Admin` operation of the
  store does.
- The pges crates depend on each other with exact versions (`=0.1.0`), so a mixed set of releases no longer
  resolves.
- Error messages no longer repeat their cause, which `source()` also returns, so a report of the chain
  (anyhow's `{:#}`, a tracing error field) prints it once. `DbError` reads `database error`, with the SQLSTATE
  when the server sent one; `CodecError`, `MetadataError::Protobuf`, `LoadError::SnapshotDecode`,
  `MigrateError::Failed`, `SubscribeError` and `BackfillError` (`HandlerFailed`, `Frame`),
  `DecodeError::Codec` and the replication errors' `Io` variants say what failed and leave the cause to
  `source()`. Print the chain to see it.
- `pges-sequencer` logs an error with its sources.
- Migration 0001 of the shared schema changed for 0.2.0, which has no upgrade path from 0.1.x: a database
  created by 0.1.x fails with `MigrateError::ChecksumMismatch` (`Store::open`: `OpenError::ChecksumMismatch`)
  for scope `pges`. Recreate it with 0.2.0. From 0.2.0 on, the 0001 migrations are frozen again.
- `pges.migrations` has a `crate_version` column: the pges-postgres release that applied each migration.
- `migrate::run_store` checks the shared schema before it changes anything: it fails with
  `SharedSchemaMissing`, `SharedSchemaBehind`, `CrateTooOld` or `ChecksumMismatch` (scope `pges`) where it
  went on before. Run `migrate::run_shared` (or `run_all`) as the schema's owner first, as before.
- The sequencer role's documented grants (docs/schema.md, Roles) are column-level: `UPDATE (last_position)`
  on `pges.stores` and each store's `categories`, and `UPDATE (fence, lease_until, leader, halted, source,
  source_token)` on `pges.sequencer` (`resequence` also `UPDATE (resequenced_from, resequenced_through)` on
  `categories`), instead of `UPDATE` on the tables. Replace the table-level grants with these.
- `CategoryName::leak(name)` is now `CategoryName::parse(name)`. It keeps each distinct name once per
  process, so parsing a name again no longer leaks another copy.
- `category::CategoryError` is renamed `category::CategoryNameError`, like `StoreNameError` and
  `SubscriptionNameError`.
- `StreamId::from_key(category, key)` is now `StreamRef::from_key(category, key)`: it returns a `StreamRef`,
  so the constructor lives on that type. The id it derives is unchanged.
- Times in the API are `std::time::SystemTime`: `CommitId::recorded_at`, `StreamEvent::recorded_at` and
  `RawEvent::recorded_at` were `time::OffsetDateTime`, and `pges-core` and `pges-subscribe` no longer depend
  on `time`. Convert where you need a calendar type: `time::OffsetDateTime::from(event.recorded_at)` or
  `chrono::DateTime::<chrono::Utc>::from(event.recorded_at)`.
- `RawEvent::data` is a `bytes::Bytes` instead of a `Vec<u8>`. The events of a commit share its payload, so
  a batch no longer copies each event's data out of it. It derefs to `&[u8]`; `data.to_vec()` gives a
  `Vec<u8>`.
- `subscription::Categories` is sealed; it stays implemented for tuples of one to eight event types.
- `HandlerError` (`Transient`, `Fatal`), `AppendError::SnapshotEncode`, `SnapshotError::Encode` and
  `DeleteStreamError::Write` return their cause from `source()` instead of printing it in their message, like
  the other errors. Print the chain (anyhow's `{:#}`, a tracing error field) to see it.
- `DbError::code` returns `Option<&str>` instead of `Option<String>`: `error.code().as_deref() == Some("40001")`
  becomes `error.code() == Some("40001")`.
- `pges-replication`: `config::Config`'s getters drop their `get_` prefix and its setters take a `with_`
  prefix: `config.get_host()` -> `config.host()` (likewise `port`, `user`, `database`, `ssl_mode`,
  `root_certificates`, `ssl_negotiation`, `channel_binding`, `application_name`), and
  `Config::tcp(..).password(p).ssl_mode(m)` -> `Config::tcp(..).with_password(p).with_ssl_mode(m)` (likewise
  `with_database`, `with_application_name`, `with_root_certificates`, `with_ssl_negotiation`,
  `with_channel_binding`). `Config` also implements `FromStr`, as `Config::from_url`.
- `pges-replication`: the decoded messages keep their fields private and expose them through methods of
  the same name, so the decoder can change how it stores them: `begin.final_lsn` -> `begin.final_lsn()`,
  `commit.end_lsn` -> `commit.end_lsn()`, `relation.namespace` -> `relation.namespace()` (a `&str`),
  `relation.columns` -> `relation.columns()` (a slice), and so on for `pgoutput::{Begin, Commit, Origin,
  Relation, Column, Type, Insert, Update, Delete, Truncate, LogicalMessage}` and `stream::{XLogData,
  Keepalive}`. Exceptions: the rows are `insert.new` -> `insert.new_row()`, `update.old`/`update.new` ->
  `update.old_row()`/`update.new_row()`, `delete.old` -> `delete.old_row()`, and `XLogData::into_message`
  takes the message out (`data.message` -> `data.into_message()` or `data.message()`). The id newtypes
  `pgoutput::{RelationId, TransactionId, TypeId}` and `connection::{SystemId, TimelineId}` hide their
  number: `RelationId(n)` -> `RelationId::new(n)`, `id.0` -> `id.get()`. `pgoutput::Tuple` hides its
  `Vec`: `tuple.0[i]` -> `tuple.get(i)`, and it gains `len`, `is_empty`, `iter` and `IntoIterator for
  &Tuple`. `pgoutput::Message`, `stream::ReplicationMessage` and `XLogData` implement `Eq`.
- One `TlsError`: `pges_sequencer::grpc::TlsError` and `pges_subscribe::waker::grpc::TlsError` are gone;
  `ServerTls` and `ClientTls` return `pges_core::tls::TlsError`, the type they already were
  (`grpc::TlsError` -> `pges_core::tls::TlsError`). The replication client's connect-time TLS error is renamed
  so it no longer shares the name: `pges_replication::error::TlsError` -> `error::TlsConnectError`
  (`ConnectError::Tls` keeps its name).
- `pges-watch-proto`: every message and enum is `#[non_exhaustive]`, and no message implements `Copy`, so a
  field or enum value added to `pges.watch.v1` is not a breaking change in Rust. Build messages with the new
  `WatchRequest::new(store)` (from a `StoreId`) and `StatusResponse::new(state, fence)`, with
  `WatchResponse::new`, or with `Default::default()` and their fields: `v1::WatchRequest { store_id }` ->
  `v1::WatchRequest::new(store)`, `v1::StatusRequest {}` -> `v1::StatusRequest::default()`. A `match` on
  `v1::SequencerState` needs a wildcard arm. The crate docs state the wire compatibility rule.
- The logical source's stored token starts with a format byte (format 1: the byte, then the end LSN,
  big-endian), so a later release can change the format without being misread. A 0.1 token (8 bytes, no
  format byte) fails `open` with `SourceError::Invalid`; there is no upgrade from 0.1.
- `pges_sequencer::source::DynSource` and `pges_subscribe::waker::DynWaker` are sealed. Implement `Source`
  or `Waker` instead of their object-safe twins (every `Source` is a `DynSource`, every `Waker` a
  `DynWaker`, as before).
- `SourceError::{Transient, Fatal, Halt}` return their error from `source()` and no longer repeat it in
  their message (`source failed`, `source failed permanently`, `sequencing halted`), so the cause of a
  `Status::Recovering` or `Status::Halted` error is in its chain. Print the chain to see it.
  `pges.sequencer.halted` still records the halting error's own text.
- `pges-replication`: `ConnectError::UnsupportedAuthentication` carries the new `error::UnsupportedMethod`
  enum (`KerberosV5`, `Gssapi`, `Sspi`, `ScmCredential`, `Sasl { mechanisms }`) instead of a `String`; match
  the variant instead of its text. `error::Severity` displays as PostgreSQL writes it (`FATAL`), so a
  `ServerError` reads `FATAL: ... (57P01)` instead of `Fatal: ...`.
- `pges_sequencer::grpc::ServeError` returns its cause from `source()` and no longer repeats it in its
  message.
### Removed

- The unreleased DCB schema (`pges-postgres`): `migrations/store/opt_dcb.sql`, the `pges.stores.dcb`
  column, and `OpenError::StoreRequiresFeature`, which only refused DCB stores. No public option ever
  created one. DCB may return later as its own option script with its own versioned scope.
- The `From<sqlx::Error>` impls of the operation error enums: `AppendError`, `ReadError`, `LoadError`,
  `TransactionError`, `DeleteStreamError`, `RegisterError`, `RegisterCategoryError`, `ChangeBucketError`,
  `MaintainError`, `PartitionHeadroomError`, `FreezeError`, `PartitionAgesError`, `SetWriterLimitsError`,
  `WriterRoleError`, `SetRetentionError`, `SetDefaultRetentionError`, `RetentionError`, `PruneLogError`
  (`pges-postgres`), `SubscribeError`, `BackfillError` (`pges-subscribe`), `RunError` and `ResequenceError`
  (`pges-sequencer`). They turned any driver error into an operation's error. Code that built one from a
  `sqlx::Error` goes through `DbError`: `AppendError::from(DbError::from(error))`; each of these enums
  has `From<DbError>`. `From<sqlx::Error>` stays on `DbError` and on `HandlerError`, whose handlers run
  sqlx statements.

### Fixed

- A subscription whose waker read a corrupt log row (`WakeError::Corrupt`) stops with that error instead of
  retrying it forever as `State::Recovering`; sharded subscriptions too. `Wakers` fails at once when one of
  its wakers does so. `WakeError::is_retried` (new) says which waker errors a subscription retries.
- `pges-sequencer bootstrap --help` and `resequence --help` describe `--database-url` as the database they
  act on, not "the database to sequence".
- The logical source no longer sequences a commit before it is visible on the primary. A writer waiting for
  a synchronous standby (such as `synchronous_commit = remote_apply`) could be decoded first, and listed
  subscriptions then skipped its events while store-wide ones stopped with `Corrupt`.
- Subscriptions and backfills no longer skip a log row whose commit is missing for no known reason. They read
  the page again until the commit is visible and fail with `Corrupt` after 10 s. Listed reads now check
  `deleted_commits` like store-wide reads.
- `append_many` on a `UnitOfWork::wrap` of a connection outside a transaction runs in a transaction of its
  own. Before, it could commit part of the batch and then fail, so a retry appended those streams twice.
- `snapshot_after` on a connection outside a transaction (`append_in`, or a wrapped unit of work) writes the
  events and the snapshot in one transaction. Before, the events could commit while the snapshot failed.
- An append or `append_many` whose backend is terminated or shut down (SQLSTATE 57P01-57P03, class 08) is
  retried once with the same commit id, as after a lost connection, instead of failing.
- `Admin::apply_retention` raises stream floors in short transactions of 1000 streams, in stream id order.
  Appends to a leaf's streams no longer wait for the whole leaf, and retention no longer deadlocks with
  `append_many`.
- A row lock held past retention's one-second lock wait, such as a long unit of work on one of a leaf's
  streams, now refuses that leaf with the new `RefusalReason::Busy`. The run goes on with the other
  categories and the log partitions instead of failing.
- The docs named a `pges migrate` command that does not exist. It is now `pges-sequencer migrate`.
- `Admin::apply_retention` forgets a leaf's `deleted_commits` rows after it drops the leaf. A
  `delete_stream` that ran while the leaf was being detached left rows behind that never matched a log row
  again once `prune_log` ran.
- `Admin::apply_retention` forgets the record of a commit that `delete_stream` deleted before it was
  sequenced and that never got a log row, such as one `resequence` skipped. Before, it stayed in
  `deleted_commits` for good.
- `Admin::apply_retention` and `Admin::freeze_closed_partitions` no longer fail with `invalid input syntax
  for type uuid` when PostgreSQL plans their catalog query to read a log partition's bound.
- An append or `append_many` whose session the server ends on a timeout (`idle_session_timeout` 57P05,
  `idle_in_transaction_session_timeout` 25P03, `transaction_timeout` 25P04) is retried once with the same
  commit id, as after a lost connection, and `DbError::outcome_unknown` is true for those errors.
- A subscription or backfill that reads a commit row with `event_count` 0, or a lease row with a negative
  position, stops with `Corrupt` instead of overflowing or starting from the beginning.
- `append_many` reports a commit id already in `commits` as `AppendError::DuplicateCommit`, as `append`
  does, instead of a database error.
- The gRPC waker gives an `https` endpoint's TLS handshake the whole `GrpcConfig::connect_timeout`. A fixed
  10 s handshake timeout cut attempts short when `connect_timeout` was longer.
- `pges-sequencer` logs errors with their source chain, so a database error's log line shows the server's
  message again, not only its SQLSTATE.
- `ResequenceError::CommitUnknown` and `ConnectError::Scram` return their cause from `Error::source` and no
  longer repeat it in their message, so a reporter that walks the chain prints it once.
- The sequencer logs a failed lease release and a failed token store at shutdown as warnings, and a failed
  close of a replication connection at debug level, instead of dropping the error.
- A negative position read from the database is reported as corruption instead of read as the beginning:
  `RetentionError::Corrupt` for a category's horizon, `RunError::Corrupt` for a store's log or `pges.stores`
  row in the sequencer, and `WakeError::Corrupt` in the poll waker. The variants are new.
- Store creation applies every store migration, and with the outbox every outbox migration, in the
  transaction that creates the store. It applied only the first, so a store could be left created but behind
  when a later migration failed or the process stopped.

## [0.1.0] - 2026-11-28

The first release: `pges`, `pges-core`, `pges-derive`, `pges-postgres`, `pges-subscribe`, `pges-sequencer`,
`pges-replication`, `pges-watch-proto` and `pges-testing`. It needs PostgreSQL 18 and Rust 1.94.

### Added

- **Stores and appends** (`pges-postgres`). A store is a PostgreSQL schema, created and migrated by
  `Store::open` or the `migrate` functions. Appends to a stream with an expected version, in one statement;
  `append_many` for several streams in one transaction; `UnitOfWork` for appends alongside the caller's own
  statements. Crate-generated, time-ordered commit ids make a retried append idempotent, also an
  `append_many` retried after a lost connection more than the clock skew after it committed. A unit of
  work whose `append_many` failed or was dropped before it completed (it may have written part of its
  batch), or whose `append` was dropped before it completed, refuses to commit, with
  `TransactionError::Aborted`.
- **Reads and aggregates.** Stream reads, `load` of an `Aggregate`, snapshots (`load_snapshotted`,
  `save_snapshot`), stream deletion. A snapshot save for a deleted stream stores nothing, also one from a
  load made before the deletion. A stream read or `load` that retention truncates between reading the
  stream's head and fetching its commits fails with `ReadError::Truncated` (or `StreamDeleted`), instead of
  returning the stream without its first events. `load_snapshotted` of a stream that retention truncated
  loads from its snapshot, also from one saved while the load runs, and starts again from the newer snapshot
  when retention truncates the stream above its starting point during the replay; deleted during the load,
  it fails with `StreamDeleted`.
- **Events** (`pges-core`, `pges-derive`). `#[derive(Event)]` gives each variant a stable type name and a
  schema version, with upcasting from older versions. JSON codec by default. A versioned payload frame.
- **Metadata.** Correlation id, causation id, actor, W3C trace context and string pairs on each commit; an
  ambient scope for a request; `follow_up()` for the commits an event causes. The `otel` feature records and
  returns the current span's trace context.
- **Partitions and retention** (`Admin`). Categories partitioned by time (a day or a month per leaf);
  `maintain` creates partitions ahead; retention per category (keep everything, a time window, or a window
  plus snapshots; a window's `keep` is at most `Retention::MAX_KEEP`), log pruning, closed-partition
  freeze, writer limits.
- **The sequencer** (`pges-sequencer`). One leader per database, with a lease and standbys, writes a
  gap-free log of positions per store in commit order. Two sources: a logical replication slot (default) or
  an outbox woken by `LISTEN/NOTIFY`. The resume token is stored at a `TokenInterval`: `Every(1 s)` by
  default, or `EveryBatch`. Slot bootstrap and resequence after a lost slot. In-process watch,
  `NOTIFY` after each batch, and a gRPC watch server with optional TLS. A `pges-sequencer` binary (feature
  `bin`). A run that stops on an error ends in `Status::Halted` holding that error, which `run` also
  returns as an `Arc<RunError>`.
- **Subscriptions** (`pges-subscribe`). Ordered reads over listed categories or the whole store, with a
  plain integer cursor. `run_pg` delivers exactly once inside the projection's transaction; `run` at least
  once. A `run_pg` batch's transaction locks its subscription's row before the handler runs, and the lock is
  the lease for the batch, so `run_pg` needs one store connection. `PgHandler::isolation()` picks the
  transaction's level (`handler::Isolation::{Default, ReadCommitted, RepeatableRead, Serializable}`,
  applied in the `BEGIN`; backfills too); a handler cannot change the level with `SET TRANSACTION`. The
  batch's session gets TCP keepalives from the lease (a backfill lane's, as for a 15 s lease), so a
  vanished holder's lock goes within about one lease over TCP. An error at the row lock, before the handler
  runs (such as a serialization failure under REPEATABLE READ when another session updated the row while
  the lock waited), is retried as a database error from the stored cursor and fence, without using an
  attempt of the `RetryPolicy`. A handler that ends the batch's transaction with a raw `COMMIT` or
  `ROLLBACK`, whatever it returns, or whose savepoint begin ended it, moves no cursor and fails the run (a
  fatal `HandlerFailed`). Leases and fencing, sharded subscriptions, replica reads with fallback, backfills. Wakers: gRPC
  (default), in-process, `LISTEN/NOTIFY` and poll.
- **Logical replication client** (`pges-replication`): replication connections, the pgoutput subset the
  sequencer needs, standby status, optional TLS through rustls.
- **gRPC watch protocol** (`pges-watch-proto`): `pges.watch.v1`, with generated tonic client and server.
- **Test support** (`pges-testing`): PostgreSQL 18 from a local cluster or Docker, a database per test
  cloned from a template, store fixtures, a fault-injection proxy, a primary with a streaming replica, a
  cancellation harness and throwaway TLS certificates.
- **Append partition routing** (`pges-postgres`). A single append names its stream's hash partition of
  `streams`, so it locks only that partition whatever the planner's statistics and `plan_cache_mode`, and
  reuses its plan (about 3x the appends per second at concurrency 1). It needs one prepared statement per
  partition on each connection, about 130 KB of server plan-cache memory each (8.6 MB at 64 partitions), and
  runs only while they fit sqlx's statement cache (`statement-cache-capacity >= stream_partitions + 36`; the
  default 100 holds the default 64 partitions) and the role may write every partition directly. Otherwise
  appends go through `streams` as before. `StoreConfig::append_routing` (`AppendRouting::Auto`, the default,
  or `Streams`) turns it off.
- **Partition headroom** (`pges-postgres`). `Admin::partition_headroom` reports, per category, the upper
  bound of its newest time leaf and how far ahead of now it is (`CategoryHeadroom::below_one_bucket` flags
  less than one bucket), and the positions left in the newest log partition. Alert on it to catch a stopped
  `Admin::maintain` before appends fail.
- **`AppendError::NoPartition`** (`pges-postgres`). An append whose commit id no leaf of its category takes
  (maintenance stopped for about `LEAVES_AHEAD` buckets) fails with `NoPartition { category, commit_id }`
  instead of a raw database error (SQLSTATE 23514), and so does one whose category partition of `commits`
  is missing, also in an `append_many` over several categories (named from PostgreSQL's error detail;
  without the detail, which PostgreSQL omits when the role may not read `commits.category_id`, it stays a
  database error). `delete_stream` reports it as `Write(NoPartition)`.
- **`NameTaken`** (`pges-postgres`). `register_category`, `change_bucket` and `maintain` fail with
  `NameTaken { name }` when a partition's name, or the name of an index the crate creates for one (a category
  partition's primary key `commits_<cat>__pkey`, a leaf's `<leaf>_s`), is taken by another relation of the
  store's schema, instead of a raw database error (SQLSTATE 42P07). Nothing is dropped or attached under it.
  `name` is an `admin::RelationName`, since it may be an index's.
- **Bounded lock waits** (`pges-postgres`). Migrations and every `Admin` operation that takes the store's
  maintenance lock wait for their lock at most 60 s in all, counting only time spent waiting
  (`MigrateConfig::lock_wait`, passed to `migrate::run`, `run_shared` and `run_store`, and to an
  auto-migrating `Store::open` as `StoreConfig::migrate_config`; `Admin::with_lock_wait`), then fail with a `LockTimeout` variant
  (`lock::LockTimeout`) naming the pid and login role of the session holding the lock, read from `pg_locks`
  and `pg_stat_activity`. A second maintainer is still waited for, up to the wait. Locks are tried rather
  than queued, and an `Admin` operation returns its pooled connection between tries, so operations waiting
  for the maintenance lock cannot drain the store's pool. The migration lock is the `pges` row of
  `pges.scopes` (`SELECT … FOR UPDATE`, which needs `UPDATE` on the table), for the runner and the
  one-source-kind trigger, so a role that can only connect cannot block migrations or store creation; the
  advisory key `hashtext('pges.migrate')` guards only the first shared migration. Every role that can
  connect is still trusted for availability (docs/schema.md, Roles): revoke `CONNECT` from `PUBLIC`.
- **Pinned `search_path`** (`pges-postgres`). The functions the migrations create (`pges.check_commit_id`,
  `pges.uuidv7_floor`, `pges.check_one_source_kind`, the outbox trigger's `notify_pending`) set
  `search_path = pg_catalog, pg_temp` and qualify what they reference, so a caller's `search_path` or a
  function another role creates in `public` cannot change what they call. None is `SECURITY DEFINER`.
- **Retention start position** (`pges-postgres`, `pges-subscribe`). Retention records each category's start
  position next to its horizon (`categories.start_position`, `DroppedLeaf::start`): every commit at or
  below it was dropped, while a commit positioned between it and the horizon, which committed before the
  dropped leaf's last commit, stays. `Start::Retained` creates a subscription that reads every event
  retention kept and skips the dropped ones (`subscriptions.skip_through`); backfills read from the start
  position instead of the horizon, so neither misses a kept commit below the horizon. Running subscriptions
  behind the horizon, and `Start::Beginning` on a category whose retention dropped commits, still fail with
  `CursorBeforeHorizon`, whose advice now points to `Start::Retained`. Until a store-wide `Retained`
  subscription passes the position it skips through, a commit missing at or below a skipped category's
  horizon is skipped as dropped, not reported as `Corrupt`.

### Stability

- Migration 0001 (shared and per store) and the outbox script (version 1 of the store's `<store>.outbox`
  scope, checksummed like a migration) are frozen as released: later schema changes are new migrations.
  Store creation needs the `pges` publication owner's privileges for a store of the logical source, and
  roles that read need grants on each category's partition (docs/schema.md, Roles).
- Schema compatibility: a crate whose schema version is below a scope's `min_compatible` is refused by
  `Store::open`, and subscriptions and the sequencer can neither take nor renew a lease. They stop with
  `SubscribeError::CrateTooOld` or `RunError::CrateTooOld`, which is not retried, so during a rolling upgrade
  a standby of a release the database no longer supports does not take over.
- Config types that may later hold owned data are `Clone` but not `Copy`: `StoreDefinition`, `AutoMigrate`,
  `CategoryConfig`, `Retention` and `AfterWindow` (an archive export would carry its destination).
- Experimental: the gRPC watch and waker, the outbox source, sharded subscriptions, replica reads,
  backfills, `otel`, and `pges-testing` (README, Stability).
- MSRV 1.94. The MSRV follows sqlx; raising it is a minor-version change.
- Public dependencies: sqlx 0.9, uuid 1, time 0.3, serde 1, serde_json 1, tokio 1, bytes 1, prost and tonic
  0.14, and opentelemetry 0.33 (`otel`) have types in the API, so a semver-incompatible upgrade of one is a
  minor pges version (docs/api.md, Publishing). Public errors are `Send + Sync + 'static`, and
  `subscription::StoreExt` is sealed.

[Unreleased]: https://github.com/binkynz/pges/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/binkynz/pges/releases/tag/v0.1.0

# Changelog

All notable changes to the pges crates. The crates are released together, with one version. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crates follow
[semantic versioning](https://semver.org/) as Cargo applies it before 1.0: a minor version may break the API.

## [Unreleased]

## [0.2.1] - 2026-12-01

### Added

- `pges-relay`, a new crate: a subscription handler that publishes log events to Kafka (`KafkaSink`, feature `kafka`) or NATS JetStream (`NatsSink`, feature `nats`) as CloudEvents 1.0 in binary content mode, with raw and typed mappers, per-stream order, at-least-once delivery, and `consume::decode` and `Dedupe::check`/`record` for consumers. Feature `testing` adds `sink::Memory`. Its rdkafka and async-nats types are part of its API, so a new minor version of either is a breaking release of pges-relay.
- `pges` features `relay`, `relay-kafka` and `relay-nats` add `pges::relay`.
- `Event::CONTENT_TYPE`, the media type of an event type's encoded data, checked as `event::ContentType` (literal: `content_type!`). It defaults to `application/json`, which is what `#[derive(Event)]`'s only codec writes; the derive does not set it.
- `Batch::on_unknown` returns the subscription's policy for unknown event types, for handlers that decode events themselves.
- The `outbox` example: an order row and its event in one unit of work, relayed to NATS and applied once by a consumer.
- `docs/relay.md`: the relay's wire contract, guarantees, broker setup, republishing and retention; ADRs 0018 and 0019.

## [0.2.0] - 2026-11-29

### Added

- `Store::handle`, `UnitOfWork::handle` and `WrappedUnitOfWork::handle` (module `command`) load an aggregate, decide, append, and retry on a version conflict; `.commit_id(id)` makes a rerun after an unknown outcome return `Deduplicated`.
- `UnitOfWork::delete_stream` and `WrappedUnitOfWork::delete_stream` delete a stream in the unit of work's transaction, so the deletion commits or rolls back with its other writes; they need a READ COMMITTED transaction (`DeleteStreamError::IsolationLevel`), and `Store::register` also registers the category's `$stream-deleted` type.
- `UnitOfWork::load` and `load_snapshotted`, also on `WrappedUnitOfWork`, load an aggregate in the unit of work's transaction and see its own appends.
- `LoadError::NoSpareConnection`: a load in a unit of work holding a one-connection pool cannot register its event types.
- `Snapshotted::upcast_snapshot` reads a snapshot of a lower state version, so raising `SNAPSHOT_VERSION` does not strand truncated streams.
- `RetentionConfig::snapshot_versions` and `with_snapshot_version` set the lowest snapshot state version that snapshot-and-truncate retention counts.
- `DbError::outcome_unknown` says whether a failed operation may still have taken effect, so a retry must reuse its commit id.
- `migrate::run_all` migrates the shared schema and every existing store, and `migrate::status` reports each scope's version.
- `pges-sequencer migrate` runs `migrate::run_all` and prints each scope's status; `--status` only prints it.
- `RunError::SchemaBehind`, `SubscribeError::SchemaBehind` and `migrate::schema_behind`: a sequencer or subscription stops, holding no lease, while a scope's schema is older than it needs.
- `MigrateError::SharedSchemaBehind`: `migrate::run_store` refuses a shared schema older than the crate needs.
- `RunError::is_retried` says whether the sequencer retries after an error.
- `WakeError::is_retried` says which waker errors a subscription retries.
- `missing_commit_timeout` on `subscription::Builder` and `backfill::Builder` sets how long a log row's commit may stay missing before the read fails with `Corrupt` (default 10 s).
- `pges-sequencer` duration options accept hours (`2h`).
- `StreamId`, `CommitId`, `CorrelationId` and `CausationId` implement `Serialize`, `Deserialize`, `FromStr` and conversions to and from `Uuid`; a `CommitId` accepts only a UUIDv7 (`commit::CommitIdError`).
- `StoreId` and `CategoryId` serialize as their number.
- `StoreName`, `CategoryName` and `SubscriptionName` share one set of constructors and conversions: `new`, `parse`, `FromStr`, `TryFrom<String>`, `AsRef<str>`, `Display` and `as_str`.
- `#[derive(Event)]` takes `write_version` and `downcast(N => f, ...)`, so a release can read a new schema version while still writing the previous one; `codec::json::Downcaster` does the same by hand.
- Subscriptions and backfills log a handler's transient error, each recovery, and a failed lease release or shard leave.
- A `failpoints` feature in `pges-postgres`, `pges-sequencer` and `pges-subscribe` adds named fail points for crash tests.
- `pges-testing`: `replica::Pair::start_synchronous` starts a primary with a synchronous standby.
- `pges-testing`: `toxiproxy::ToxicProxy` puts Toxiproxy between a test and the server.

### Changed

- Breaking: 0.2.0 replaced the shared migration 0001, so a database created by 0.1.x fails with `ChecksumMismatch` for scope `pges`; recreate it with 0.2.0.
- Breaking: the logical source's stored token starts with a format byte, so `open` refuses a 0.1 token with `SourceError::Invalid`; recreate the database.
- Breaking: the pges crates depend on each other with exact versions, so use one release of every pges crate.
- Breaking: `CategoryName::parse(name)` replaces `CategoryName::leak(name)` and keeps each distinct name once per process.
- Breaking: `category::CategoryError` is renamed `category::CategoryNameError`.
- Breaking: `StreamRef::from_key(category, key)` replaces `StreamId::from_key(category, key)` and derives the same id.
- Breaking: times in the API are `std::time::SystemTime` instead of `time::OffsetDateTime`; convert with `OffsetDateTime::from(event.recorded_at)` where needed.
- Breaking: `RawEvent::data` is `bytes::Bytes` instead of `Vec<u8>`; it derefs to `&[u8]`, and `data.to_vec()` gives a `Vec<u8>`.
- Breaking: `DbError::code` returns `Option<&str>`, so `error.code().as_deref() == Some(..)` becomes `error.code() == Some(..)`.
- Breaking: `subscription::Categories`, `source::DynSource` and `waker::DynWaker` are sealed; implement `Source` or `Waker` instead.
- Breaking: `pges_sequencer::grpc::TlsError` and `pges_subscribe::waker::grpc::TlsError` are replaced by `pges_core::tls::TlsError`.
- Breaking: `pges_replication::error::TlsError` is renamed `error::TlsConnectError`.
- Breaking: `pges_replication::config::Config` getters drop `get_` and its setters take `with_`, so `config.get_host()` becomes `config.host()` and `.password(p)` becomes `.with_password(p)`.
- Breaking: `pges-replication`'s decoded messages expose their fields through methods, such as `commit.end_lsn()` and `insert.new_row()`.
- Breaking: `pges-replication`'s id newtypes and `pgoutput::Tuple` hide their contents, so `RelationId(n)` becomes `RelationId::new(n)`, `id.0` becomes `id.get()` and `tuple.0[i]` becomes `tuple.get(i)`.
- Breaking: `ConnectError::UnsupportedAuthentication` carries the `error::UnsupportedMethod` enum instead of a `String`.
- Breaking: `pges-watch-proto` messages and enums are `#[non_exhaustive]` and not `Copy`; build messages with `new` or `Default`, and match `SequencerState` with a wildcard.
- Breaking: `load_snapshotted` of a truncated stream whose snapshot has another state version fails with `LoadError::SnapshotStateVersion` instead of `ReadError::Truncated`.
- Breaking: `migrate::run_store` checks the shared schema first and fails with `SharedSchemaMissing`, `SharedSchemaBehind`, `CrateTooOld` or `ChecksumMismatch`; run `migrate::run_shared` as the schema's owner before it.
- The sequencer role needs column-level `UPDATE` grants instead of table-level ones; [Roles and grants](docs/operations.md#roles-and-grants) lists them.
- Error messages leave their cause to `source()`, so print the error chain to see it.
- A migration statement waits at most one second for a table lock, then the runner retries, so appends do not queue behind it.
- Store migrations hold the store's maintenance lock, so they never run alongside an `Admin` operation of that store.
- `pges.migrations` records the pges-postgres release that applied each migration (`crate_version`).
- `pges-sequencer` logs errors with their source chain.
- `pges-replication`'s `error::Severity` displays as PostgreSQL writes it, such as `FATAL`.

### Removed

- Breaking: the unused DCB schema (`opt_dcb.sql`, `pges.stores.dcb`) and `OpenError::StoreRequiresFeature`; remove match arms on that variant.
- Breaking: the `From<sqlx::Error>` impls of the operation error enums; convert through `DbError`, as in `AppendError::from(DbError::from(error))`.

### Fixed

- `Store::delete_stream` runs at READ COMMITTED whatever `default_transaction_isolation` says, so it also deletes a snapshot saved while it waited for the stream.
- The logical source sequences a commit only once it is visible on the primary, so subscriptions under synchronous replication see every event.
- Subscriptions and backfills wait for a log row's missing commit instead of skipping it, and fail with `Corrupt` after the timeout.
- Listed subscriptions check `deleted_commits` like store-wide ones.
- A subscription whose waker reads a corrupt log row stops with `WakeError::Corrupt` instead of retrying forever.
- A subscription or backfill that reads a corrupt commit or lease row stops with `Corrupt` instead of overflowing or starting over.
- A negative position read from the database is reported as corruption (`RetentionError::Corrupt`, `RunError::Corrupt`, `WakeError::Corrupt`) instead of read as the beginning.
- `append_many` on a wrapped connection outside a transaction runs in its own transaction, so it commits all of a batch or none.
- `snapshot_after` outside a transaction writes the events and the snapshot in one transaction.
- `append_many` reports an existing commit id as `AppendError::DuplicateCommit`, as `append` does.
- An append whose session the server ends (terminated, shut down or timed out) is retried once with the same commit id, and counts as `outcome_unknown`.
- `Admin::apply_retention` raises stream floors in short batches, so appends wait for one batch at most and cannot deadlock with it.
- `Admin::apply_retention` refuses a leaf with `RefusalReason::Busy` when a row lock is held too long, and goes on with the other categories.
- `Admin::apply_retention` forgets the `deleted_commits` rows of the leaves it drops, including commits deleted before they were sequenced.
- `Admin::apply_retention` and `Admin::freeze_closed_partitions` read only time-leaf bounds as commit ids, so they cannot fail with `invalid input syntax for type uuid`.
- Store creation applies every store and outbox migration in the creating transaction, so a store is never left created but behind.
- The gRPC waker gives an `https` endpoint's TLS handshake the whole `GrpcConfig::connect_timeout`.
- The sequencer logs a failed lease release, token store or connection close instead of dropping the error.
- `pges-sequencer bootstrap --help` and `resequence --help` describe `--database-url` correctly.
- The docs name `pges-sequencer migrate` instead of a `pges migrate` command that does not exist.

## [0.1.0] - 2026-11-28

Crates: `pges`, `pges-core`, `pges-derive`, `pges-postgres`, `pges-subscribe`, `pges-sequencer`,
`pges-replication`, `pges-watch-proto` and `pges-testing`. It needs PostgreSQL 18 and Rust 1.94.

### Added

- **Stores and appends.** A store is a PostgreSQL schema, created and migrated by `Store::open`. Append to one
  stream with an expected version, to several with `append_many`, or alongside your own statements with
  `UnitOfWork`. Retried appends are idempotent.
- **Reads.** Stream reads, `load` of an `Aggregate`, snapshots, and stream deletion.
- **Events.** `#[derive(Event)]` gives each variant a stable type name and a schema version, with upcasting.
  JSON codec by default, in a versioned payload frame.
- **Metadata.** Correlation id, causation id, actor, W3C trace context and string pairs on each commit, an
  ambient scope for a request, and `otel` integration.
- **Partitions and retention.** Categories partitioned by time, maintenance that creates partitions ahead,
  per-category retention, log pruning, closed-partition freezing, partition headroom, and writer limits.
- **The sequencer.** One leased leader per database writes a gap-free log of positions per store, in commit
  order. Sources: a logical replication slot, or an outbox. Slot bootstrap and resequence after a lost slot.
  In-process, `NOTIFY` and gRPC watches. A `pges-sequencer` binary.
- **Subscriptions.** Ordered reads over listed categories or the whole store, with an integer cursor. `run_pg`
  delivers exactly once inside the projection's transaction, and `run` at least once. Leases and fencing,
  shards, replica reads, backfills, and gRPC, in-process, `LISTEN/NOTIFY` and poll wakers.
- **Replication client.** `pges-replication`: replication connections, the pgoutput subset the sequencer
  needs, and TLS through rustls.
- **gRPC watch protocol.** `pges-watch-proto`: `pges.watch.v1`, with a tonic client and server.
- **Test support.** `pges-testing`: PostgreSQL 18 from a local cluster or Docker, and a database per test. Also
  a fault-injection proxy, a primary with a replica, a cancellation harness, and TLS certificates.
- **Bounded lock waits.** Migrations and `Admin` operations wait a bounded time for their locks, then fail
  naming the holder.
- **Stability.** Schema compatibility windows refuse a crate that is too old. Public dependencies with types
  in the API are listed in [the README](README.md#stability). Experimental: the gRPC watch and waker, the
  outbox source, sharded subscriptions, replica reads, backfills, `otel` and `pges-testing`.

[Unreleased]: https://github.com/binkynz/pges/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/binkynz/pges/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/binkynz/pges/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/binkynz/pges/releases/tag/v0.1.0

//! The logical replication source: commits decoded from the write-ahead log through a replication slot.

use std::{num::NonZeroUsize, time::Duration};

use sqlx::{PgConnection, PgPool};
use tokio::time::Instant;

use pges_core::{interval, lsn, position, store};
use pges_postgres::limit;
use pges_replication::{config, connection, name, pgoutput, stream};

use crate::{lease, sequencer, source, source_kind};

mod decoder;
mod pending;
mod progress;
mod resequence;
mod route;
mod slot;
mod streaming;

/// Sequences every store without the outbox option, in WAL commit order, from the publication `pges` through
/// a logical replication slot (pgoutput, `streaming 'off'`).
///
/// - The slot is named `pges_<oid of the database>` unless [`LogicalConfig::slot`] names another, so several
///   databases can share a server. [`Source::open`](source::Source::open) creates it, and the publication,
///   if they are missing.
/// - [`Source::ready`](source::Source::ready) reads the stream into a buffer of whole transactions and
///   answers keepalives. [`Source::next`](source::Source::next) hands out buffered transactions and ignores
///   its transaction argument. A status update goes out at least every [`LogicalConfig::status_interval`],
///   also while the sequencer works through a backlog or waits on a slow batch
///   ([`Source::keep_alive`](source::Source::keep_alive)), so the server does not end the connection after
///   `wal_sender_timeout`.
/// - A transaction is handed out only once it is visible on the primary. Decoding sends a commit once it is
///   flushed (with `synchronized_standby_slots`, once those standbys flushed it), but the writer's rows
///   become visible only after its wait for synchronous standbys (`synchronous_commit = remote_apply` waits
///   for the standby's replay). [`Source::ready`](source::Source::ready) waits until the front buffered
///   transaction is no longer running in a new snapshot, checking after 1 ms, then doubling up to 50 ms, and
///   keeps sending status updates. Transactions keep their WAL order, so one writer's wait holds back the
///   ones after it. The wait ends when the writer's does; it logs a warning every 10 s.
/// - The token is the end LSN of the last transaction of a batch, after a format byte (format 1: nine bytes,
///   the byte then the LSN big-endian). A token of a format this release does not know fails
///   [`Source::open`](source::Source::open) with [`source::SourceError::Invalid`]; a release that writes a
///   new format raises the shared scope's `min_compatible` first. Opening from a token drops every
///   transaction that ends at or below it. [`Source::ack`](source::Source::ack) confirms
///   the token to the slot, so the server can release the WAL before it. Nothing else confirms the slot:
///   it is never confirmed past a token stored in `pges.sequencer`.
/// - While idle, with nothing buffered, it hands out the WAL position of the server's keepalives as the
///   token of an empty batch, at most once per [`LogicalConfig::status_interval`]. Once the sequencer
///   stores that token it is confirmed like any other, so the slot does not hold back WAL that carried
///   nothing for the publication.
/// - A slot it creates gets its consistent point stored as the token at once, if no token is stored.
/// - [`Source::close`](source::Source::close) ends streaming when the sequencer stops leading, so the slot is
///   free for the next leader at once.
/// - Stores created with the outbox option are left to [`OutboxSource`](crate::outbox::OutboxSource): their
///   commits are skipped. A database is sequenced by one kind of source.
///
/// # Slot loss
///
/// An invalidated slot, or a missing slot while a token is stored, means commits may have been skipped. So
/// does a slot confirmed past the stored token ([`SlotLost::Ahead`]): the server would silently start
/// after the slot's confirmed position. That happens when a physical standby is promoted that has the slot
/// (a failover slot) but not the sequencer's last transactions: their log rows and token are lost, and the
/// commits they sequenced would never be delivered again. The source then fails with
/// [`source::SourceError::Halt`] carrying a [`SlotLost`]; the sequencer records it in
/// `pges.sequencer.halted` and stops. It never recreates the slot by itself. The checks run every time the
/// source opens, before `START_REPLICATION`.
///
/// A slot created without a stored token only sees commits from its creation on. When the source creates
/// the slot, it checks the stores in the snapshot exported at the slot's consistent point: if they hold any
/// commit, the slot would never deliver it, so the source drops the slot again and fails with
/// [`source::SourceError::Halt`] carrying [`SlotLost::CommitsBeforeSlot`] instead of skipping them.
/// Create the slot before the first append: run [`LogicalSource::bootstrap`] (`pges-sequencer bootstrap`)
/// before writers start, or start the sequencer first.
///
/// [`LogicalSource::resequence`] (`pges-sequencer resequence`) recovers from each of these halts: it
/// creates a new slot, sequences the commits the sequencers never saw, and lets them resume from the new
/// slot.
///
/// # Requirements
///
/// `wal_level = logical`; a role with the `REPLICATION` attribute for `replication`, allowed by
/// `pg_hba.conf` to connect to the database; `max_replication_slots` and `max_wal_senders` with room for the
/// slot. Terminating the walsender of a previous leader needs the same role or `pg_signal_backend`. Writers
/// with `synchronous_commit = off` add up to `wal_writer_delay` to sequencing latency, because decoding sees
/// only flushed WAL.
pub struct LogicalSource {
    config: LogicalConfig,
    slot: slot::Slot,
    streaming: streaming::Streaming,
    decoder: decoder::Decoder,
    /// A message waiting for the stores to be read again; taken in first by the next `ready`.
    held: Option<pgoutput::Message>,
    pending: pending::Pending,
    progress: progress::Progress,
}

impl LogicalSource {
    /// A logical source that reads the database through `pool` and streams it over a replication connection
    /// made from `replication`. Both must reach the same database; [`Source::open`](source::Source::open)
    /// checks it.
    pub fn new(pool: PgPool, replication: config::Config, config: LogicalConfig) -> Self {
        Self {
            slot: slot::Slot::new(pool, replication, config.slot.clone()),
            config,
            streaming: streaming::Streaming::new(),
            decoder: decoder::Decoder::default(),
            held: None,
            pending: pending::Pending::default(),
            progress: progress::Progress::new(None, Instant::now()),
        }
    }

    /// The slot this source streams from: [`LogicalConfig::slot`], or `pges_<oid>` once the source has been
    /// opened or bootstrapped.
    pub fn slot(&self) -> Option<&name::SlotName> {
        self.slot.name()
    }

    /// Creates the publication and the slot if they are missing, without streaming and without taking the
    /// sequencer's lease. Run it once when deploying, after the migrations and before any writer starts, so
    /// the slot exists before the first append and no sequencer start can find commits from before it.
    ///
    /// - An existing slot is checked as [`Source::open`](source::Source::open) checks it, and kept:
    ///   [`Bootstrap::Exists`]. Its failover setting is kept unless [`LogicalConfig::failover`] is
    ///   [`SlotFailover::Set`] to a different value; then it is changed with `ALTER_REPLICATION_SLOT`
    ///   (PostgreSQL 17+): [`Bootstrap::FailoverChanged`]. That fails with
    ///   [`source::SourceError::Transient`] while a process (a sequencer) streams from the slot.
    /// - A missing slot is created ([`Bootstrap::Created`]) if no token is stored, after the same check of
    ///   the stores in the snapshot exported at the slot's consistent point, and the consistent point is
    ///   stored as the token. If the stores already hold commits, the slot is dropped again and this fails
    ///   with [`source::SourceError::Halt`] carrying [`SlotLost::CommitsBeforeSlot`]. Bootstrap records that
    ///   halt in `pges.sequencer.halted`, as a sequencer would, unless a sequencer holds the lease, so
    ///   [`LogicalSource::resequence`] can recover at once.
    /// - A missing slot with a stored token fails with [`source::SourceError::Halt`] carrying
    ///   [`SlotLost::Missing`], an invalidated slot with [`SlotLost::Invalidated`], and a slot confirmed
    ///   past the stored token with [`SlotLost::Ahead`]. Bootstrap does not record these halts in
    ///   `pges.sequencer.halted`: a sequencer already ran, and meets them itself. A slot of another database
    ///   or plugin, a database whose stores use the outbox, or a replication connection to another database
    ///   is [`source::SourceError::Invalid`].
    ///
    /// Safe to run again. Run it before sequencers and writers start: run during a sequencer's first start, the
    /// sequencer can end the bootstrap's walsender before its check finishes. It needs the same grants as the source.
    pub async fn bootstrap(&mut self) -> Result<Bootstrap, source::SourceError> {
        let prepared = self.slot.prepare(self.decoder.routes_mut()).await?;
        if self.decoder.routes().only_outbox() {
            return Err(source::SourceError::Invalid(
                "the database's stores use the outbox; the logical source needs no slot".to_owned(),
            ));
        }
        if let Some(state) = prepared.existing {
            state.check(&prepared.slot, &prepared.database.name)?;
            // Without a token of its own, the check reads the stored one.
            self.slot
                .check_confirmed(&state, &prepared.slot, None, self.decoder.routes())
                .await?;
            let failover = match self.config.failover {
                SlotFailover::Set(failover) if failover != state.failover => failover,
                _ => return Ok(Bootstrap::Exists),
            };

            let mut replication = self.slot.connect_checked(&prepared.database).await?;
            let altered = self
                .slot
                .alter_failover(&mut replication, &prepared.slot, failover)
                .await;
            close(replication).await;

            return altered;
        }
        if slot::stored_token(self.slot.pool()).await?.is_some() {
            return Err(halt(SlotLost::Missing {
                slot: prepared.slot.to_string(),
            }));
        }

        let mut replication = self.slot.connect_checked(&prepared.database).await?;
        let created = self
            .slot
            .create(
                &mut replication,
                &prepared.slot,
                self.config.failover,
                self.decoder.routes(),
            )
            .await;
        close(replication).await;

        // Recorded like a sequencer's halt, so `resequence` can recover before any sequencer started.
        if let Err(source::SourceError::Halt(lost)) = &created
            && matches!(
                lost.downcast_ref::<SlotLost>(),
                Some(SlotLost::CommitsBeforeSlot { .. })
            )
        {
            lease::halt_unleased(self.slot.pool(), &lost.to_string()).await?;
        }

        created
    }

    /// Recovers from a halt ([`SlotLost`]): creates a new slot, sequences the commits the sequencers never
    /// saw, and stores a token that makes them resume from the new slot. Stop every sequencer first; start
    /// them again once this returns.
    ///
    /// It refuses with [`ResequenceError::WriterRole`] unless every role in
    /// [`ResequenceConfig::writer_roles`] caps its transactions at the stores' `max_txn_age`, with
    /// [`ResequenceError::NotHalted`] unless `pges.sequencer.halted` is set, and with
    /// [`ResequenceError::LeaseHeld`] while a sequencer holds the lease. Otherwise it takes the lease
    /// itself, so no sequencer starts meanwhile, and then:
    ///
    /// 1. drops the old slot if it still exists (a slot in use is [`ResequenceError::SlotInUse`]) and
    ///    creates a new one, with the old slot's failover setting unless [`LogicalConfig::failover`] sets
    ///    one. The new slot delivers every commit after its consistent point;
    /// 2. finds, as of that consistent point, every commit of each store that has no log row, among the
    ///    commits whose id is at most the store's `max_txn_age` plus twice its `max_clock_skew` older than
    ///    its newest sequenced commit, or newer (both recorded in `pges.stores`, [`pges_postgres::limit`]);
    /// 3. writes their log rows in commit id order, continuing the store's positions without gaps, records
    ///    the positions each category got (`categories.resequenced_from`, `resequenced_through`, which
    ///    retention scans whole), and in the same transaction stores the consistent point as the token,
    ///    clears `pges.sequencer.halted` and releases the lease.
    ///
    /// The recovered commits are ordered by commit id, not by when they committed: within a stream they
    /// keep their order; across streams causal order is best effort. A writer transaction open for longer
    /// than `max_txn_age` can make a commit be missed or sequenced twice, which is why the writer roles are
    /// checked first; a session that overrides `transaction_timeout` with `SET` is not seen.
    ///
    /// If it fails before the last step, nothing is written, the new slot is dropped (unless the lease was
    /// lost, [`ResequenceError::LeaseLost`]) and the lease is released; run it again. [`ResequenceError::CommitUnknown`] means the last step may have committed.
    /// Running it again is safe either way: it refuses with `NotHalted` if the step committed.
    pub async fn resequence(
        &mut self,
        config: &ResequenceConfig,
    ) -> Result<Resequenced, ResequenceError> {
        resequence::run(self, config).await
    }
}

impl source::Source for LogicalSource {
    fn kind(&self) -> source::SourceKind {
        KIND
    }

    async fn open(&mut self, token: Option<&[u8]>) -> Result<(), source::SourceError> {
        self.reset();
        let token = token.map(progress::decode_token).transpose()?.flatten();
        self.progress = progress::Progress::new(token, Instant::now());

        let prepared = self.slot.prepare(self.decoder.routes_mut()).await?;
        let create = match &prepared.existing {
            Some(state) => {
                state.check(&prepared.slot, &prepared.database.name)?;
                self.slot
                    .check_confirmed(state, &prepared.slot, token, self.decoder.routes())
                    .await?;
                false
            }
            None if token.is_some() => {
                return Err(halt(SlotLost::Missing {
                    slot: prepared.slot.to_string(),
                }));
            }
            None => true,
        };

        let mut replication = self.slot.connect_checked(&prepared.database).await?;
        if create {
            self.slot
                .create(
                    &mut replication,
                    &prepared.slot,
                    self.config.failover,
                    self.decoder.routes(),
                )
                .await?;
        }

        let stream = self
            .slot
            .start(
                replication,
                &prepared.slot,
                token,
                self.config.start_timeout.get(),
            )
            .await?;
        self.streaming.started(stream);

        Ok(())
    }

    async fn ready(&mut self) -> Result<(), source::SourceError> {
        let interval = self.config.status_interval.get();

        loop {
            let waiting = self.pending.is_empty();
            if !waiting && self.pending.commits() >= self.config.read_ahead.get() {
                return self.until_visible().await;
            }
            if waiting && self.progress.idle_due(interval, Instant::now()) {
                return Ok(());
            }

            let message = match self.held.take() {
                Some(message) => message,
                None => {
                    // While transactions are buffered, read only what has already arrived.
                    let wait = if waiting {
                        self.progress.idle_wait(interval, Instant::now())
                    } else {
                        Duration::ZERO
                    };
                    match self.streaming.receive(wait).await? {
                        Some(stream::ReplicationMessage::XLogData(data)) => data.into_message(),
                        Some(stream::ReplicationMessage::Keepalive(keepalive)) => {
                            self.note_idle(keepalive.wal_end());
                            continue;
                        }
                        Some(_) => continue,
                        None if waiting => {
                            self.heartbeat().await?;
                            continue;
                        }
                        None => return self.until_visible().await,
                    }
                }
            };

            self.take_in(message).await?;
        }
    }

    async fn next(
        &mut self,
        _tx: &mut PgConnection,
        limit: NonZeroUsize,
    ) -> Result<source::SourceBatch, source::SourceError> {
        self.heartbeat().await?;

        self.progress.begin_batch(Instant::now());
        let taken = self.pending.take(limit);
        if let Some(end) = taken.end {
            self.progress.deliver(end);
        }

        Ok(source::SourceBatch::new(
            taken.commits,
            self.progress.token(),
        ))
    }

    async fn ack(&mut self, token: &[u8]) -> Result<(), source::SourceError> {
        let Some(confirm) = self.progress.ack(token)? else {
            return Ok(());
        };

        self.streaming.confirm(confirm).await
    }

    async fn keep_alive(&mut self) -> Result<(), source::SourceError> {
        self.streaming
            .keep_alive(self.config.status_interval.get())
            .await
    }

    /// Ends streaming (`CopyDone`) and closes the replication connection, so the walsender lets go of the
    /// slot at once instead of after `wal_sender_timeout`. A server that does not answer within a second
    /// is left to notice the closed socket.
    async fn close(&mut self) {
        let Some(stream) = self.streaming.take() else {
            return;
        };
        self.reset();

        streaming::stop(stream).await;
    }
}

impl std::fmt::Debug for LogicalSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogicalSource")
            .field("slot", &self.slot.name())
            .field("delivered", &self.progress.delivered())
            .field("acked", &self.progress.acked())
            .field("buffered", &self.pending.commits())
            .finish_non_exhaustive()
    }
}

/// How the [`LogicalSource`] names its slot and talks to the server.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LogicalConfig {
    /// The replication slot. Default `None`: `pges_<oid of the database>`. Slot names are server-wide.
    pub slot: Option<name::SlotName>,
    /// Whether the slot is synchronised to physical standbys, so it survives a failover (PostgreSQL 17+,
    /// with `sync_replication_slots` on the standby). [`Source::open`](source::Source::open) and
    /// [`LogicalSource::bootstrap`] apply it to a slot they create; only `bootstrap` changes an existing
    /// slot, and only for [`SlotFailover::Set`]. Default [`SlotFailover::Keep`].
    ///
    /// Promote a synchronous standby (in `synchronous_standby_names` and `synchronized_standby_slots`). An
    /// asynchronous one can have the slot's position without the sequencer's last transactions; the
    /// source then halts with [`SlotLost::Ahead`] until [`LogicalSource::resequence`] runs.
    pub failover: SlotFailover,
    /// The longest time between status updates to the server. Keep it well below the server's
    /// `wal_sender_timeout` (60 s by default), which ends a replication connection that stays silent for
    /// longer. While idle, it is also the shortest time between two empty batches that move the token, and
    /// so the slot, past WAL with nothing to sequence. Default 10 s.
    pub status_interval: interval::Interval,
    /// How many commits [`Source::ready`](source::Source::ready) buffers ahead while messages keep arriving.
    /// A transaction is always buffered whole. Default 1000.
    pub read_ahead: NonZeroUsize,
    /// How long opening keeps retrying while another process still streams from the slot (a previous leader
    /// whose walsender is being terminated). Default 30 s.
    pub start_timeout: interval::Interval,
}

impl Default for LogicalConfig {
    fn default() -> Self {
        Self {
            slot: None,
            failover: SlotFailover::Keep,
            status_interval: interval!(10 s),
            read_ahead: NonZeroUsize::new(1000).unwrap_or(NonZeroUsize::MIN),
            start_timeout: interval!(30 s),
        }
    }
}

/// The failover setting [`LogicalConfig::failover`] asks for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum SlotFailover {
    /// An existing slot keeps its setting; a new slot is created without failover.
    #[default]
    Keep,
    /// A new slot is created with this setting, and [`LogicalSource::bootstrap`] changes an existing slot
    /// to it.
    Set(connection::Failover),
}

/// What [`LogicalSource::bootstrap`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Bootstrap {
    /// It created the slot.
    Created,
    /// The slot existed and is valid; it was kept as it was.
    Exists,
    /// The slot existed and is valid; its failover setting was changed to the one
    /// [`SlotFailover::Set`] asked for.
    FailoverChanged,
}

/// How [`LogicalSource::resequence`] runs. The window it searches comes from each store's writer limits
/// (`pges.stores.max_txn_age` and `max_clock_skew`, [`pges_postgres::limit`]), not from here.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ResequenceConfig {
    /// The roles that append. Each must cap its transactions (`transaction_timeout`) at the shortest
    /// `max_txn_age` of the stores, as [`pges_postgres::limit::check_writer_roles`] checks.
    pub writer_roles: limit::WriterRoles,
    /// The lease taken while resequencing. Default [`sequencer::Lease::DEFAULT`]: 10 s, renewed every 5 s.
    pub lease: sequencer::Lease,
}

impl ResequenceConfig {
    /// Resequencing for writers in `writer_roles`, with the default lease.
    pub fn new(writer_roles: limit::WriterRoles) -> Self {
        Self {
            writer_roles,
            lease: sequencer::Lease::DEFAULT,
        }
    }
}

/// What [`LogicalSource::resequence`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Resequenced {
    /// The new slot.
    pub slot: name::SlotName,
    /// The new slot's consistent point, now the stored token: the slot delivers every commit after it.
    pub consistent_point: lsn::Lsn,
    /// Every store the logical source sequences, with the commits recovered in it.
    pub stores: Vec<Recovered>,
}

/// The commits [`LogicalSource::resequence`] sequenced in one store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Recovered {
    /// The store.
    pub store: store::StoreId,
    /// How many commits had no log row and got one.
    pub commits: usize,
    /// The store's newest position afterwards.
    pub last_position: position::Position,
}

/// Why [`LogicalSource::resequence`] did not finish.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ResequenceError {
    /// `pges.sequencer.halted` is not set: sequencing did not halt, so nothing needs recovering.
    #[error("sequencing is not halted (pges.sequencer.halted is not set); nothing to resequence")]
    NotHalted,
    /// A sequencer holds the lease. Stop every sequencer, or wait for the lease to expire.
    #[error("a sequencer holds the lease; stop every sequencer first")]
    LeaseHeld,
    /// Another process took the lease over while resequencing. Nothing was written; the new slot may be
    /// left behind, and the next resequence drops it.
    #[error("the lease was taken over while resequencing; nothing was written")]
    LeaseLost,
    /// A process streams from the old slot, so it cannot be dropped.
    #[error("replication slot {slot} is in use; stop every sequencer first")]
    SlotInUse {
        /// The slot.
        slot: String,
    },
    /// A store's positions would pass `i64::MAX`. Nothing was written.
    #[error("the positions of store {0} would overflow")]
    PositionOverflow(store::StoreId),
    /// A role in [`ResequenceConfig::writer_roles`] does not exist or does not cap its transactions at the
    /// stores' `max_txn_age`. Nothing was done.
    #[error(transparent)]
    WriterRole(pges_postgres::limit::WriterRoleError),
    /// The commit of the last step failed, so it may or may not have committed. If
    /// `pges.sequencer.halted` is clear, it did; otherwise run resequence again.
    #[error("the resequence commit may have failed")]
    CommitUnknown(#[source] pges_postgres::error::DbError),
    /// Reading the database, or replacing the slot, failed. Nothing was written.
    #[error(transparent)]
    Source(#[from] source::SourceError),
}

impl From<pges_postgres::error::DbError> for ResequenceError {
    fn from(error: pges_postgres::error::DbError) -> Self {
        Self::Source(error.into())
    }
}

/// Why the [`LogicalSource`] cannot resume from its slot. Carried by [`source::SourceError::Halt`]; recover
/// with [`LogicalSource::resequence`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SlotLost {
    /// The server invalidated the slot (`pg_replication_slots.invalidation_reason`), for example because it
    /// passed `max_slot_wal_keep_size` or `idle_replication_slot_timeout`.
    #[error("replication slot {slot} was invalidated: {reason}")]
    Invalidated {
        /// The slot.
        slot: String,
        /// The server's invalidation reason, e.g. `wal_removed` or `idle_timeout`.
        reason: String,
    },
    /// The slot does not exist, but a token is stored: it was dropped after sequencing began.
    #[error("replication slot {slot} is missing although a token is stored")]
    Missing {
        /// The slot.
        slot: String,
    },
    /// The slot was confirmed past the stored token, so the server would start streaming after commits that
    /// were never sequenced, or whose log rows were lost. This happens after promoting an asynchronous
    /// standby that had the slot (synchronised as a failover slot) but not the sequencer's last
    /// transactions. A missing token counts as `0/0`, when the stores hold commits.
    #[error(
        "replication slot {slot} is confirmed up to {confirmed}, past the stored token {token}; commits in \
         between may never have been sequenced"
    )]
    Ahead {
        /// The slot.
        slot: String,
        /// The stored token.
        token: lsn::Lsn,
        /// The slot's `confirmed_flush_lsn`.
        confirmed: lsn::Lsn,
    },
    /// No slot and no token exist yet, but the store already holds commits: a new slot would never deliver
    /// them. The new slot was dropped again.
    #[error("store {store} holds commits from before replication slot {slot} existed")]
    CommitsBeforeSlot {
        /// The slot that would be created.
        slot: String,
        /// The store's schema name.
        store: String,
    },
}

/// The source kind stored next to the token.
const KIND: source::SourceKind = source_kind!("logical");
/// The publication the migrations create and the source streams; the same in every database.
const PUBLICATION: name::PublicationName = pges_replication::publication_name!("pges");
/// The table of a store whose inserts the source sequences.
const COMMITS: &str = "commits";

impl LogicalSource {
    /// Forgets everything read from the previous stream; the server sends it again from the token.
    fn reset(&mut self) {
        self.streaming.forget();
        self.decoder.reset();
        self.held = None;
        self.pending.clear();
    }

    /// Takes in one message from the stream. Cancel safe: a message that needs the stores read again is
    /// held until they are, and taken in again by the next call.
    async fn take_in(&mut self, message: pgoutput::Message) -> Result<(), source::SourceError> {
        match self.decoder.decode(message)? {
            decoder::Decoded::Nothing => {}
            decoder::Decoded::Committed(transaction) => {
                if self.progress.covers(transaction.end) {
                    return Ok(());
                }
                if transaction.commits.is_empty() {
                    self.note_idle(transaction.end);
                    return Ok(());
                }

                self.pending.push(transaction);
            }
            decoder::Decoded::NeedsRoutes { message, schema } => {
                self.held = Some(message);
                self.decoder.routes_mut().refresh(self.slot.pool()).await?;
                self.decoder.routes_mut().skip_unknown(schema);
            }
        }

        Ok(())
    }

    /// Records `lsn` as the idle position if everything received before it is handed out.
    fn note_idle(&mut self, lsn: lsn::Lsn) {
        let backlog = if self.pending.is_empty() && !self.decoder.in_transaction() {
            progress::Backlog::Empty
        } else {
            progress::Backlog::Pending
        };

        self.progress.note_idle(lsn, backlog);
    }

    /// Returns once the front transaction of the buffer is visible on the primary. Status updates go on
    /// meanwhile. Cancel safe: what it learnt is kept.
    async fn until_visible(&mut self) -> Result<(), source::SourceError> {
        let mut pause = pending::VISIBILITY_POLL;

        loop {
            self.heartbeat().await?;
            if self.pending.has_visible() {
                self.pending.waited();
                return Ok(());
            }

            let running = pending::running(self.slot.pool(), &self.pending.unknown_xids()).await?;
            self.pending.mark_visible(&running);
            if self.pending.has_visible() {
                continue;
            }

            self.pending.note_invisible(Instant::now());
            tokio::time::sleep(pause.pause()).await;
        }
    }

    async fn heartbeat(&mut self) -> Result<(), source::SourceError> {
        self.streaming
            .heartbeat(self.config.status_interval.get())
            .await
    }
}

fn halt(lost: SlotLost) -> source::SourceError {
    source::SourceError::Halt(Box::new(lost))
}

fn transient(error: impl std::error::Error + Send + Sync + 'static) -> source::SourceError {
    source::SourceError::Transient(Box::new(error))
}

fn transient_message(message: &str) -> source::SourceError {
    source::SourceError::Transient(message.into())
}

/// Closes a replication connection that is done with, whatever its last command returned. A failed close
/// leaves the server to notice the closed socket.
async fn close(replication: connection::ReplicationConnection) {
    if let Err(error) = replication.close().await {
        tracing::debug!(
            error = &error as &dyn std::error::Error,
            "closing the replication connection failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn an_unknown_commit_carries_its_database_error_as_its_source() {
        let error = ResequenceError::CommitUnknown(sqlx::Error::PoolTimedOut.into());

        assert_eq!(error.to_string(), "the resequence commit may have failed");
        assert_eq!(
            error.source().map(ToString::to_string).as_deref(),
            Some("database error")
        );
    }
}

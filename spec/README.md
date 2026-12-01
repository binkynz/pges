# TLA+ specification

`Pges.tla` models pges's core protocol and TLC checks it on small bounds. `Relay.tla` models the relay
(`pges-relay`) on top of a log it takes as given, and a consumer that applies the broker's messages through
`Dedupe`.

## What is modelled

- **Writers.** A commit is first flushed to WAL, where logical decoding can see it, and only later becomes
  visible to other sessions (`XLogFlush`, then the wait for synchronous standbys, then `ProcArray`
  removal). Commits become visible in any order.
- **Sequencer** (`pges-sequencer`: `sequencer.rs`, `lease.rs`, `log.rs`, `logical.rs`, `logical/pending.rs`).
  Processes compete for the lease in `pges.sequencer` and bump its fence. The leader opens the slot from the
  stored token, which ends the previous leader's walsender. It loads the log head and seeds the dedupe
  window with every row above the stored mark. The walsender sends commits in commit-LSN order as soon as
  they are flushed. Each batch runs in one fenced transaction: it hands out a prefix of the buffered commits,
  only the visible ones (`until_visible`), skips commits already in the dedupe window, and appends gap-free
  positions. The token and the coarse mark (`StoreLog::mark`) are stored in that batch or in a transaction
  of their own. The slot is confirmed only after the token is stored. The model covers crashes and
  restarts, a leader that stalls past its lease while another takes over (fenced out), and graceful
  release.
- **Subscription** (`pges-subscribe`: `subscription/lease.rs`, `checkpoint.rs`, `deliver.rs`, `read.rs`,
  `sql/subscription/*.sql`). Instances compete for the shard's lease and fence. A reader reads a page of
  the log after its cursor up to the head. A row whose commit it cannot see ends the page, and the reader
  reads it again (`Read::Wait`). `run_pg` locks the row under the fence and commits the handler's effects
  with the cursor compare-and-set in one transaction. `run` applies the effects first and then checkpoints
  in autocommit. A checkpoint's COMMIT reply can be lost, and the instance then reads the stored cursor
  again. Instances can crash, and a holder can stall past its lease while another takes the shard.

## Properties

| Name | Kind | Meaning |
|---|---|---|
| `NoDuplicatePosition` | invariant | no commit has two positions |
| `CommitOrder` | invariant | positions follow commit-LSN order |
| `LogIsWalPrefix` | invariant | the log is the WAL's commits in order, none skipped |
| `TokenCovered` | invariant | every commit at or below the stored token has a position |
| `SlotNotAhead` | invariant | the slot is never confirmed past the stored token |
| `LogCommitsVisible` | invariant | every log row's commit is visible (what the visibility wait guarantees) |
| `NoGap` | invariant | the cursor never passes a position whose commit no handler saw: a reader never sees n + 1 without n |
| `ExactlyOnce` | invariant | `run_pg`: each position at or below the cursor took effect once, none above it |
| `CursorNotAhead` | invariant | an instance's cursor is never ahead of the stored one |
| `CheckpointMonotonic`, `TokenMonotonic`, `LogAppendOnly` | action | the cursor and token never go back; the log only grows |
| `EventuallySequenced` | liveness | every flushed commit eventually gets a position |
| `EventuallyDelivered` | liveness | the subscription eventually passes every commit |

With `Delivery = "run"`, `NoGap` is the at-least-once property.

## Running

```sh
spec/tlc.sh                 # every configuration
spec/tlc.sh Pges.cfg        # one
TLC_CPUSET=0-3 TLC_WORKERS=4 spec/tlc.sh
```

The script downloads `tla2tools.jar` 1.7.4, checks its sha256 and runs TLC in a pinned Temurin 21 JRE
image. It fails unless each configuration ends as expected: `NoVisibilityWait.cfg` must violate `NoGap`,
`RelayVersionOnly.cfg` must violate `NothingAfterDelete`, and every other configuration must pass. A
`Relay*.cfg` configuration checks `Relay.tla`, the others `Pges.tla`. `TLC_TIMEOUT` bounds each run (default
3600 s).

## Configurations and results

| Configuration | Model | Checks | Result (TLC 1.7.4, 4 workers) |
|---|---|---|---|
| `Pges.cfg` | as built: visibility wait, reader waits, `run_pg`; 3 commits | safety, symmetry | holds; 15.5 M distinct states, 4 min |
| `Run.cfg` | as `Pges.cfg` with `run` (at least once) | safety, symmetry | holds; 48.6 M distinct states, 11 min |
| `ReaderWaits.cfg` | no visibility wait, reader waits | safety except `LogCommitsVisible` | holds; 22.3 M distinct states, 5 min |
| `Liveness.cfg` | as `Pges.cfg`; 2 commits, no subscriber crash | safety and liveness, weak fairness | holds; 1.5 M distinct states, 3 min |
| `NoVisibilityWait.cfg` | no visibility wait, reader skips missing commits | `NoGap` | violated, as it must be |

The `NoVisibilityWait.cfg` counterexample is the bug the visibility wait fixes. A writer's commit is
flushed but not yet visible. The sequencer decodes it and gives it position 1. A reader reads the page and
cannot see the commit. It skips the commit, and `run_pg` moves the cursor past position 1, which no handler
ever saw. Either fix alone keeps readers safe. With the sequencer's wait, `LogCommitsVisible` holds in
`Pges.cfg`, so a reader never meets a row it could skip. Without the wait (`ReaderWaits.cfg`), the log has
rows whose commits are not visible yet, but a reader that never skips one waits for it.

Every configuration uses two sequencers, two subscriber instances, and a budget of one per failure kind,
except where the table says otherwise. The sequencer failures are a stall or a release, and a crash. The
subscription failures are a stall and a crash. The budgets keep the state space finite.

To check that the model has teeth, three mutations were run. TLC rejects a dedupe window seeded empty, and a
mark stored as the head while rows still wait to be replayed, with `NoDuplicatePosition`. It rejects
`Liveness.cfg` without fairness for a writer's visibility step with `EventuallySequenced`.

## Simplifications

- One store, one category, one event per commit. Stores are independent: each has its own position counter
  and the batch writes each store's rows in WAL order. Listed-category merging, store-wide reads, sharding
  and fair-share balancing are not modelled.
- Writers never abort (an aborted transaction has no commit record to decode). The WAL holds only commits
  of the publication. The idle token (a keepalive's WAL position, handed out only while nothing is buffered)
  is not modelled.
- Visibility is one atomic flag per transaction. The implementation asks whether the transaction ids are
  still running in a new snapshot.
- Time is abstract. A lease ends by a nondeterministic step: a stall or release of a live holder (budgeted),
  or the expiry of a holder that no longer runs. TTLs, renewal timers and clock skew are not modelled.
  Safety rests on the fences, which the model checks atomically with each write, as the row locks make
  them in PostgreSQL. A batch's `FOR SHARE` holds off `acquire`; `run_pg`'s row lock holds off `acquire`'s
  `SKIP LOCKED`.
- A batch transaction and a `run_pg` transaction are single atomic steps, and a failed one is a step that
  changes nothing. A lost COMMIT reply is modelled. A COMMIT still in flight while the instance reads the
  cursor again is not: that is the case the checkpoint's compare-and-set defends against.
- The dedupe window holds every commit this term sequenced, plus the rows above the stored mark. The real
  window also keeps the newest `dedupe_tail` rows, for sources that replay past their token, and trims
  itself after each stored token.
- The token is stored whenever it is dirty, a superset of the `token_interval` schedule.
- Opening the source always succeeds. `start_timeout`, the terminate-and-retry loop, slot loss, the halt,
  `resequence` and the outbox source are not modelled; `SlotNotAhead` checks the condition behind
  `SlotLost::Ahead`.
- The reader reads the log directly. Wakers, replica reads, retention horizons, deleted commits and
  `missing_commit_timeout`, which turns a commit missing too long into `Corrupt`, are not modelled.
  `ReaderSkipsMissing` stands for the reader before the fix, which skipped a row whose commit it could not
  find.

## The relay: `Relay.tla`

`Relay.tla` models `pges-relay` (`lib.rs`'s `Relay`, `sink.rs`, `nats.rs`, `kafka.rs`, `dedupe.rs`,
`consume.rs`) and a consumer. It takes the log as given: entries are committed one at a time, gap-free and
in position order. That the sequencer and the subscription's reader give a log like that is what
`Pges.tla` checks.

### What is modelled

- **The log.** A fixed sequence of events of a few streams, versions 1, 2, ... per stream, and a stream
  deletion as an entry of its own (the tombstone). Once the deletion is committed, `delete_stream` has
  removed the stream's events, so a later read does not find them. Nothing of a stream follows its deletion.
- **The relay subscription** (`run`, at least once). Instances compete for the shard's lease and fence. An
  instance reads a batch after its cursor (any page size), maps each entry to a message (`map::Raw`), and
  publishes them. Once every message is acknowledged it checkpoints in autocommit, fenced, with the cursor
  compare-and-set. A failed batch is read again from the cursor, so after a deletion the retry no longer
  finds the stream's events. Instances crash, and a holder can stall past its lease while another takes the
  shard: it goes on publishing its old batch, and only its checkpoint is refused.
- **NATS JetStream** (`NatsSink`). A stream's messages go one at a time, each after the previous one's ack;
  different streams go concurrently. A failed publish may or may not have been stored, and ends that
  stream's run; the batch fails once every run has ended.
- **Kafka** (`KafkaSink`, idempotent and gapless). The broker appends a stream's messages in order. A failure
  stops the producer: none of the batch's later messages is appended by it. With `LateAppend`, the
  late-append window: the messages a failed batch or a dead instance had not had acknowledged may still be
  appended later, in the old producer's order, after the retry's messages, or never.
- **The consumer.** It reads each stream's messages in broker order and applies one when `Dedupe` says it is
  not a repeat. `DedupeMode = "version"` keeps the last applied version only: an event applies when its
  version is above it, and a deletion, which has no version, always applies. `"terminal"` is the fix: once a
  deletion is applied, nothing of the stream applies again.

### Properties

| Name | Kind | Meaning |
|---|---|---|
| `ConsumerNoGap` | invariant | per stream, the consumer applies versions 1, 2, ..., k, each once, in order |
| `NothingAfterDelete` | invariant | no version of a stream is applied after its deletion was applied |
| `CheckpointAcked` | invariant | the checkpoint never passes an entry whose message the broker has not stored (an event of a deleted stream excepted) |
| `BrokerNoGapPerStream` | invariant | the broker never stores a stream's version v + 1 unless it stored v before |
| `CheckpointMonotonic` | action | the checkpoint never goes back |
| `EventuallyApplied` | liveness | every log entry is eventually applied, or its stream's deletion is |

`BrokerNoGapPerStream` holds on Kafka with the late-append window too: a late message follows the old
producer's earlier messages, and the retry starts from a checkpoint whose messages are all stored. What the
window breaks is the order of a run against the retry's (an older version after a newer one, or after the
deletion), which `Dedupe` must absorb.

### Configurations and results

| Configuration | Model | Checks | Result (TLC 1.7.4, 4 workers) |
|---|---|---|---|
| `Relay.cfg` | NATS, `"terminal"`; a stall, a crash, a failed publish | safety, symmetry | holds; 127.3 M distinct states, 9 min |
| `RelayKafka.cfg` | Kafka with late append, `"terminal"`; a stall, a failed batch | safety, symmetry | holds; 19.0 M distinct states, 1.5 min |
| `RelayLiveness.cfg` | as `RelayKafka.cfg` on a shorter log (no second event of `b`) | safety and liveness, weak fairness | holds; 4.9 M distinct states, 8 min |
| `RelayVersionOnly.cfg` | as `Relay.cfg` with `"version"` | `NothingAfterDelete` | violated, as it must be |

The `RelayVersionOnly.cfg` counterexample is the bug the terminal mark fixes. Instance 1 reads a batch with
`a` version 1. The deletion of `a` commits. Instance 1 stalls past its lease, and instance 2 takes the shard,
reads from the checkpoint, no longer finds `a`'s events and publishes only the deletion. Instance 1 resumes
and publishes `a` version 1. The consumer applies the deletion, then version 1, which is above the last
version it applied (none): the stream is back. Kafka's late-append window gives the same outcome without a
stall: a failed batch's message for `a` lands after the retry's deletion.

To check that the model has teeth, mutations were run against `Relay.cfg`. A relay that returns `Ok` from a
batch whose NATS run failed is rejected with `CheckpointAcked`, and a NATS run that goes on after a failed
publish with `BrokerNoGapPerStream`. With `"version"` on Kafka with late append and no stall or crash, TLC
also reports `NothingAfterDelete`, through the late-append path above.

`RelayKafka.cfg` has no crash budget: with a crash on top of a stall, a failed batch and late appends, the
state space grows past 100 M states before TLC is halfway. Two runs cover the gap: Kafka without late append
with all three failures (115 M distinct states, 8 min), and Kafka with late append and one crash alone
(0.2 M distinct states); both hold.

### Simplifications

- One relay subscription with one shard. `map::Raw` maps every entry to one message; a typed mapper that
  skips an event (`None`) or drops deletions sends a subset, which the model does not cover. The broker's
  own dedupe (JetStream's `Nats-Msg-Id` window) is not modelled: it only drops repeats, which the consumer
  must handle anyway.
- Leases are abstract, as in `Pges.tla`. The checkpoint is one atomic fenced compare-and-set; a refused one
  stops holding. A lost COMMIT reply and the reread of the stored cursor are left to `Pges.tla`.
- Batches retry without limit while the failure budget lasts. A fatal error, which stops the subscription,
  is not modelled apart from a transient one.
- A NATS publish is one atomic step: stored and acknowledged, stored with the ack lost, or not stored. Its
  messages for one stream travel on one connection in order, so a timed-out publish does not land after a
  later one of the same instance.
- Kafka's partitions are per stream; their sharing between streams and the in-flight request limit are
  not modelled, as they do not change a stream's order. Every message of a failed batch not yet appended
  counts as in flight. One retired producer's requests are pending at a time (`late`).
- The consumer applies one message at a time and keeps its `Dedupe` state across the whole run (no restart).

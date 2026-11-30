-------------------------------- MODULE Relay --------------------------------
(***************************************************************************)
(* pges-relay: a subscription handler on `run` (at least once) publishes  *)
(* each batch of the log to a broker and returns once every message is    *)
(* acknowledged; the subscription then checkpoints in autocommit. A       *)
(* consumer reads the broker per stream and applies through Dedupe.      *)
(*                                                                         *)
(* The log is given: it is a fixed sequence of events that grows one      *)
(* entry at a time, gap-free and in order. That the sequencer and the     *)
(* subscription's reader produce such a log is Pges.tla's job, assumed    *)
(* here. A deletion is an entry of its own (the tombstone); once it is in *)
(* the log, delete_stream has removed the stream's events, so a read no   *)
(* longer finds them, and the store refuses appends to the stream.        *)
(*                                                                         *)
(* One relay subscription with one shard. README.md lists every           *)
(* simplification against the implementation.                             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Log,         \* the log's entries in position order: Ev(stream, version), Ev(stream, Del) for a deletion
    Instances,   \* instances of the relay subscription competing for its shard
    Broker,      \* "nats" (one stream's messages one at a time) or "kafka" (idempotent, gapless)
    LateAppend,  \* Kafka: a request the client gave up on may still be appended later
    DedupeMode,  \* "version" (last applied version only) or "terminal" (a deletion is a terminal mark)
    MaxStalls,   \* lease losses of a live holder
    MaxCrashes,  \* relay instance crashes
    MaxFailures  \* failed publishes

ASSUME Broker \in {"nats", "kafka"} /\ LateAppend \in BOOLEAN
ASSUME DedupeMode \in {"version", "terminal"}

\* The version of a deletion message ({stream}:deleted:{position}); events have versions 1, 2, ...
Del == 0
Ev(s, v) == [s |-> s, v |-> v]

\* Two streams, interleaved, and the deletion of stream "a" after its second event.
TwoStreams == << Ev("a", 1), Ev("b", 1), Ev("a", 2), Ev("a", Del), Ev("b", 2) >>
\* As TwoStreams without b's second event, for liveness.
ShortLog == << Ev("a", 1), Ev("b", 1), Ev("a", 2), Ev("a", Del) >>

L == Len(Log)
Streams == {Log[p].s : p \in 1..L}
MaxVersion == CHOOSE v \in {Log[p].v : p \in 1..L} : \A p \in 1..L : Log[p].v <= v

\* Each stream's events are versions 1, 2, ... in log order, and nothing of a stream follows its deletion
\* (the store refuses to append to a deleted stream).
ASSUME \A p \in 1..L :
    LET before == {q \in 1..p - 1 : Log[q].s = Log[p].s}
    IN  /\ \A q \in before : Log[q].v # Del
        /\ Log[p].v # Del => Log[p].v = Cardinality(before) + 1

VARIABLES
    \* PostgreSQL: the log and the relay subscription's row.
    logLen,     \* the log's head: entries 1..logLen are committed
    subPos,     \* subscriptions.position, the checkpoint
    subFence,   \* subscriptions.fence
    subValid,   \* lease_until in the future
    \* Relay instances (memory only).
    rState,     \* "idle", "holding", "publishing" or "acked" (every message of the batch acknowledged)
    rFence,
    rCursor,    \* the cursor the instance holds
    rCut,       \* the cursor after the batch it publishes
    todo,       \* todo[i][s]: the batch's messages of stream s not sent yet, in version order
    rFailed,    \* NATS: a stream run of this batch failed; the batch fails once every run has ended
    \* The broker.
    late,       \* Kafka: late[s], requests of a retired producer the broker may still append, in order
    broker,     \* broker[s]: the versions the broker stored for stream s (its partition or subject), in order
    \* The consumer.
    seen,       \* seen[s]: how many of broker[s] the consumer has read
    applied,    \* applied[s]: what the consumer applied for stream s, in order (Del for the deletion)
    last,       \* Dedupe: the last applied version per stream
    gone,       \* Dedupe (terminal): the stream's deletion was applied
    \* Failure budgets, so the state space is finite.
    stalls, crashes, failures

subVars  == <<logLen, subPos, subFence, subValid>>
rVars    == <<rState, rFence, rCursor, rCut, todo, rFailed>>
brVars   == <<late, broker>>
conVars  == <<seen, applied, last, gone>>
budgets  == <<stalls, crashes, failures>>
vars == <<subVars, rVars, brVars, conVars, budgets>>

Range(q) == {q[i] : i \in DOMAIN q}
NoMsgs == [s \in Streams |-> <<>>]
Versions == 0..MaxVersion

\* The deletion of s is in the log, so its events are gone.
Deleted(s) == \E p \in 1..logLen : Log[p] = Ev(s, Del)

\* The batch read now after cursor c up to cut, as messages of stream s in order (map::Raw): the
\* entries a read still finds, so not the events of a deleted stream.
BatchOf(c, cut, s) ==
    LET seg == [k \in 1..(cut - c) |-> Log[c + k]]
        Keep(e) == e.s = s /\ (e.v = Del \/ ~Deleted(s))
        kept == SelectSeq(seg, Keep)
    IN  [k \in 1..Len(kept) |-> kept[k].v]

AllSent(i) == \A s \in Streams : todo[i][s] = <<>>
LateEmpty == \A s \in Streams : late[s] = <<>>

TypeOK ==
    /\ logLen \in 0..L /\ subPos \in 0..L /\ subFence \in Nat /\ subValid \in BOOLEAN
    /\ rState \in [Instances -> {"idle", "holding", "publishing", "acked"}]
    /\ rFence \in [Instances -> Nat]
    /\ rCursor \in [Instances -> 0..L]
    /\ rCut \in [Instances -> 0..L]
    /\ todo \in [Instances -> [Streams -> Seq(Versions)]]
    /\ rFailed \in [Instances -> BOOLEAN]
    /\ late \in [Streams -> Seq(Versions)]
    /\ broker \in [Streams -> Seq(Versions)]
    /\ seen \in [Streams -> Nat]
    /\ applied \in [Streams -> Seq(Versions)]
    /\ last \in [Streams -> Versions]
    /\ gone \in [Streams -> BOOLEAN]

Init ==
    /\ logLen = 0 /\ subPos = 0 /\ subFence = 0 /\ subValid = FALSE
    /\ rState = [i \in Instances |-> "idle"]
    /\ rFence = [i \in Instances |-> 0]
    /\ rCursor = [i \in Instances |-> 0]
    /\ rCut = [i \in Instances |-> 0]
    /\ todo = [i \in Instances |-> NoMsgs]
    /\ rFailed = [i \in Instances |-> FALSE]
    /\ late = NoMsgs
    /\ broker = NoMsgs
    /\ seen = [s \in Streams |-> 0]
    /\ applied = NoMsgs
    /\ last = [s \in Streams |-> 0]
    /\ gone = [s \in Streams |-> FALSE]
    /\ stalls = 0 /\ crashes = 0 /\ failures = 0

-----------------------------------------------------------------------------
(* The log grows by one committed entry. A deletion's transaction removes  *)
(* the stream's events and appends its tombstone at once.                  *)

Commit ==
    /\ logLen < L
    /\ logLen' = logLen + 1
    /\ UNCHANGED <<subPos, subFence, subValid, rVars, brVars, conVars, budgets>>

-----------------------------------------------------------------------------
(* The relay subscription (pges-subscribe `run`; relay.rs).                *)

\* subscription/acquire.sql: take the lapsed lease, bump the fence, read the checkpoint.
Acquire(i) ==
    /\ rState[i] = "idle"
    /\ ~subValid
    /\ subFence' = subFence + 1
    /\ subValid' = TRUE
    /\ rState' = [rState EXCEPT ![i] = "holding"]
    /\ rFence' = [rFence EXCEPT ![i] = subFence + 1]
    /\ rCursor' = [rCursor EXCEPT ![i] = subPos]
    /\ UNCHANGED <<logLen, subPos, rCut, todo, rFailed, brVars, conVars, budgets>>

\* Reads a batch after the cursor (any page size) and maps it; the handler starts publishing. The fence
\* is not checked: a holder that stalled past its lease still reads and publishes.
Read(i) ==
    /\ rState[i] = "holding"
    /\ rCursor[i] < logLen
    /\ \E cut \in rCursor[i] + 1..logLen :
          /\ rCut' = [rCut EXCEPT ![i] = cut]
          /\ todo' = [todo EXCEPT ![i] = [s \in Streams |-> BatchOf(rCursor[i], cut, s)]]
    /\ rFailed' = [rFailed EXCEPT ![i] = FALSE]
    /\ rState' = [rState EXCEPT ![i] = "publishing"]
    /\ UNCHANGED <<subVars, rFence, rCursor, brVars, conVars, budgets>>

\* NatsSink: a stream's run publishes one message at a time and awaits its ack before the next; runs of
\* different streams go concurrently. A failed publish (timeout, broken connection) may still have been
\* stored, and ends the stream's run; the other runs go on, and the batch fails once all have ended.
PublishNats(i, s) ==
    /\ Broker = "nats"
    /\ rState[i] = "publishing"
    /\ todo[i][s] # <<>>
    /\ LET m == Head(todo[i][s]) IN
          \/ /\ broker' = [broker EXCEPT ![s] = Append(@, m)]
             /\ todo' = [todo EXCEPT ![i][s] = Tail(@)]
             /\ UNCHANGED <<rFailed, failures>>
          \/ /\ failures < MaxFailures
             /\ failures' = failures + 1
             /\ \E stored \in BOOLEAN :
                   broker' = IF stored THEN [broker EXCEPT ![s] = Append(@, m)] ELSE broker
             /\ todo' = [todo EXCEPT ![i][s] = <<>>]
             /\ rFailed' = [rFailed EXCEPT ![i] = TRUE]
    /\ UNCHANGED <<subVars, rState, rFence, rCursor, rCut, late, conVars, stalls, crashes>>

\* KafkaSink: the broker appends the next message of a stream's partition and acknowledges it.
SendKafka(i, s) ==
    /\ Broker = "kafka"
    /\ rState[i] = "publishing"
    /\ todo[i][s] # <<>>
    /\ broker' = [broker EXCEPT ![s] = Append(@, Head(todo[i][s]))]
    /\ todo' = [todo EXCEPT ![i][s] = Tail(@)]
    /\ UNCHANGED <<subVars, rState, rFence, rCursor, rCut, rFailed, late, conVars, budgets>>

\* The messages an instance has not had acknowledged, when its producer is retired or it dies. Without
\* the late-append window they are never appended: the gapless guarantee stops the producer and the
\* retirement waits for the requests in flight. With it, they may still be appended later, after the
\* retry's messages, in the old producer's order, or not at all (DropLate).
Retire(i) ==
    late' = IF Broker = "kafka" /\ LateAppend /\ LateEmpty THEN todo[i] ELSE late

\* A Kafka batch fails (a failed message, a timeout): the producer stops and is retired, the handler
\* returns the error, and the subscription retries the batch from the cursor.
FailKafka(i) ==
    /\ Broker = "kafka"
    /\ rState[i] = "publishing"
    /\ failures < MaxFailures
    /\ failures' = failures + 1
    /\ Retire(i)
    /\ todo' = [todo EXCEPT ![i] = NoMsgs]
    /\ rState' = [rState EXCEPT ![i] = "holding"]
    /\ UNCHANGED <<subVars, rFence, rCursor, rCut, rFailed, broker, conVars, stalls, crashes>>

\* The broker appends the next late request of a stream, or never appends the rest.
LandLate(s) ==
    /\ late[s] # <<>>
    /\ broker' = [broker EXCEPT ![s] = Append(@, Head(late[s]))]
    /\ late' = [late EXCEPT ![s] = Tail(@)]
    /\ UNCHANGED <<subVars, rVars, conVars, budgets>>

DropLate(s) ==
    /\ late[s] # <<>>
    /\ late' = [late EXCEPT ![s] = <<>>]
    /\ UNCHANGED <<subVars, rVars, broker, conVars, budgets>>

\* Every message is sent: the handler returns Ok, or the error of a failed NATS run.
Published(i) ==
    /\ rState[i] = "publishing"
    /\ AllSent(i)
    /\ rState' = [rState EXCEPT ![i] = IF rFailed[i] THEN "holding" ELSE "acked"]
    /\ UNCHANGED <<subVars, rFence, rCursor, rCut, todo, rFailed, brVars, conVars, budgets>>

\* subscription/checkpoint.sql: in autocommit, fenced, if the stored cursor is where the instance holds it.
\* A refused checkpoint stops holding (Pges.tla covers the reread of the stored cursor and a lost reply).
Checkpoint(i) ==
    /\ rState[i] = "acked"
    /\ IF subFence = rFence[i] /\ subPos = rCursor[i]
       THEN /\ subPos' = rCut[i]
            /\ subValid' = TRUE
            /\ rCursor' = [rCursor EXCEPT ![i] = rCut[i]]
            /\ rState' = [rState EXCEPT ![i] = "holding"]
       ELSE /\ rState' = [rState EXCEPT ![i] = "idle"]
            /\ UNCHANGED <<subPos, subValid, rCursor>>
    /\ UNCHANGED <<logLen, subFence, rFence, rCut, todo, rFailed, brVars, conVars, budgets>>

\* A renewal matched no row: the fence moved on.
StandDown(i) ==
    /\ rState[i] = "holding"
    /\ subFence # rFence[i]
    /\ rState' = [rState EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<subVars, rFence, rCursor, rCut, todo, rFailed, brVars, conVars, budgets>>

\* A live holder loses its lease without knowing (a stall past the lease). It keeps publishing its batch;
\* only its checkpoint is fenced.
Stall ==
    /\ stalls < MaxStalls
    /\ subValid
    /\ subValid' = FALSE
    /\ stalls' = stalls + 1
    /\ UNCHANGED <<logLen, subPos, subFence, rVars, brVars, conVars, crashes, failures>>

\* The instance dies. A Kafka producer's requests in flight may still be appended (late-append window).
Crash(i) ==
    /\ crashes < MaxCrashes
    /\ rState[i] # "idle"
    /\ crashes' = crashes + 1
    /\ Retire(i)
    /\ todo' = [todo EXCEPT ![i] = NoMsgs]
    /\ rState' = [rState EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<subVars, rFence, rCursor, rCut, rFailed, broker, conVars, stalls, failures>>

\* The lease of a holder that no longer runs under its fence expires.
Lapse ==
    /\ subValid
    /\ ~\E i \in Instances : rState[i] # "idle" /\ rFence[i] = subFence
    /\ subValid' = FALSE
    /\ UNCHANGED <<logLen, subPos, subFence, rVars, brVars, conVars, budgets>>

-----------------------------------------------------------------------------
(* The consumer (consume.rs, dedupe.rs): reads each stream's messages in   *)
(* broker order and applies one when Dedupe says it is not a repeat.       *)

\* "version": an event applies when its version is above the last applied one; a deletion carries no
\* version and always applies. "terminal": as "version", but once a deletion is applied nothing of the
\* stream applies again.
ShouldApply(s, m) ==
    /\ DedupeMode = "terminal" => ~gone[s]
    /\ m = Del \/ m > last[s]

Consume(s) ==
    /\ seen[s] < Len(broker[s])
    /\ LET m == broker[s][seen[s] + 1] IN
          /\ seen' = [seen EXCEPT ![s] = @ + 1]
          /\ IF ShouldApply(s, m)
             THEN /\ applied' = [applied EXCEPT ![s] = Append(@, m)]
                  /\ last' = IF m = Del THEN last ELSE [last EXCEPT ![s] = m]
                  /\ gone' = IF m = Del /\ DedupeMode = "terminal"
                             THEN [gone EXCEPT ![s] = TRUE] ELSE gone
             ELSE UNCHANGED <<applied, last, gone>>
    /\ UNCHANGED <<subVars, rVars, brVars, budgets>>

-----------------------------------------------------------------------------

Next ==
    \/ Commit
    \/ \E i \in Instances :
          \/ Acquire(i) \/ Read(i) \/ FailKafka(i) \/ Published(i) \/ Checkpoint(i)
          \/ StandDown(i) \/ Crash(i)
          \/ \E s \in Streams : PublishNats(i, s) \/ SendKafka(i, s)
    \/ \E s \in Streams : LandLate(s) \/ DropLate(s) \/ Consume(s)
    \/ Stall \/ Lapse

\* Every step the system takes by itself is weakly fair; failures (FailKafka, Stall, Crash, a failed
\* NATS publish within PublishNats) are budgeted.
Fairness ==
    /\ WF_vars(Commit) /\ WF_vars(Lapse)
    /\ \A i \in Instances :
          /\ WF_vars(Acquire(i)) /\ WF_vars(Read(i)) /\ WF_vars(Published(i))
          /\ WF_vars(Checkpoint(i)) /\ WF_vars(StandDown(i))
          /\ \A s \in Streams : WF_vars(PublishNats(i, s)) /\ WF_vars(SendKafka(i, s))
    /\ \A s \in Streams : WF_vars(LandLate(s)) /\ WF_vars(Consume(s))

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

\* Relay instances are interchangeable; for safety checks only.
Symmetry == Permutations(Instances)

-----------------------------------------------------------------------------
(* Safety.                                                                 *)

\* The consumer applies each stream's versions exactly once, 1, 2, ..., k in order.
ConsumerNoGap ==
    \A s \in Streams :
        LET IsEvent(m) == m # Del
            evs == SelectSeq(applied[s], IsEvent)
        IN  \A k \in 1..Len(evs) : evs[k] = k

\* No version of a stream is applied after its deletion was applied.
NothingAfterDelete ==
    \A s \in Streams : \A j, k \in 1..Len(applied[s]) :
        j < k /\ applied[s][j] = Del => applied[s][k] = Del

\* The checkpoint never passes a log entry whose message the broker has not stored: an event is stored
\* or its stream deleted, a deletion is stored.
CheckpointAcked ==
    \A p \in 1..subPos :
        LET e == Log[p] IN
            \/ e.v \in Range(broker[e.s])
            \/ e.v # Del /\ Deleted(e.s)

\* On the broker, a stream's version v + 1 is never stored unless v was stored before it.
BrokerNoGapPerStream ==
    \A s \in Streams : \A k \in 1..Len(broker[s]) :
        broker[s][k] > 1 => \E j \in 1..k - 1 : broker[s][j] = broker[s][k] - 1

\* Action properties.
CheckpointMonotonic == [][subPos' >= subPos]_subPos

-----------------------------------------------------------------------------
(* Liveness, under FairSpec.                                               *)

\* Every log entry is eventually applied, or its stream's deletion is.
EventuallyApplied ==
    \A p \in 1..L :
        <>(Log[p].v \in Range(applied[Log[p].s]) \/ Del \in Range(applied[Log[p].s]))

=============================================================================

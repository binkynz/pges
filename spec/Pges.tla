-------------------------------- MODULE Pges --------------------------------
(***************************************************************************)
(* pges's core protocol: writers commit in PostgreSQL, a logical-decoding *)
(* sequencer gives each commit a position in the log, and a subscription  *)
(* reads the log by position and checkpoints a cursor.                    *)
(*                                                                         *)
(* One store, one subscription with one shard, one event per commit.      *)
(* README.md lists every simplification against the implementation.       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Txns,               \* writer transactions, one commit (one event) each
    Sequencers,         \* sequencer processes competing for pges.sequencer
    Readers,            \* instances of one subscription competing for its shard
    VisibilityWait,     \* TRUE: the logical source hands out only visible commits
    ReaderSkipsMissing, \* TRUE: a reader skips a log row whose commit it cannot see
    Delivery,           \* "pg" (run_pg, exactly once) or "run" (at least once)
    MaxStalls,          \* sequencer lease losses of a live leader (stall, release)
    MaxCrashes,         \* sequencer crashes
    MaxSubStalls,       \* subscription lease losses of a live holder
    MaxReaderCrashes    \* subscriber crashes

ASSUME VisibilityWait \in BOOLEAN /\ ReaderSkipsMissing \in BOOLEAN
ASSUME Delivery \in {"pg", "run"}

N == Cardinality(Txns)
Positions == 1..N
None == "none"

VARIABLES
    \* PostgreSQL: writers.
    txState,     \* "running" -> "flushed" (commit record in WAL) -> "visible" (left the ProcArray)
    wal,         \* commit records in commit-LSN order; the LSN of wal[i] is i
    \* PostgreSQL: pges.sequencer, the log, the replication slot.
    leaseFence,  \* pges.sequencer.fence
    leaseValid,  \* lease_until in the future
    storedToken, \* pges.sequencer.source_token: an LSN, 0 for none
    storedMark,  \* pges.stores.last_position: the coarse mark stored with the token
    log,         \* log[p] is the commit at position p
    confirmed,   \* the slot's confirmed_flush_lsn
    slotOwner,   \* the sequencer whose walsender streams the slot, or None
    \* Sequencer processes (memory only).
    seqState,    \* "standby", "opening" (lease held, source not open) or "leading"
    seqFence,    \* the fence of this process's term
    decoded,     \* the LSN up to which the walsender has sent commits to it
    buf,         \* decoded commits not handed out yet, as LSNs (logical/pending.rs)
    head,        \* the newest position this term wrote (log.rs, StoreLog::position)
    latest,      \* the token of the newest committed batch
    window,      \* the dedupe window: commits already sequenced (log.rs, Window)
    expect,      \* positions above the stored mark at term start, not replayed yet
    ackPending,  \* a stored token not yet confirmed to the slot, 0 for none
    \* PostgreSQL: the subscription's row and the handler's effects.
    subPos,      \* subscriptions.position, the cursor
    subFence,    \* subscriptions.fence
    subValid,    \* lease_until in the future
    effects,     \* effects[p]: how often a handler's effect for position p happened
    \* Subscriber instances (memory only).
    rdState,     \* "idle", "holding", "read", "handled" or "unconfirmed"
    rdFence,
    rdCursor,    \* the cursor the instance holds (lease::Term::cursor)
    rdCut,       \* the page's cut: the cursor after this page
    rdPage,      \* the positions of the page whose commits the read found
    \* Failure budgets, so the state space is finite.
    stalls, crashes, subStalls, rdCrashes

pgVars  == <<txState, wal>>
srvVars == <<leaseFence, leaseValid, storedToken, storedMark, log, confirmed, slotOwner>>
seqVars == <<seqState, seqFence, decoded, buf, head, latest, window, expect, ackPending>>
subVars == <<subPos, subFence, subValid, effects>>
rdVars  == <<rdState, rdFence, rdCursor, rdCut, rdPage>>
budgets == <<stalls, crashes, subStalls, rdCrashes>>
vars == <<pgVars, srvVars, seqVars, subVars, rdVars, budgets>>

Range(s) == {s[i] : i \in DOMAIN s}
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(a, b) == IF a >= b THEN a ELSE b
Visible(t) == txState[t] = "visible"
Lsn(t) == CHOOSE i \in DOMAIN wal : wal[i] = t

TypeOK ==
    /\ txState \in [Txns -> {"running", "flushed", "visible"}]
    /\ wal \in Seq(Txns) /\ Len(wal) <= N
    /\ leaseFence \in Nat /\ leaseValid \in BOOLEAN
    /\ storedToken \in 0..N /\ storedMark \in 0..N /\ confirmed \in 0..N
    /\ log \in Seq(Txns) /\ Len(log) <= N
    /\ slotOwner \in Sequencers \cup {None}
    /\ seqState \in [Sequencers -> {"standby", "opening", "leading"}]
    /\ seqFence \in [Sequencers -> Nat]
    /\ decoded \in [Sequencers -> 0..N]
    /\ buf \in [Sequencers -> Seq(1..N)]
    /\ head \in [Sequencers -> 0..N]
    /\ latest \in [Sequencers -> 0..N]
    /\ window \in [Sequencers -> SUBSET Txns]
    /\ expect \in [Sequencers -> SUBSET Positions]
    /\ ackPending \in [Sequencers -> 0..N]
    /\ subPos \in 0..N /\ subFence \in Nat /\ subValid \in BOOLEAN
    /\ effects \in [Positions -> Nat]
    /\ rdState \in [Readers -> {"idle", "holding", "read", "handled", "unconfirmed"}]
    /\ rdFence \in [Readers -> Nat]
    /\ rdCursor \in [Readers -> 0..N]
    /\ rdCut \in [Readers -> 0..N]
    /\ rdPage \in [Readers -> SUBSET Positions]

Init ==
    /\ txState = [t \in Txns |-> "running"]
    /\ wal = <<>>
    /\ leaseFence = 0 /\ leaseValid = FALSE
    /\ storedToken = 0 /\ storedMark = 0
    /\ log = <<>>
    /\ confirmed = 0 /\ slotOwner = None
    /\ seqState = [s \in Sequencers |-> "standby"]
    /\ seqFence = [s \in Sequencers |-> 0]
    /\ decoded = [s \in Sequencers |-> 0]
    /\ buf = [s \in Sequencers |-> <<>>]
    /\ head = [s \in Sequencers |-> 0]
    /\ latest = [s \in Sequencers |-> 0]
    /\ window = [s \in Sequencers |-> {}]
    /\ expect = [s \in Sequencers |-> {}]
    /\ ackPending = [s \in Sequencers |-> 0]
    /\ subPos = 0 /\ subFence = 0 /\ subValid = FALSE
    /\ effects = [p \in Positions |-> 0]
    /\ rdState = [r \in Readers |-> "idle"]
    /\ rdFence = [r \in Readers |-> 0]
    /\ rdCursor = [r \in Readers |-> 0]
    /\ rdCut = [r \in Readers |-> 0]
    /\ rdPage = [r \in Readers |-> {}]
    /\ stalls = 0 /\ crashes = 0 /\ subStalls = 0 /\ rdCrashes = 0

-----------------------------------------------------------------------------
(* Writers. A commit is first flushed to WAL, where logical decoding can   *)
(* see it (RecordTransactionCommit, XLogFlush), and only later becomes     *)
(* visible to other sessions (ProcArrayEndTransaction): with synchronous   *)
(* replication, after the wait for the standbys. Commits become visible   *)
(* in any order, not in LSN order.                                         *)

Flush(t) ==
    /\ txState[t] = "running"
    /\ txState' = [txState EXCEPT ![t] = "flushed"]
    /\ wal' = Append(wal, t)
    /\ UNCHANGED <<srvVars, seqVars, subVars, rdVars, budgets>>

BecomeVisible(t) ==
    /\ txState[t] = "flushed"
    /\ txState' = [txState EXCEPT ![t] = "visible"]
    /\ UNCHANGED <<wal, srvVars, seqVars, subVars, rdVars, budgets>>

-----------------------------------------------------------------------------
(* Sequencer (sequencer.rs, lease.rs, log.rs, logical.rs).                 *)

\* A process's memory after it stops leading, crashes or restarts.
Forget(s) ==
    /\ seqState' = [seqState EXCEPT ![s] = "standby"]
    /\ decoded' = [decoded EXCEPT ![s] = 0]
    /\ buf' = [buf EXCEPT ![s] = <<>>]
    /\ head' = [head EXCEPT ![s] = 0]
    /\ latest' = [latest EXCEPT ![s] = 0]
    /\ window' = [window EXCEPT ![s] = {}]
    /\ expect' = [expect EXCEPT ![s] = {}]
    /\ ackPending' = [ackPending EXCEPT ![s] = 0]
    /\ UNCHANGED seqFence

\* Closing the source ends its walsender, which frees the slot.
CloseSlot(s) == slotOwner' = IF slotOwner = s THEN None ELSE slotOwner

\* UPDATE pges.sequencer SET fence = fence + 1, ... WHERE lease_until IS NULL OR lease_until < now().
Acquire(s) ==
    /\ seqState[s] = "standby"
    /\ ~leaseValid
    /\ leaseFence' = leaseFence + 1
    /\ leaseValid' = TRUE
    /\ seqFence' = [seqFence EXCEPT ![s] = leaseFence + 1]
    /\ seqState' = [seqState EXCEPT ![s] = "opening"]
    /\ UNCHANGED <<pgVars, storedToken, storedMark, log, confirmed, slotOwner>>
    /\ UNCHANGED <<decoded, buf, head, latest, window, expect, ackPending>>
    /\ UNCHANGED <<subVars, rdVars, budgets>>

\* Reads the stored token under the fence, opens the source (terminating the previous leader's walsender,
\* then START_REPLICATION from the token) and loads the log (Logs::load): the head, and the dedupe window
\* seeded with every row above the stored mark, which the source may replay.
Open(s) ==
    /\ seqState[s] = "opening"
    /\ seqFence[s] = leaseFence
    /\ slotOwner' = s
    /\ seqState' = [seqState EXCEPT ![s] = "leading"]
    /\ decoded' = [decoded EXCEPT ![s] = storedToken]
    /\ buf' = [buf EXCEPT ![s] = <<>>]
    /\ head' = [head EXCEPT ![s] = Max(Len(log), storedMark)]
    /\ latest' = [latest EXCEPT ![s] = storedToken]
    /\ window' = [window EXCEPT ![s] = {log[p] : p \in storedMark + 1..Len(log)}]
    /\ expect' = [expect EXCEPT ![s] = storedMark + 1..Len(log)]
    /\ ackPending' = [ackPending EXCEPT ![s] = 0]
    /\ UNCHANGED <<pgVars, leaseFence, leaseValid, storedToken, storedMark, log, confirmed>>
    /\ UNCHANGED <<seqFence, subVars, rdVars, budgets>>

\* The walsender sends the next flushed commit record. It does not wait for the commit to become visible.
Decode(s) ==
    /\ seqState[s] = "leading"
    /\ slotOwner = s
    /\ decoded[s] < Len(wal)
    /\ decoded' = [decoded EXCEPT ![s] = decoded[s] + 1]
    /\ buf' = [buf EXCEPT ![s] = Append(buf[s], decoded[s] + 1)]
    /\ UNCHANGED <<pgVars, srvVars, seqState, seqFence, head, latest, window, expect, ackPending>>
    /\ UNCHANGED <<subVars, rdVars, budgets>>

\* How many commits at the front of the buffer are visible (Pending::mark_visible).
VisiblePrefix(s) ==
    LET ok(k) == \A i \in 1..k : Visible(wal[buf[s][i]])
    IN  CHOOSE k \in 0..Len(buf[s]) : ok(k) /\ (k = Len(buf[s]) \/ ~ok(k + 1))

\* The coarse mark stored with a token (StoreLog::mark): the head, or just below the oldest row the
\* source may still replay.
MarkOf(e, h) == IF e = {} THEN h ELSE Min(e) - 1

\* One batch transaction: the fence check (SELECT ... FOR SHARE), the first k buffered commits
\* (Pending::take), their log rows, and the token if it is due. With VisibilityWait the source hands out
\* only the visible prefix (LogicalSource::until_visible). A commit already in the dedupe window gets no
\* new position. A fenced-out batch rolls back and the process stands down.
Batch(s) ==
    /\ seqState[s] = "leading"
    /\ buf[s] # <<>>
    /\ \E k \in 1..Len(buf[s]), persistNow \in BOOLEAN :
        /\ VisibilityWait => k <= VisiblePrefix(s)
        /\ IF seqFence[s] # leaseFence
           THEN /\ Forget(s)
                /\ CloseSlot(s)
                /\ UNCHANGED <<pgVars, leaseFence, leaseValid, storedToken, storedMark, log, confirmed>>
                /\ UNCHANGED <<subVars, rdVars, budgets>>
           ELSE LET taken  == SubSeq(buf[s], 1, k)
                    txs    == [i \in 1..k |-> wal[taken[i]]]
                    IsNew(t) == t \notin window[s]
                    fresh  == SelectSeq(txs, IsNew)
                    newLog == log \o fresh
                    replayed == {p \in expect[s] : log[p] \in Range(txs)}
                    newExpect == expect[s] \ replayed
                    token  == taken[k]
                IN  /\ log' = newLog
                    /\ head' = [head EXCEPT ![s] = Len(newLog)]
                    /\ window' = [window EXCEPT ![s] = window[s] \cup Range(txs)]
                    /\ buf' = [buf EXCEPT ![s] = SubSeq(buf[s], k + 1, Len(buf[s]))]
                    /\ latest' = [latest EXCEPT ![s] = token]
                    /\ expect' = [expect EXCEPT ![s] = newExpect]
                    /\ IF persistNow
                       THEN /\ storedToken' = token
                            /\ storedMark' = MarkOf(newExpect, Len(newLog))
                            /\ ackPending' = [ackPending EXCEPT ![s] = token]
                       ELSE UNCHANGED <<storedToken, storedMark, ackPending>>
                    /\ UNCHANGED <<pgVars, leaseFence, leaseValid, confirmed, slotOwner>>
                    /\ UNCHANGED <<seqState, seqFence, decoded, subVars, rdVars, budgets>>

\* Stores the token of the newest committed batch with the coarse mark, in a fenced transaction of its own.
Persist(s) ==
    /\ seqState[s] = "leading"
    /\ latest[s] # storedToken \/ MarkOf(expect[s], head[s]) # storedMark
    /\ IF seqFence[s] # leaseFence
       THEN /\ Forget(s)
            /\ CloseSlot(s)
            /\ UNCHANGED <<pgVars, leaseFence, leaseValid, storedToken, storedMark, log, confirmed>>
            /\ UNCHANGED <<subVars, rdVars, budgets>>
       ELSE /\ storedToken' = latest[s]
            /\ storedMark' = MarkOf(expect[s], head[s])
            /\ ackPending' = [ackPending EXCEPT ![s] = latest[s]]
            /\ UNCHANGED <<pgVars, leaseFence, leaseValid, log, confirmed, slotOwner>>
            /\ UNCHANGED <<seqState, seqFence, decoded, buf, head, latest, window, expect>>
            /\ UNCHANGED <<subVars, rdVars, budgets>>

\* After the token's transaction committed: confirm it to the slot (Source::ack). Only the walsender this
\* process started can confirm; a later leader terminated it.
Ack(s) ==
    /\ ackPending[s] # 0
    /\ slotOwner = s
    /\ confirmed' = Max(confirmed, ackPending[s])
    /\ ackPending' = [ackPending EXCEPT ![s] = 0]
    /\ UNCHANGED <<pgVars, leaseFence, leaseValid, storedToken, storedMark, log, slotOwner>>
    /\ UNCHANGED <<seqState, seqFence, decoded, buf, head, latest, window, expect>>
    /\ UNCHANGED <<subVars, rdVars, budgets>>

\* A renewal matched no row: another process took the lease. Stand down and close the source.
StandDown(s) ==
    /\ seqState[s] \in {"opening", "leading"}
    /\ seqFence[s] # leaseFence
    /\ Forget(s)
    /\ CloseSlot(s)
    /\ UNCHANGED <<pgVars, leaseFence, leaseValid, storedToken, storedMark, log, confirmed>>
    /\ UNCHANGED <<subVars, rdVars, budgets>>

\* A live leader loses its lease without knowing: it stalled past the TTL. It keeps its memory and fence;
\* the fence check stops its writes once another process acquires.
Stall ==
    /\ stalls < MaxStalls
    /\ leaseValid
    /\ leaseValid' = FALSE
    /\ stalls' = stalls + 1
    /\ UNCHANGED <<pgVars, leaseFence, storedToken, storedMark, log, confirmed, slotOwner>>
    /\ UNCHANGED <<seqVars, subVars, rdVars, crashes, subStalls, rdCrashes>>

\* Graceful shutdown: release the lease (lease_until = NULL) and close the source. Whether the token was
\* stored first is left to Persist.
Release(s) ==
    /\ stalls < MaxStalls
    /\ seqState[s] = "leading"
    /\ seqFence[s] = leaseFence
    /\ leaseValid' = FALSE
    /\ stalls' = stalls + 1
    /\ Forget(s)
    /\ CloseSlot(s)
    /\ UNCHANGED <<pgVars, leaseFence, storedToken, storedMark, log, confirmed>>
    /\ UNCHANGED <<subVars, rdVars, crashes, subStalls, rdCrashes>>

\* The process dies and restarts as a standby; its lease runs until it expires (Lapse).
Crash(s) ==
    /\ crashes < MaxCrashes
    /\ seqState[s] # "standby"
    /\ crashes' = crashes + 1
    /\ Forget(s)
    /\ CloseSlot(s)
    /\ UNCHANGED <<pgVars, leaseFence, leaseValid, storedToken, storedMark, log, confirmed>>
    /\ UNCHANGED <<subVars, rdVars, stalls, subStalls, rdCrashes>>

\* The lease of a holder that no longer runs under its fence expires after the TTL.
Lapse ==
    /\ leaseValid
    /\ ~\E s \in Sequencers : seqState[s] # "standby" /\ seqFence[s] = leaseFence
    /\ leaseValid' = FALSE
    /\ UNCHANGED <<pgVars, leaseFence, storedToken, storedMark, log, confirmed, slotOwner>>
    /\ UNCHANGED <<seqVars, subVars, rdVars, budgets>>

-----------------------------------------------------------------------------
(* Subscription (pges-subscribe: subscription/lease.rs, checkpoint.rs,     *)
(* deliver.rs, read.rs).                                                   *)

\* subscription/acquire.sql: take the lapsed lease, bump the fence, read the cursor.
SubAcquire(r) ==
    /\ rdState[r] = "idle"
    /\ ~subValid
    /\ subFence' = subFence + 1
    /\ subValid' = TRUE
    /\ rdState' = [rdState EXCEPT ![r] = "holding"]
    /\ rdFence' = [rdFence EXCEPT ![r] = subFence + 1]
    /\ rdCursor' = [rdCursor EXCEPT ![r] = subPos]
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subPos, effects, rdCut, rdPage, budgets>>

\* A page after the cursor, up to the head H (read/head.sql, read/log.sql), with the commits the read
\* finds. A row whose commit is not visible either ends the page below it, so it is read again
\* (read.rs, Read::Wait), or with ReaderSkipsMissing is skipped while the cursor moves past it. Any cut up to
\* that bound models the page size.
Read(r) ==
    /\ rdState[r] = "holding"
    /\ LET c == rdCursor[r]
           h == Len(log)
           waitBound == CHOOSE q \in c..Max(c, h) :
                            /\ \A p \in c + 1..q : Visible(log[p])
                            /\ (q = h \/ ~Visible(log[q + 1]))
           bound == IF ReaderSkipsMissing THEN h ELSE waitBound
       IN  \E cut \in c + 1..bound :
              /\ rdCut' = [rdCut EXCEPT ![r] = cut]
              /\ rdPage' = [rdPage EXCEPT ![r] = {p \in c + 1..cut : Visible(log[p])}]
              /\ rdState' = [rdState EXCEPT ![r] = "read"]
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subVars, rdFence, rdCursor, budgets>>

AddEffects(page) == effects' = [p \in Positions |-> IF p \in page THEN effects[p] + 1 ELSE effects[p]]

\* The outcome of a committed checkpoint: the instance learns the new cursor, or the COMMIT's reply is lost
\* and it must read the stored cursor again (CursorState::Unconfirmed).
Checkpointed(r) ==
    \E lost \in BOOLEAN :
        IF lost
        THEN /\ rdState' = [rdState EXCEPT ![r] = "unconfirmed"]
             /\ UNCHANGED rdCursor
        ELSE /\ rdState' = [rdState EXCEPT ![r] = "holding"]
             /\ rdCursor' = [rdCursor EXCEPT ![r] = rdCut[r]]

\* A refused checkpoint: lost lease (fence moved) or a cursor someone else moved.
Refused(r) ==
    /\ rdState' = [rdState EXCEPT ![r] = IF subFence = rdFence[r] THEN "unconfirmed" ELSE "idle"]
    /\ UNCHANGED rdCursor

\* run_pg: one transaction locks the row under the fence (subscription/hold.sql), runs the handler and moves
\* the cursor if it is still where the instance holds it (subscription/checkpoint_held.sql). Effects and
\* cursor commit together or not at all.
DeliverPg(r) ==
    /\ Delivery = "pg"
    /\ rdState[r] = "read"
    /\ IF subFence = rdFence[r] /\ subPos = rdCursor[r]
       THEN /\ AddEffects(rdPage[r])
            /\ subPos' = rdCut[r]
            /\ subValid' = TRUE
            /\ Checkpointed(r)
       ELSE /\ Refused(r)
            /\ UNCHANGED <<subPos, subValid, effects>>
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subFence, rdFence, rdCut, rdPage, budgets>>

\* run: the handler's effects happen outside the database ...
Handle(r) ==
    /\ Delivery = "run"
    /\ rdState[r] = "read"
    /\ AddEffects(rdPage[r])
    /\ rdState' = [rdState EXCEPT ![r] = "handled"]
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subPos, subFence, subValid>>
    /\ UNCHANGED <<rdFence, rdCursor, rdCut, rdPage, budgets>>

\* ... then the cursor moves in autocommit, fenced, if it is where the instance holds it
\* (subscription/checkpoint.sql).
Checkpoint(r) ==
    /\ rdState[r] = "handled"
    /\ IF subFence = rdFence[r] /\ subPos = rdCursor[r]
       THEN /\ subPos' = rdCut[r]
            /\ subValid' = TRUE
            /\ Checkpointed(r)
       ELSE /\ Refused(r)
            /\ UNCHANGED <<subPos, subValid>>
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subFence, effects, rdFence, rdCut, rdPage, budgets>>

\* subscription/cursor.sql: read the stored cursor under the fence, or stop holding.
Recheck(r) ==
    /\ rdState[r] = "unconfirmed"
    /\ IF subFence = rdFence[r]
       THEN /\ rdState' = [rdState EXCEPT ![r] = "holding"]
            /\ rdCursor' = [rdCursor EXCEPT ![r] = subPos]
       ELSE /\ rdState' = [rdState EXCEPT ![r] = "idle"]
            /\ UNCHANGED rdCursor
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subVars, rdFence, rdCut, rdPage, budgets>>

\* A renewal matched no row: the fence moved on.
SubStandDown(r) ==
    /\ rdState[r] = "holding"
    /\ subFence # rdFence[r]
    /\ rdState' = [rdState EXCEPT ![r] = "idle"]
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subVars, rdFence, rdCursor, rdCut, rdPage, budgets>>

\* A live holder loses its lease without knowing (a stall past the lease).
SubStall ==
    /\ subStalls < MaxSubStalls
    /\ subValid
    /\ subValid' = FALSE
    /\ subStalls' = subStalls + 1
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subPos, subFence, effects, rdVars>>
    /\ UNCHANGED <<stalls, crashes, rdCrashes>>

\* The instance dies; a run_pg transaction in flight rolls back, so nothing of it remains.
ReaderCrash(r) ==
    /\ rdCrashes < MaxReaderCrashes
    /\ rdState[r] # "idle"
    /\ rdCrashes' = rdCrashes + 1
    /\ rdState' = [rdState EXCEPT ![r] = "idle"]
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subVars, rdFence, rdCursor, rdCut, rdPage>>
    /\ UNCHANGED <<stalls, crashes, subStalls>>

\* The lease of a holder that no longer runs under its fence expires.
SubLapse ==
    /\ subValid
    /\ ~\E r \in Readers : rdState[r] # "idle" /\ rdFence[r] = subFence
    /\ subValid' = FALSE
    /\ UNCHANGED <<pgVars, srvVars, seqVars, subPos, subFence, effects, rdVars, budgets>>

-----------------------------------------------------------------------------

Next ==
    \/ \E t \in Txns : Flush(t) \/ BecomeVisible(t)
    \/ \E s \in Sequencers :
          \/ Acquire(s) \/ Open(s) \/ Decode(s) \/ Batch(s) \/ Persist(s) \/ Ack(s)
          \/ StandDown(s) \/ Release(s) \/ Crash(s)
    \/ Stall \/ Lapse
    \/ \E r \in Readers :
          \/ SubAcquire(r) \/ Read(r) \/ DeliverPg(r) \/ Handle(r) \/ Checkpoint(r)
          \/ Recheck(r) \/ SubStandDown(r) \/ ReaderCrash(r)
    \/ SubStall \/ SubLapse

\* Every step the system takes by itself is weakly fair; failures (Stall, Release, Crash, SubStall,
\* ReaderCrash) are not.
Fairness ==
    /\ \A t \in Txns : WF_vars(Flush(t)) /\ WF_vars(BecomeVisible(t))
    /\ \A s \in Sequencers :
          /\ WF_vars(Acquire(s)) /\ WF_vars(Open(s)) /\ WF_vars(Decode(s))
          /\ WF_vars(Batch(s)) /\ WF_vars(Persist(s)) /\ WF_vars(Ack(s)) /\ WF_vars(StandDown(s))
    /\ WF_vars(Lapse)
    /\ \A r \in Readers :
          /\ WF_vars(SubAcquire(r)) /\ WF_vars(Read(r)) /\ WF_vars(DeliverPg(r))
          /\ WF_vars(Handle(r)) /\ WF_vars(Checkpoint(r)) /\ WF_vars(Recheck(r))
          /\ WF_vars(SubStandDown(r))
    /\ WF_vars(SubLapse)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

\* Transactions, sequencers and readers are interchangeable; for safety checks only (not sound for liveness).
Symmetry == Permutations(Txns) \cup Permutations(Sequencers) \cup Permutations(Readers)

-----------------------------------------------------------------------------
(* Safety.                                                                 *)

\* Each commit has at most one position.
NoDuplicatePosition ==
    \A p, q \in 1..Len(log) : p # q => log[p] # log[q]

\* Positions follow commit-LSN order.
CommitOrder ==
    \A p, q \in 1..Len(log) : p < q => Lsn(log[p]) < Lsn(log[q])

\* The log is the WAL's commits in order, with no commit skipped: positions are gap-free in commit order.
LogIsWalPrefix ==
    /\ Len(log) <= Len(wal)
    /\ \A p \in 1..Len(log) : log[p] = wal[p]

\* Every commit at or below the stored token has a position: a restart from the token loses nothing.
TokenCovered ==
    \A i \in 1..storedToken : i <= Len(wal) /\ wal[i] \in Range(log)

\* The slot is never confirmed past the stored token (else SlotLost::Ahead halts the sequencer).
SlotNotAhead == confirmed <= storedToken

\* The commit of every log row is visible: a reader that sees position n can see the commit at n. This is
\* what the visibility wait guarantees on the sequencer's side.
LogCommitsVisible ==
    \A p \in 1..Len(log) : Visible(log[p])

\* No gap visible to a reader: the cursor never passes a position whose commit the reader did not see
\* committed-visible, so it never sees n + 1 without having seen n.
NoGap ==
    \A p \in 1..subPos : effects[p] >= 1

\* run_pg: every position at or below the cursor took effect exactly once, none above it.
ExactlyOnce ==
    Delivery = "pg" =>
        \A p \in Positions : effects[p] = IF p <= subPos THEN 1 ELSE 0

\* An instance's cursor is never ahead of the stored one.
CursorNotAhead ==
    \A r \in Readers : rdState[r] # "idle" /\ rdFence[r] = subFence => rdCursor[r] <= subPos

Safety ==
    /\ TypeOK /\ NoDuplicatePosition /\ CommitOrder /\ LogIsWalPrefix /\ TokenCovered /\ SlotNotAhead
    /\ NoGap /\ ExactlyOnce /\ CursorNotAhead

\* Action properties.
CheckpointMonotonic == [][subPos' >= subPos]_subPos
TokenMonotonic == [][storedToken' >= storedToken]_storedToken
LogAppendOnly == [][Len(log') >= Len(log) /\ SubSeq(log', 1, Len(log)) = log]_log

-----------------------------------------------------------------------------
(* Liveness, under FairSpec.                                               *)

\* Every flushed commit eventually gets a position.
EventuallySequenced ==
    \A t \in Txns : (txState[t] # "running") ~> (t \in Range(log))

\* The subscription eventually passes every commit.
EventuallyDelivered == <>(subPos = N)

=============================================================================

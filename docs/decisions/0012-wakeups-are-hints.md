# 12. Wake-ups are hints; the log is the truth

Status: accepted.

## Context

Subscribers should react to new events quickly without polling the log hard. Any role that can connect can send
a `NOTIFY` on any channel, with any payload. A network path can also go quiet without failing. A subscriber that
trusts a notice's content can spin on a forged position, or wait forever for a WAL position no replica reaches.

## Decision

- A waker only says that the log may have changed. The subscriber then reads the log and takes its positions
  from that read, never from a notice.
- Wakers come in several kinds: the sequencer's gRPC watch (the default), `LISTEN`/`NOTIFY`, an in-process
  channel, and polling. `Waker` is a public trait.
- Only the sequencer sends wake-ups to subscribers. Writers never notify subscribers.
- A notice wakes at most one waiting call, so a forged one costs one log read.
- A waker's WAL position is a hint too. If a replica has not replayed it, the subscriber lowers it to the
  primary's current WAL insert position.
- Every subscription reads the log after `max_idle` without a wake-up, whatever its waker. The default is 30 s.
- The gRPC watch protocol lives in its own crate, `pges-watch-proto`, as package `pges.watch.v1`. A shape change
  is a new package. The generated code is checked in.

## Consequences

- A lost, late or forged wake-up delays delivery by at most `max_idle`. It never loses or reorders events.
- Wake-ups add nothing to the write path. The sequencer sends them after each batch, merged per store.
- `pges-subscribe` does not depend on `pges-sequencer`. Clients in other languages generate code from the
  shipped proto file.
- Building the crates needs no `protoc` and no build script.
- A sequencer that is not leading answers the watch with `UNAVAILABLE`, so a client finds the leader by trying
  each endpoint.
- The `pges_watch_proto` crate root documents the wire compatibility rules.

## Alternatives

- Trusting notice positions: one forged notice made a subscription spin or stall until restart.
- Re-reading the log head for every notice before trusting it: one more round trip on every wake-up.

# 13. Payload frame and upcasting

Status: accepted.

## Context

Events outlive the code that wrote them. A store must keep reading old events after their Rust types change.
During a rolling deploy, a reader on old code must survive events from newer code. pges should not need a
typed column per event, and should allow more codecs later.

## Decision

- A commit's events are opaque bytes packed in a versioned frame. `commits.format` names the frame format;
  format 1 is a protobuf metadata header followed by each event's type id, schema version and data.
- `data` is the codec's output. JSON is the only codec. Type names are stored once per store in `event_types`
  and referenced by id.
- A type name never changes once written. Names starting with `$` are reserved for system events, such as
  `$stream-deleted`.
- Each event type has a schema version. Any change other than an added field with a default bumps it.
- Old events are never rewritten. They are upcast when decoded, one version at a time.
- Upcast chains are strict: an event at version N lists an upcaster for every version from 1 to N-1. To stop
  supporting an old version, its upcaster returns an error.
- Upcasters work on the codec's value, `serde_json::Value` for JSON.
- A type name or a schema version the code does not know decodes to `Decoded::Unknown`. `OnUnknown` chooses
  whether a reader skips it or fails; loading an aggregate fails by default.
- `write_version` and `downcast` let new code keep writing an older version until every reader can decode the
  new one.
- Snapshots carry their own state version (`Snapshotted::SNAPSHOT_VERSION`).

## Consequences

- An old version can never silently decode as unknown.
- A reader on old code skips or stops on newer events instead of misreading them.
- A new frame format or codec is additive: old rows keep their format number.
- `#[derive(Event)]` checks names, versions and upcast lists at compile time. The `pges::Event` docs hold the
  attribute rules and the serde attributes it accepts.
- A payload cannot be queried in SQL. Typed tables are read models.

## Alternatives

- Lenient upcasting, where a missing upcaster decodes as unknown: hides a forgotten upcaster.
- A typed column per event type: one table per type, and migrations for every event change.

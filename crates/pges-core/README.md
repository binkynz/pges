# pges-core

Core types for pges, an event store on PostgreSQL 18+. The crate does no IO. It defines what the other pges
crates exchange: ids, names, versions and positions, the `Event` and `Aggregate` traits, metadata, and the
payload frame and codecs. Its literal macros (`category!`, `store_name!`, `interval!`, `position!`,
`version!`, `non_empty!`) check their argument at compile time. Applications reach it as `pges::core` through
the [`pges`](https://docs.rs/pges) facade. Depend on it directly for code that shares these types without a
database, such as a crate of events used by several services.

## Features

- `json` (default): the JSON codec, `codec::json`.
- `otel`: W3C trace context from and to the current `tracing` span, through `tracing-opentelemetry`.

## Example

```rust
use pges_core::{category, stream, version};

let jobs = category!("jobs");
let job_id = stream::StreamId::new_v7();
let expected = version::ExpectedVersion::Exact(version!(3));

assert_eq!(jobs.as_str(), "jobs");
assert_ne!(job_id, stream::StreamId::new_v7());
assert!(category::CategoryName::new("Jobs").is_err());
assert_ne!(expected, version::ExpectedVersion::NoStream);
```

Reference: <https://docs.rs/pges-core>.

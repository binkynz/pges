# 2. SQL files and typed statements

Status: accepted.

## Context

Most statements name a store, a category or a partition, so their text is built at run time. sqlx's
compile-time macros cannot check such statements. A published crate using the macros would also have to ship
an offline query cache. Inline SQL strings scattered through Rust code are hard to review and easy to bind
wrongly.

## Decision

- Every statement is a file, `crates/<crate>/sql/<group>/<name>.sql`, loaded with `include_str!`. It starts
  with a `--` header: what it does, its `$n` parameters, and why it has that shape.
- A statement is rendered from typed placeholder values only: `StoreName`, `CategoryName`, `CategoryId`,
  `Ident`, `Literal` and `SnapshotName`. Every other value is a bind parameter.
- Each crate registers its statements in a hidden `sql::statement` module. A query is declared with
  `typed_query!`, which generates its `Params` and `Row` types. A call site can bind and read only those types.
- Each crate's `tests/statement.rs` checks the registry against PostgreSQL 18 with `pges_testing::statement`.
  It compares parameter types, column types and nullability, and runs every DDL statement in a real scenario.
- Lints in the same tests reject inline SQL and untyped binds or reads in `src/`.

## Consequences

- A wrong Rust type for a parameter or a column does not compile, or fails the describe test.
- The SQL file header is the reference for a statement. [schema.md](../schema.md) indexes the files and does
  not repeat them.
- Headers are dropped at render, so reasoning never reaches the server. Comments stay out of the SQL body.
- A forgotten placeholder value is caught only when the statement runs. Some test must run each call site.
- Replication commands are not SQL. They stay in `pges-replication`'s Rust code.
- The registry is `#[doc(hidden)]` and not a stable API. Workspace crates share it, which is one reason they
  are released together with exact versions.
- AGENTS.md ("SQL") holds the steps for adding a statement.

## Alternatives

- sqlx `query!` macros: cannot check interpolated identifiers, and need a shipped offline cache.
- SQL as Rust string constants: no file headers, and nothing ties the text to its types.

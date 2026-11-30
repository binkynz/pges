//! Runs every example, so `cargo test` keeps them working. Each example file is compiled here as a module
//! and its `run` function is called; its `main` is unused.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[allow(dead_code)]
#[path = "../examples/backfill.rs"]
mod backfill;
#[allow(dead_code)]
#[path = "../examples/commands.rs"]
mod commands;
#[allow(dead_code)]
#[path = "../examples/metadata.rs"]
mod metadata;
#[allow(dead_code)]
#[path = "../examples/outbox.rs"]
mod outbox;
#[allow(dead_code)]
#[path = "../examples/projections.rs"]
mod projections;
#[allow(dead_code)]
#[path = "../examples/quickstart.rs"]
mod quickstart;
#[allow(dead_code)]
#[path = "../examples/sequencer.rs"]
mod sequencer;
#[allow(dead_code)]
#[path = "../examples/sharded.rs"]
mod sharded;
#[allow(dead_code)]
#[path = "../examples/uniqueness.rs"]
mod uniqueness;
#[allow(dead_code)]
#[path = "../examples/unit_of_work.rs"]
mod unit_of_work;

#[tokio::test(flavor = "multi_thread")]
async fn quickstart_runs() -> anyhow::Result<()> {
    quickstart::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_runs() -> anyhow::Result<()> {
    commands::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn uniqueness_runs() -> anyhow::Result<()> {
    uniqueness::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn unit_of_work_runs() -> anyhow::Result<()> {
    unit_of_work::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn projections_runs() -> anyhow::Result<()> {
    projections::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn sharded_runs() -> anyhow::Result<()> {
    sharded::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn backfill_runs() -> anyhow::Result<()> {
    backfill::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn sequencer_runs() -> anyhow::Result<()> {
    sequencer::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_runs() -> anyhow::Result<()> {
    metadata::run().await
}

#[tokio::test(flavor = "multi_thread")]
async fn outbox_runs() -> anyhow::Result<()> {
    outbox::run().await
}

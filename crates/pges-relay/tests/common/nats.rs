//! A NATS server with JetStream in a reused container, and JetStream streams of a test's own.

use std::time::Duration;

use anyhow::{Context as _, Result};
use async_nats::jetstream;
use testcontainers::{
    GenericImage, ImageExt, ReuseDirective,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use uuid::Uuid;

const IMAGE: &str = "nats";
const TAG: &str = "2.12.1-alpine";
const CONTAINER_NAME: &str = "pges-test-nats";
const CLIENT_PORT: u16 = 4222;

static SERVER: OnceCell<String> = OnceCell::const_new();

/// The shared NATS server with JetStream, a container started on first use and reused across runs, like
/// pges-testing's PostgreSQL one. `PGES_TEST_CPUSET` pins it to those CPUs. Remove it with
/// `docker rm -f pges-test-nats`.
pub async fn server() -> Result<&'static str> {
    let url = SERVER
        .get_or_try_init(|| async {
            let cpuset = std::env::var(pges_testing::toxiproxy::ENV_CPUSET).ok();
            let container = GenericImage::new(IMAGE, TAG)
                .with_exposed_port(CLIENT_PORT.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Server is ready"))
                .with_cmd(["nats-server", "-js"])
                .with_container_name(CONTAINER_NAME)
                .with_reuse(ReuseDirective::Always)
                .with_host_config_modifier(move |config| {
                    if let Some(cpuset) = &cpuset {
                        config.cpuset_cpus = Some(cpuset.clone());
                    }
                })
                .start()
                .await
                .context("starting the NATS container (is Docker running?)")?;
            let host = container.get_host().await?;
            let port = container.get_host_port_ipv4(CLIENT_PORT).await?;
            // Reused containers are never stopped by testcontainers; leaking the handle keeps it that way.
            std::mem::forget(container);
            anyhow::Ok(format!("nats://{host}:{port}"))
        })
        .await?;

    Ok(url)
}

/// A JetStream context on a new connection to [`server`].
pub async fn jetstream() -> Result<jetstream::Context> {
    let client = async_nats::connect(server().await?).await?;

    Ok(jetstream::new(client))
}

/// A JetStream stream of the test's own, capturing `{prefix}.>`. Delete it with [`TestStream::delete`].
pub struct TestStream {
    pub js: jetstream::Context,
    pub name: String,
    pub prefix: pges_relay::nats::SubjectPrefix,
}

impl TestStream {
    /// A new in-memory stream whose server-side dedupe of `Nats-Msg-Id` lasts `duplicate_window`.
    pub async fn new(duplicate_window: Duration) -> Result<Self> {
        let js = jetstream().await?;
        let id = Uuid::now_v7().simple().to_string();
        let (name, prefix) = (format!("t_{id}"), format!("t{id}"));
        js.create_stream(jetstream::stream::Config {
            name: name.clone(),
            subjects: vec![format!("{prefix}.>")],
            storage: jetstream::stream::StorageType::Memory,
            duplicate_window,
            ..Default::default()
        })
        .await?;

        Ok(Self {
            js,
            name,
            prefix: pges_relay::nats::SubjectPrefix::parse(prefix)?,
        })
    }

    /// Every message stored so far, in stream order.
    pub async fn messages(&self) -> Result<Vec<jetstream::message::StreamMessage>> {
        let mut stream = self.js.get_stream(&self.name).await?;
        let count = stream.info().await?.state.messages;
        let mut messages = Vec::new();
        for sequence in 1..=count {
            messages.push(stream.get_raw_message(sequence).await?);
        }

        Ok(messages)
    }

    pub async fn delete(self) -> Result<()> {
        self.js.delete_stream(&self.name).await?;

        Ok(())
    }
}

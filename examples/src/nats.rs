//! A NATS server with JetStream for the relay example, and a JetStream stream to publish to.

use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::jetstream;
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use uuid::Uuid;

/// Names a NATS server with JetStream to use, when it is set. Without it, a Docker container runs one.
pub const ENV_NATS_URL: &str = "NATS_URL";

const IMAGE: &str = "nats";
const TAG: &str = "2.12.1-alpine";
const CONTAINER_NAME: &str = "pges-test-nats";
const CLIENT_PORT: u16 = 4222;

/// How long the stream remembers message ids, so the server drops a republished copy.
pub const DUPLICATE_WINDOW: Duration = Duration::from_secs(120);

static SERVER: OnceCell<String> = OnceCell::const_new();

/// The URL of a NATS server with JetStream: `NATS_URL`, or else a container that starts on first use and
/// stays for later runs. `PGES_TEST_CPUSET` pins it to those CPUs. Remove it with
/// `docker rm -f pges-test-nats`.
pub async fn server() -> Result<&'static str> {
    let url = SERVER
        .get_or_try_init(|| async {
            if let Ok(url) = std::env::var(ENV_NATS_URL) {
                return Ok(url);
            }
            let cpuset = std::env::var(pges_testing::toxiproxy::ENV_CPUSET).ok();
            let container = GenericImage::new(IMAGE, TAG)
                .with_exposed_port(CLIENT_PORT.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Server is ready"))
                .with_cmd(["nats-server", "-js"])
                .with_container_name(CONTAINER_NAME)
                .with_reuse(testcontainers::ReuseDirective::Always)
                .with_host_config_modifier(move |config| {
                    if let Some(cpuset) = &cpuset {
                        config.cpuset_cpus = Some(cpuset.clone());
                    }
                })
                .start()
                .await
                .context("starting the NATS container (is Docker running? or set NATS_URL)")?;
            let host = container.get_host().await?;
            let port = container.get_host_port_ipv4(CLIENT_PORT).await?;
            // A reused container is never stopped by testcontainers; leaking the handle keeps it that way.
            std::mem::forget(container);
            anyhow::Ok(format!("nats://{host}:{port}"))
        })
        .await?;

    Ok(url)
}

/// A JetStream stream for one run, capturing `{prefix}.>`. Delete it with [`Topic::delete`].
pub struct Topic {
    /// JetStream on a connection to the server.
    pub js: jetstream::Context,
    /// The JetStream stream's name.
    pub name: String,
    /// The subject prefix the relay publishes under.
    pub prefix: String,
}

impl Topic {
    /// Creates an in-memory stream with a name and prefix of its own. The relay creates no streams, so
    /// whoever runs it does: a deployment does this once, with the stream's real storage and retention.
    pub async fn create() -> Result<Self> {
        let client = async_nats::connect(server().await?).await?;
        let js = jetstream::new(client);
        let id = Uuid::now_v7().simple().to_string();
        let (name, prefix) = (format!("ex_{id}"), format!("ex{id}"));
        js.create_stream(jetstream::stream::Config {
            name: name.clone(),
            subjects: vec![format!("{prefix}.>")],
            storage: jetstream::stream::StorageType::Memory,
            duplicate_window: DUPLICATE_WINDOW,
            ..Default::default()
        })
        .await?;

        Ok(Self { js, name, prefix })
    }

    /// Every message stored so far, in stream order.
    pub async fn messages(&self) -> Result<Vec<jetstream::message::StreamMessage>> {
        let mut stream = self.js.get_stream(&self.name).await?;
        let last = stream.info().await?.state.last_sequence;
        let mut messages = Vec::new();
        for sequence in 1..=last {
            messages.push(stream.get_raw_message(sequence).await?);
        }

        Ok(messages)
    }

    /// Deletes the JetStream stream.
    pub async fn delete(self) -> Result<()> {
        self.js.delete_stream(&self.name).await?;
        Ok(())
    }
}

//! Network faults from [Toxiproxy](https://github.com/Shopify/toxiproxy): latency, connections reset or cut
//! after some bytes, bandwidth limits, on a real TCP path.
//!
//! [`ToxicProxy::start`] creates a proxy to the test server on the shared Toxiproxy server, a Docker
//! container started on first use (`ghcr.io/shopify/toxiproxy`, host network, reused across runs like the
//! PostgreSQL one). Tests connect through [`ToxicProxy::url`] and add [`Toxic`]s while they run; a toxic
//! applies to open and new connections until it is removed. Dropping the proxy deletes it, which closes every
//! connection through it.
//!
//! The container reaches the server through an in-process [`crate::proxy::Proxy`] on `127.0.0.1`, so the
//! local cluster's unix socket works too. It needs Docker on Linux (host networking), whatever the test
//! server's backend. `PGES_TEST_CPUSET` (a `docker --cpuset-cpus` value) pins the container to those CPUs.
//! Remove it with `docker rm -f pges-test-toxiproxy`.
//!
//! ```no_run
//! # async fn example() -> anyhow::Result<()> {
//! use pges_testing::toxiproxy;
//!
//! let db = pges_testing::TestDb::new().await?;
//! let proxy = toxiproxy::ToxicProxy::start(pges_testing::server().await?).await?;
//! let pool = sqlx::postgres::PgPoolOptions::new().connect(&proxy.url(&db)?).await?;
//!
//! let slow = proxy
//!     .add(toxiproxy::Toxic::Latency {
//!         stream: toxiproxy::Stream::Downstream,
//!         latency: std::time::Duration::from_millis(50),
//!         jitter: std::time::Duration::from_millis(10),
//!     })
//!     .await?;
//! // ... statements on `pool` now take 50 ms longer ...
//! proxy.remove(&slow).await?;
//! # Ok(())
//! # }
//! ```

use std::{
    io::{Read as _, Write as _},
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use testcontainers::{GenericImage, ImageExt, ReuseDirective, runners::AsyncRunner};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::OnceCell,
};

use crate::{Server, TestDb, proxy};

/// Pins the Toxiproxy container to these CPUs (`docker --cpuset-cpus`), on a shared machine.
pub const ENV_CPUSET: &str = "PGES_TEST_CPUSET";
const CONTAINER_NAME: &str = "pges-test-toxiproxy";
const IMAGE: &str = "ghcr.io/shopify/toxiproxy";
const TAG: &str = "2.12.0";
/// The API port on the host network; an unusual one, as host networking shares the host's ports.
const API_PORT: u16 = 18474;
/// How long the container may take to answer its API after it starts.
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const READY_POLL: Duration = Duration::from_millis(50);
/// How long one API request may take; the server answers at once, so a longer wait means it is stuck.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

static SERVER: OnceCell<Api> = OnceCell::const_new();

/// A proxy on the shared Toxiproxy server. Dropping it deletes it, closing every connection through it.
pub struct ToxicProxy {
    api: Api,
    name: String,
    addr: SocketAddr,
    /// Forwards from `127.0.0.1` to the test server, which may listen on a unix socket only.
    _bridge: Option<proxy::Proxy>,
}

impl ToxicProxy {
    /// Creates a proxy to `server` on a free local port, starting the Toxiproxy container if needed.
    pub async fn start(server: &Server) -> Result<Self> {
        let bridge = proxy::Proxy::start(server).await?;
        let mut proxy = Self::to(bridge.addr()).await?;
        proxy._bridge = Some(bridge);
        Ok(proxy)
    }

    /// Creates a proxy to any TCP address on this host, such as a gRPC server. [`ToxicProxy::url`] makes no
    /// sense for it; connect to [`ToxicProxy::addr`].
    pub async fn to(upstream: SocketAddr) -> Result<Self> {
        let api = *SERVER.get_or_try_init(start_server).await?;
        let name = format!("t_{}", uuid::Uuid::now_v7().simple());
        let created = api
            .request(
                "POST",
                "/proxies",
                Some(json!({
                    "name": name,
                    "listen": format!("{}:0", Ipv4Addr::LOCALHOST),
                    "upstream": upstream.to_string(),
                })),
            )
            .await?;
        let addr = created["listen"]
            .as_str()
            .context("the created proxy has no listen address")?
            .parse()
            .context("the created proxy's listen address")?;

        Ok(Self {
            api,
            name,
            addr,
            _bridge: None,
        })
    }

    /// The address the proxy listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// A URL for `db` through the proxy, with the user of the server URL.
    pub fn url(&self, db: &TestDb) -> Result<String> {
        proxy::url_through(self.addr, db)
    }

    /// Adds `toxic` to every connection, open and new, until [`ToxicProxy::remove`]. Returns its name.
    pub async fn add(&self, toxic: Toxic) -> Result<ToxicName> {
        let name = ToxicName(format!("x_{}", uuid::Uuid::now_v7().simple()));
        let (kind, stream, attributes) = toxic.parts();
        self.api
            .request(
                "POST",
                &format!("/proxies/{}/toxics", self.name),
                Some(json!({
                    "name": name.0,
                    "type": kind,
                    "stream": stream.as_str(),
                    "toxicity": 1.0,
                    "attributes": attributes,
                })),
            )
            .await?;
        Ok(name)
    }

    /// Removes a toxic [`ToxicProxy::add`] added. Data it held back flows on.
    pub async fn remove(&self, toxic: &ToxicName) -> Result<()> {
        self.api
            .request(
                "DELETE",
                &format!("/proxies/{}/toxics/{}", self.name, toxic.0),
                None,
            )
            .await?;
        Ok(())
    }

    /// Closes every connection through the proxy and refuses new ones, until [`ToxicProxy::enable`].
    pub async fn disable(&self) -> Result<()> {
        self.api
            .request(
                "POST",
                &format!("/proxies/{}", self.name),
                Some(json!({ "enabled": false })),
            )
            .await?;
        Ok(())
    }

    /// Accepts connections again after [`ToxicProxy::disable`].
    pub async fn enable(&self) -> Result<()> {
        self.api
            .request(
                "POST",
                &format!("/proxies/{}", self.name),
                Some(json!({ "enabled": true })),
            )
            .await?;
        Ok(())
    }
}

impl Drop for ToxicProxy {
    fn drop(&mut self) {
        if let Err(error) = self
            .api
            .request_blocking("DELETE", &format!("/proxies/{}", self.name))
        {
            eprintln!("pges-testing: deleting toxiproxy {}: {error:#}", self.name);
        }
    }
}

impl std::fmt::Debug for ToxicProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToxicProxy")
            .field("name", &self.name)
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

/// The name of a toxic on a [`ToxicProxy`], to remove it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToxicName(String);

/// Which way the bytes a [`Toxic`] acts on go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Stream {
    /// From the client to the server.
    Upstream,
    /// From the server to the client.
    Downstream,
}

impl Stream {
    fn as_str(self) -> &'static str {
        match self {
            Self::Upstream => "upstream",
            Self::Downstream => "downstream",
        }
    }
}

/// A network fault, Toxiproxy's toxics.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Toxic {
    /// Delays each chunk of data by `latency`, give or take up to `jitter`.
    Latency {
        /// The bytes it delays.
        stream: Stream,
        /// The delay.
        latency: Duration,
        /// The most the delay varies, either way.
        jitter: Duration,
    },
    /// Passes `bytes` more bytes on each connection, then closes it.
    LimitData {
        /// The bytes it counts.
        stream: Stream,
        /// How many bytes pass before the connection closes.
        bytes: u64,
    },
    /// Resets each connection (a TCP RST) once `after` passed without data, or at once when it is zero.
    ResetPeer {
        /// The bytes it watches.
        stream: Stream,
        /// How long to wait for data before the reset.
        after: Duration,
    },
    /// Stops all data, and closes the connection after `after`; zero holds it until the toxic is removed.
    Timeout {
        /// The bytes it stops.
        stream: Stream,
        /// When the connection closes.
        after: Duration,
    },
    /// Limits the rate to `kilobytes_per_second`.
    Bandwidth {
        /// The bytes it limits.
        stream: Stream,
        /// The rate.
        kilobytes_per_second: u64,
    },
}

impl Toxic {
    fn parts(&self) -> (&'static str, Stream, serde_json::Value) {
        let millis = |duration: &Duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        match self {
            Self::Latency {
                stream,
                latency,
                jitter,
            } => (
                "latency",
                *stream,
                json!({ "latency": millis(latency), "jitter": millis(jitter) }),
            ),
            Self::LimitData { stream, bytes } => ("limit_data", *stream, json!({ "bytes": bytes })),
            Self::ResetPeer { stream, after } => {
                ("reset_peer", *stream, json!({ "timeout": millis(after) }))
            }
            Self::Timeout { stream, after } => {
                ("timeout", *stream, json!({ "timeout": millis(after) }))
            }
            Self::Bandwidth {
                stream,
                kilobytes_per_second,
            } => (
                "bandwidth",
                *stream,
                json!({ "rate": kilobytes_per_second }),
            ),
        }
    }
}

/// The Toxiproxy server's HTTP API.
#[derive(Debug, Clone, Copy)]
struct Api {
    addr: SocketAddr,
}

/// Starts the shared Toxiproxy container, or finds it running, and waits for its API.
async fn start_server() -> Result<Api> {
    let cpuset = std::env::var(ENV_CPUSET).ok();
    let container = GenericImage::new(IMAGE, TAG)
        .with_network("host")
        .with_cmd(["-host", "127.0.0.1", "-port", &API_PORT.to_string()])
        .with_container_name(CONTAINER_NAME)
        .with_reuse(ReuseDirective::Always)
        .with_host_config_modifier(move |config| {
            if let Some(cpuset) = &cpuset {
                config.cpuset_cpus = Some(cpuset.clone());
            }
        })
        .start()
        .await
        .context("starting the Toxiproxy container (is Docker running?)")?;
    // Reused containers are never stopped by testcontainers; leaking the handle keeps it that way.
    std::mem::forget(container);

    let api = Api {
        addr: SocketAddr::from((Ipv4Addr::LOCALHOST, API_PORT)),
    };
    let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
    loop {
        match api.request("GET", "/version", None).await {
            Ok(_) => return Ok(api),
            Err(error) if tokio::time::Instant::now() >= deadline => {
                return Err(error).context("the Toxiproxy API never answered");
            }
            Err(_) => tokio::time::sleep(READY_POLL).await,
        }
    }
}

impl Api {
    /// One HTTP/1.1 request; fails unless the status is 2xx. Returns the JSON body, or `Null` when empty.
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let exchange = async {
            let mut stream = TcpStream::connect(self.addr)
                .await
                .context("connecting to the Toxiproxy API")?;
            stream
                .write_all(http_request(method, path, &body).as_bytes())
                .await?;
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await?;
            anyhow::Ok(response)
        };
        let response = tokio::time::timeout(REQUEST_TIMEOUT, exchange)
            .await
            .with_context(|| format!("{method} {path}: no answer from the Toxiproxy API"))??;

        parse_response(method, path, &response)
    }

    /// [`Api::request`] without a body, blocking, for `Drop`.
    fn request_blocking(&self, method: &str, path: &str) -> Result<serde_json::Value> {
        let mut stream = std::net::TcpStream::connect_timeout(&self.addr, REQUEST_TIMEOUT)
            .context("connecting to the Toxiproxy API")?;
        stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
        stream.write_all(http_request(method, path, "").as_bytes())?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response)?;

        parse_response(method, path, &response)
    }
}

fn http_request(method: &str, path: &str, body: &str) -> String {
    format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

fn parse_response(method: &str, path: &str, response: &[u8]) -> Result<serde_json::Value> {
    let response = String::from_utf8_lossy(response);
    let Some((head, body)) = response.split_once("\r\n\r\n") else {
        bail!("{method} {path}: no HTTP response");
    };
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .with_context(|| format!("{method} {path}: no status in {head:?}"))?;
    ensure!(
        (200..300).contains(&status),
        "{method} {path}: HTTP {status}: {body}"
    );
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        dechunk(body)
    } else {
        body.to_owned()
    };
    if body.trim().is_empty() {
        return Ok(serde_json::Value::Null);
    }

    serde_json::from_str(&body).with_context(|| format!("{method} {path}: {body}"))
}

/// The body of a chunked HTTP response.
fn dechunk(mut body: &str) -> String {
    let mut out = String::new();
    while let Some((size, rest)) = body.split_once("\r\n") {
        let Ok(size) = usize::from_str_radix(size.trim(), 16) else {
            break;
        };
        if size == 0 || rest.len() < size {
            break;
        }
        out.push_str(&rest[..size]);
        body = rest[size..].trim_start_matches("\r\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses_are_parsed() {
        let plain = b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\n\r\n{\"listen\":\"127.0.0.1:1\"}";
        assert_eq!(
            parse_response("POST", "/proxies", plain).unwrap()["listen"],
            "127.0.0.1:1"
        );
        let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n{\"a\":\r\n2\r\n1}\r\n0\r\n\r\n";
        assert_eq!(parse_response("GET", "/x", chunked).unwrap()["a"], 1);
        let empty = b"HTTP/1.1 204 No Content\r\n\r\n";
        assert!(parse_response("DELETE", "/x", empty).unwrap().is_null());
        let failed = b"HTTP/1.1 409 Conflict\r\n\r\n{\"error\":\"exists\"}";
        assert!(parse_response("POST", "/x", failed).is_err());
    }
}

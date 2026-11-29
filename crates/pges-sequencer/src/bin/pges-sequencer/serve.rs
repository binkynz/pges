//! The gRPC watch server's options, and serving it.

#[cfg(feature = "watch-grpc-tls")]
use std::path::PathBuf;
use std::{net::SocketAddr, num::NonZeroUsize};

use clap::error::ErrorKind;

use pges_core::non_empty;
use pges_sequencer::{grpc, watch};

use crate::cli;

/// The gRPC watch server's options.
#[derive(Debug, clap::Args)]
pub(crate) struct Grpc {
    /// Serve the gRPC watch (pges.watch.v1.Watch) on this address, for example `0.0.0.0:50051`, or on every
    /// address a host name resolves to, for example `localhost:50051`.
    #[arg(long, env = "PGES_GRPC_LISTEN", value_parser = listen_address)]
    pub(crate) grpc_listen: Option<ListenAddress>,

    /// Most gRPC watch streams open at once; more are refused with RESOURCE_EXHAUSTED. Default: 10000.
    #[arg(long, env = "PGES_GRPC_MAX_STREAMS")]
    grpc_max_streams: Option<NonZeroUsize>,

    #[cfg(feature = "watch-grpc-tls")]
    #[command(flatten)]
    tls: GrpcTls,
}

/// The gRPC watch server's TLS files.
#[cfg(feature = "watch-grpc-tls")]
#[derive(Debug, clap::Args)]
pub(crate) struct GrpcTls {
    /// The gRPC watch's certificate chain, a PEM file. With --grpc-tls-key, the watch is served over TLS.
    #[arg(long, env = "PGES_GRPC_TLS_CERT", requires = "grpc_tls_key")]
    grpc_tls_cert: Option<PathBuf>,

    /// The private key of --grpc-tls-cert, a PEM file.
    #[arg(
        long,
        env = "PGES_GRPC_TLS_KEY",
        requires = "grpc_tls_cert",
        hide_env_values = true
    )]
    grpc_tls_key: Option<PathBuf>,

    /// Require every gRPC client to present a certificate signed by this CA, a PEM file (mutual TLS).
    #[arg(long, env = "PGES_GRPC_TLS_CLIENT_CA", requires = "grpc_tls_cert")]
    grpc_tls_client_ca: Option<PathBuf>,
}

/// The gRPC watch server's address and settings.
#[derive(Debug)]
pub(crate) struct GrpcPlan {
    pub(crate) listen: ListenAddress,
    pub(crate) config: grpc::WatchConfig,
}

/// `--grpc-listen`: a socket address, or a host name and a port, resolved when the server starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListenAddress(pub(crate) String);

impl GrpcPlan {
    /// `None` without `--grpc-listen`; the gRPC options need it.
    pub(crate) fn new(args: &Grpc) -> Result<Option<Self>, clap::Error> {
        let mut config = grpc::WatchConfig::default();
        if let Some(max_streams) = args.grpc_max_streams {
            config.max_streams = max_streams;
        }
        #[cfg(feature = "watch-grpc-tls")]
        {
            config.tls = server_tls(&args.tls)?;
        }

        let Some(listen) = args.grpc_listen.clone() else {
            if args.grpc_max_streams.is_some() {
                return Err(cli::usage_error(
                    ErrorKind::MissingRequiredArgument,
                    "--grpc-max-streams needs --grpc-listen",
                ));
            }
            #[cfg(feature = "watch-grpc-tls")]
            if config.tls.is_some() {
                return Err(cli::usage_error(
                    ErrorKind::MissingRequiredArgument,
                    "--grpc-tls-cert and --grpc-tls-key need --grpc-listen",
                ));
            }
            return Ok(None);
        };

        Ok(Some(Self { listen, config }))
    }
}

/// Reads and checks the TLS files, so a missing or invalid one exits with status 2 before anything connects.
#[cfg(feature = "watch-grpc-tls")]
fn server_tls(args: &GrpcTls) -> Result<Option<grpc::ServerTls>, clap::Error> {
    let (Some(cert), Some(key)) = (&args.grpc_tls_cert, &args.grpc_tls_key) else {
        return Ok(None);
    };
    let read = |path: &PathBuf| {
        std::fs::read(path).map_err(|error| {
            cli::usage_error(
                ErrorKind::Io,
                format!("cannot read {}: {error}", path.display()),
            )
        })
    };
    let invalid = |error: pges_core::tls::TlsError| {
        cli::usage_error(
            ErrorKind::InvalidValue,
            format!("the gRPC watch's TLS files cannot be used: {error}"),
        )
    };

    let tls = grpc::ServerTls::new(read(cert)?, read(key)?).map_err(invalid)?;
    match &args.grpc_tls_client_ca {
        Some(ca) => Ok(Some(tls.client_ca(read(ca)?).map_err(invalid)?)),
        None => Ok(Some(tls)),
    }
}

/// The gRPC watch server, running on a task.
pub(crate) struct GrpcServer {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), grpc::ServeError>>,
}

impl GrpcServer {
    /// Stops the server once the sequencer has stopped, so open streams have already ended.
    pub(crate) async fn stop(self) -> Result<(), Box<dyn std::error::Error>> {
        let _ = self.stop.send(());

        Ok(self.task.await??)
    }
}

/// Starts serving the gRPC watch on every address `--grpc-listen` resolves to. The receiver resolves when the
/// server stops on its own.
pub(crate) async fn start(
    watch: watch::Watch,
    plan: GrpcPlan,
) -> Result<(GrpcServer, tokio::sync::oneshot::Receiver<()>), Box<dyn std::error::Error>> {
    let listeners = bind_all(&plan.listen).await?;
    #[cfg(feature = "watch-grpc-tls")]
    let tls = plan.config.tls.is_some();
    #[cfg(not(feature = "watch-grpc-tls"))]
    let tls = false;
    for listener in listeners.iter() {
        tracing::info!(
            target: crate::LOG_TARGET,
            addr = %listener.local_addr()?,
            tls,
            "serving the gRPC watch",
        );
    }
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (ended, ended_rx) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let served = grpc::WatchService::with_config(watch, plan.config)
            .serve_all(listeners, async {
                let _ = stopped.await;
            })
            .await;
        let _ = ended.send(());
        served
    });

    Ok((GrpcServer { stop, task }, ended_rx))
}

/// Binds every address `listen` resolves to. An address this host does not have (`::1` without IPv6, say)
/// is skipped with a warning; any other failure, or no address bound, fails.
async fn bind_all(
    listen: &ListenAddress,
) -> Result<non_empty::NonEmpty<tokio::net::TcpListener>, Box<dyn std::error::Error>> {
    let mut addrs: Vec<SocketAddr> = tokio::net::lookup_host(listen.0.as_str())
        .await
        .map_err(|error| format!("--grpc-listen {}: {error}", listen.0))?
        .collect();
    addrs.sort();
    addrs.dedup();

    let mut listeners = Vec::with_capacity(addrs.len());
    for addr in addrs {
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => listeners.push(listener),
            Err(error) if error.kind() == std::io::ErrorKind::AddrNotAvailable => {
                tracing::warn!(
                    target: crate::LOG_TARGET,
                    %addr,
                    error = &error as &dyn std::error::Error,
                    "cannot serve the gRPC watch on this address; skipped",
                );
            }
            Err(error) => {
                return Err(format!("--grpc-listen {} ({addr}): {error}", listen.0).into());
            }
        }
    }

    non_empty::NonEmpty::try_from(listeners)
        .map_err(|_| format!("--grpc-listen {}: no address could be bound", listen.0).into())
}

/// `0.0.0.0:50051`, `[::1]:50051` or `localhost:50051`: a socket address, or a host name and a port.
pub(crate) fn listen_address(text: &str) -> Result<ListenAddress, String> {
    if text.parse::<SocketAddr>().is_ok() {
        return Ok(ListenAddress(text.to_owned()));
    }

    let Some((host, port)) = text.rsplit_once(':') else {
        return Err(format!("{text:?} has no port (host:port)"));
    };
    if port.parse::<u16>().is_err() {
        return Err(format!("{text:?}: {port:?} is not a port"));
    }
    let valid_host = !host.is_empty()
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.');
    if !valid_host {
        return Err(format!("{text:?}: {host:?} is not a host name"));
    }

    Ok(ListenAddress(text.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grpc_listen_takes_socket_addresses_and_host_names() {
        for good in [
            "0.0.0.0:50051",
            "[::1]:50051",
            "localhost:50051",
            "sequencer-0.watch.svc:1",
        ] {
            assert_eq!(listen_address(good), Ok(ListenAddress(good.to_owned())));
        }
        for bad in [
            "nowhere",
            "localhost",
            ":50051",
            "localhost:port",
            "localhost:70000",
            "local host:1",
            "::1:50051",
        ] {
            assert!(listen_address(bad).is_err(), "{bad}");
        }
    }

    /// A host name binds every address it resolves to that this host has.
    #[tokio::test]
    async fn a_host_name_binds_each_of_its_addresses() {
        let listeners = bind_all(&ListenAddress("localhost:0".to_owned()))
            .await
            .unwrap();

        let addrs: Vec<_> = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect();
        assert!(
            addrs.iter().all(|addr| addr.ip().is_loopback()),
            "{addrs:?}"
        );
        assert!(addrs.iter().any(SocketAddr::is_ipv4), "{addrs:?}");
    }
}

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use tokio::net::UnixListener;
use tokio::sync::watch;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tracing::info;
use vessi_backend::{FakeVirtaxBackend, RealVirtaxBackend, VirtaxBackend};
use vessi_core::state::StateStore;
use vessi_cri::ownership::v1::vessi_ownership_service_server::VessiOwnershipServiceServer;
use vessi_cri::runtime::v1::image_service_server::ImageServiceServer;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeServiceServer;
use vessi_daemon::service::VessiService;

#[derive(Parser, Debug)]
#[command(name = "vessid", about = "Vessi Kubernetes CRI runtime daemon")]
struct Args {
    #[arg(long, default_value = "/run/vessi/vessid.sock")]
    socket: PathBuf,

    #[arg(long, default_value = "/var/lib/vessi")]
    state_dir: PathBuf,

    #[arg(long, default_value = "vessi-node")]
    node_name: String,

    #[arg(long, default_value = "vessi-pods")]
    network: String,

    /// Optional Virtax worker name to pin newly created microVMs to (1:1 node mapping).
    #[arg(long)]
    virtax_worker: Option<String>,

    /// Optional TCP address to expose `VessiOwnershipService` on (requires mTLS off-loopback).
    #[arg(long)]
    ownership_listen: Option<SocketAddr>,

    /// Server TLS certificate PEM path for `--ownership-listen`.
    #[arg(long)]
    ownership_tls_cert: Option<PathBuf>,

    /// Server TLS private key PEM path for `--ownership-listen`.
    #[arg(long)]
    ownership_tls_key: Option<PathBuf>,

    /// Client CA certificate PEM path for mTLS on `--ownership-listen`.
    #[arg(long)]
    ownership_tls_client_ca: Option<PathBuf>,

    /// Use an in-memory fake virtax backend (for Spike S5 and local testing).
    #[arg(long)]
    fake: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    let any_tls = args.ownership_tls_cert.is_some()
        || args.ownership_tls_key.is_some()
        || args.ownership_tls_client_ca.is_some();
    let all_tls = args.ownership_tls_cert.is_some()
        && args.ownership_tls_key.is_some()
        && args.ownership_tls_client_ca.is_some();
    if any_tls && !all_tls {
        return Err(
            "all three of --ownership-tls-cert, --ownership-tls-key, and --ownership-tls-client-ca must be provided together".into(),
        );
    }
    if let Some(addr) = args.ownership_listen
        && !addr.ip().is_loopback()
        && !all_tls
    {
        return Err(
            "--ownership-listen on a non-loopback address requires mTLS (--ownership-tls-cert, --ownership-tls-key, --ownership-tls-client-ca)".into(),
        );
    }

    let backend: Arc<dyn VirtaxBackend> = if args.fake {
        info!("starting vessid with FakeVirtaxBackend");
        Arc::new(FakeVirtaxBackend::new())
    } else {
        info!("connecting to virtax control API from environment");
        Arc::new(RealVirtaxBackend::from_env().await?)
    };

    let store = Arc::new(StateStore::new(&args.state_dir));
    let initial = store.load()?;
    let svc = VessiService::new(
        backend,
        store,
        initial,
        args.node_name.clone(),
        args.network.clone(),
    )
    .with_virtax_worker(args.virtax_worker.clone());

    svc.reconcile().await?;
    svc.resume_running_tasks().await;

    if let Some(parent) = args.socket.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if args.socket.exists() {
        tokio::fs::remove_file(&args.socket).await?;
    }

    let listener = UnixListener::bind(&args.socket)?;
    let incoming = UnixListenerStream::new(listener);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        info!("shutdown signal received");
        let _ = shutdown_tx.send(true);
    });

    info!(
        socket = %args.socket.display(),
        node = %args.node_name,
        network = %args.network,
        "vessid listening"
    );

    let mut uds_shutdown = shutdown_rx.clone();
    let uds_svc = svc.clone();
    let uds_fut = async move {
        Server::builder()
            .add_service(RuntimeServiceServer::new(uds_svc.clone()))
            .add_service(ImageServiceServer::new(uds_svc.clone()))
            .add_service(VessiOwnershipServiceServer::new(uds_svc))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = uds_shutdown.changed().await;
            })
            .await
    };

    if let Some(addr) = args.ownership_listen {
        let mut builder = Server::builder();
        if let (Some(cert_path), Some(key_path), Some(ca_path)) = (
            args.ownership_tls_cert,
            args.ownership_tls_key,
            args.ownership_tls_client_ca,
        ) {
            let cert = tokio::fs::read(cert_path).await?;
            let key = tokio::fs::read(key_path).await?;
            let ca = tokio::fs::read(ca_path).await?;
            let tls = ServerTlsConfig::new()
                .identity(Identity::from_pem(cert, key))
                .client_ca_root(Certificate::from_pem(ca));
            builder = builder.tls_config(tls)?;
        }
        info!(addr = %addr, m_tls = all_tls, "ownership gRPC server listening");
        let mut tcp_shutdown = shutdown_rx;
        let tcp_fut = async move {
            builder
                .add_service(VessiOwnershipServiceServer::new(svc))
                .serve_with_shutdown(addr, async move {
                    let _ = tcp_shutdown.changed().await;
                })
                .await
        };
        tokio::try_join!(uds_fut, tcp_fut)?;
    } else {
        uds_fut.await?;
    }

    signal_task.abort();
    Ok(())
}

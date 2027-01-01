use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tracing::info;
use vessi_backend::{FakeVirtaxBackend, RealVirtaxBackend, VirtaxBackend};
use vessi_core::state::StateStore;
use vessi_cri::runtime::v1::image_service_server::ImageServiceServer;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeServiceServer;
use vessi_daemon::reconcile::reconcile_on_startup;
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

    let backend: Arc<dyn VirtaxBackend> = if args.fake {
        info!("starting vessid with FakeVirtaxBackend");
        Arc::new(FakeVirtaxBackend::new())
    } else {
        info!("connecting to virtax control API from environment");
        Arc::new(RealVirtaxBackend::from_env().await?)
    };

    let store = Arc::new(StateStore::new(&args.state_dir));
    let mut initial = store.load()?;
    reconcile_on_startup(
        &backend,
        &store,
        &mut initial,
        &args.node_name,
        &args.network,
    )
    .await?;

    if let Some(parent) = args.socket.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if args.socket.exists() {
        tokio::fs::remove_file(&args.socket).await?;
    }

    let listener = UnixListener::bind(&args.socket)?;
    let incoming = UnixListenerStream::new(listener);
    let svc = VessiService::new(
        backend,
        store,
        initial,
        args.node_name.clone(),
        args.network.clone(),
    )
    .with_virtax_worker(args.virtax_worker.clone());
    svc.resume_running_tasks().await;

    info!(
        socket = %args.socket.display(),
        node = %args.node_name,
        network = %args.network,
        "vessid listening"
    );

    Server::builder()
        .add_service(RuntimeServiceServer::new(svc.clone()))
        .add_service(ImageServiceServer::new(svc))
        .serve_with_incoming_shutdown(incoming, shutdown_signal())
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("shutdown signal received");
}

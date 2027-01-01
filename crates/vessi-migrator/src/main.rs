use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use vessi_backend::{RealVirtaxBackend, VirtaxBackend};
use vessi_migrator::kube::{KubeClient, KubectlClient};
use vessi_migrator::orchestrator::{MigrationSpec, migrate_pod};
use vessi_migrator::ownership_client::{GrpcOwnershipClient, OwnershipClient, TlsFiles};

#[derive(Parser, Debug)]
#[command(
    name = "vessi-migrator",
    about = "Live migration orchestrator for Vessi standalone Pods"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Live-migrate a running standalone Vessi Pod to another Vessi node.
    Migrate {
        /// Source Pod name.
        pod: String,
        #[arg(short, long, default_value = "default")]
        namespace: String,
        /// Target Kubernetes node name (auto-selected if omitted).
        #[arg(long)]
        to_node: Option<String>,
        /// Maximum Virtax switch-over pause budget in milliseconds.
        #[arg(long)]
        max_downtime_ms: Option<u64>,
        /// Delete the source Pod after destination adoption and source relinquishment succeed.
        #[arg(long)]
        delete_source: bool,
        /// Seconds to wait for the destination Pod to become Ready.
        #[arg(long, default_value_t = 60)]
        ready_timeout_secs: u64,
        /// Optional kubeconfig path passed to kubectl.
        #[arg(long)]
        kubeconfig: Option<PathBuf>,
        /// Default ownership gRPC port when node annotation is omitted.
        #[arg(long, default_value_t = 9443)]
        ownership_port: u16,
        /// CA certificate PEM path for mTLS to vessid ownership endpoints.
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        /// Client certificate PEM path for mTLS to vessid ownership endpoints.
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        /// Client private key PEM path for mTLS to vessid ownership endpoints.
        #[arg(long)]
        tls_key: Option<PathBuf>,
        /// Print migration report as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Migrate {
            pod,
            namespace,
            to_node,
            max_downtime_ms,
            delete_source,
            ready_timeout_secs,
            kubeconfig,
            ownership_port,
            tls_ca,
            tls_cert,
            tls_key,
            json,
        } => {
            let any_tls = tls_ca.is_some() || tls_cert.is_some() || tls_key.is_some();
            let all_tls = tls_ca.is_some() && tls_cert.is_some() && tls_key.is_some();
            if any_tls && !all_tls {
                return Err(
                    "all three of --tls-ca, --tls-cert, and --tls-key must be provided together"
                        .into(),
                );
            }
            let tls = match (tls_ca, tls_cert, tls_key) {
                (Some(ca_cert), Some(client_cert), Some(client_key)) => Some(TlsFiles {
                    ca_cert,
                    client_cert,
                    client_key,
                }),
                _ => None,
            };
            let use_tls = tls.is_some();

            let kube: Arc<dyn KubeClient> = Arc::new(KubectlClient::new(kubeconfig));
            let ownership: Arc<dyn OwnershipClient> = Arc::new(GrpcOwnershipClient::new(tls));
            let backend: Arc<dyn VirtaxBackend> = Arc::new(RealVirtaxBackend::from_env().await?);

            let report = migrate_pod(
                &kube,
                &ownership,
                &backend,
                MigrationSpec {
                    namespace,
                    pod_name: pod,
                    to_node,
                    max_downtime: max_downtime_ms.map(Duration::from_millis),
                    delete_source,
                    ready_timeout: Duration::from_secs(ready_timeout_secs),
                    poll_interval: Duration::from_millis(250),
                    ownership_port,
                    use_tls,
                },
            )
            .await?;

            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Migrated {}/{} -> {} (machine {} | {}:{} -> {}:{} | epoch {} | move {:.1} ms | total {:.1} ms)",
                    report.namespace,
                    report.source_pod,
                    report.dest_pod,
                    report.machine_id,
                    report.source_node,
                    report.source_worker,
                    report.dest_node,
                    report.dest_worker,
                    report.new_epoch,
                    report.move_ms,
                    report.total_ms,
                );
            }
        }
    }
    Ok(())
}

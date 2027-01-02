use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tracing::{info, warn};
use uuid::Uuid;
use vessi_backend::{RealVirtaxBackend, VirtaxBackend};
use vessi_migrator::controller::{ControllerConfig, MigrationController};
use vessi_migrator::crd::{
    CRD_RESOURCE, MigrationPhase, VessiMigration, VessiMigrationSpec, build_vessimigration_object,
};
use vessi_migrator::kube::{KubeClient, KubectlClient};
use vessi_migrator::lease::LeaseManager;
use vessi_migrator::orchestrator::{MigrationReport, MigrationSpec, migrate_pod};
use vessi_migrator::ownership_client::{GrpcOwnershipClient, OwnershipClient, TlsFiles};
use vessi_migrator::webhook::{AdoptionRegistry, serve_https_webhook};

#[derive(Parser, Debug)]
#[command(
    name = "vessi-migrator",
    about = "Live migration controller and CLI for Vessi Pods and Deployments"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run the single-writer VessiMigration controller + MutatingAdmissionWebhook server.
    Controller {
        /// Namespace to watch (watches all namespaces when omitted).
        #[arg(short, long)]
        namespace: Option<String>,
        /// Namespace storing the leader election Lease.
        #[arg(long, default_value = "default")]
        lease_namespace: String,
        #[arg(long, default_value = "vessi-migrator-leader")]
        lease_name: String,
        #[arg(long)]
        holder_id: Option<String>,
        #[arg(long, default_value = "0.0.0.0:9444")]
        webhook_listen: SocketAddr,
        #[arg(long)]
        webhook_tls_cert: PathBuf,
        #[arg(long)]
        webhook_tls_key: PathBuf,
        #[arg(long)]
        kubeconfig: Option<PathBuf>,
        #[arg(long, default_value_t = 9443)]
        ownership_port: u16,
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
        #[arg(long, default_value_t = 60)]
        ready_timeout_secs: u64,
        #[arg(long, default_value_t = 500)]
        poll_interval_ms: u64,
        /// Default Virtax switch-over pause budget (ms) for auto-created node-drain migrations.
        #[arg(long)]
        default_max_downtime_ms: Option<u64>,
    },
    /// Live-migrate a running Vessi Pod (standalone or Deployment/ReplicaSet-managed).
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
        /// Delete the source Pod after adoption and relinquishment (always true for ReplicaSet Pods).
        #[arg(long, default_value_t = true)]
        delete_source: bool,
        /// Seconds to wait for the migration to finish.
        #[arg(long, default_value_t = 90)]
        ready_timeout_secs: u64,
        /// Run Phase 3 direct standalone migration without creating a VessiMigration CR.
        #[arg(long)]
        direct: bool,
        #[arg(long)]
        kubeconfig: Option<PathBuf>,
        #[arg(long, default_value_t = 9443)]
        ownership_port: u16,
        #[arg(long)]
        tls_ca: Option<PathBuf>,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
        /// Print migration report as JSON.
        #[arg(long)]
        json: bool,
    },
}

fn parse_tls_files(
    ca: Option<PathBuf>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
) -> Result<Option<TlsFiles>, Box<dyn std::error::Error>> {
    let any = ca.is_some() || cert.is_some() || key.is_some();
    let all = ca.is_some() && cert.is_some() && key.is_some();
    if any && !all {
        return Err(
            "all three of --tls-ca, --tls-cert, and --tls-key must be provided together".into(),
        );
    }
    Ok(match (ca, cert, key) {
        (Some(ca_cert), Some(client_cert), Some(client_key)) => Some(TlsFiles {
            ca_cert,
            client_cert,
            client_key,
        }),
        _ => None,
    })
}

fn report_from_crd(m: &VessiMigration, delete_source: bool) -> MigrationReport {
    MigrationReport {
        machine_id: m.status.machine_id.clone().unwrap_or_default(),
        namespace: m.namespace.clone(),
        source_pod: m
            .status
            .source_pod
            .clone()
            .unwrap_or_else(|| m.spec.pod_name.clone()),
        dest_pod: m.status.dest_pod.clone().unwrap_or_default(),
        source_node: m.status.source_node.clone().unwrap_or_default(),
        dest_node: m.status.dest_node.clone().unwrap_or_default(),
        source_worker: m.status.source_worker.clone().unwrap_or_default(),
        dest_worker: m.status.dest_worker.clone().unwrap_or_default(),
        source_container_id: m.status.source_container_id.clone().unwrap_or_default(),
        dest_container_id: m.status.dest_container_id.clone().unwrap_or_default(),
        source_ip: m.status.source_ip.clone(),
        dest_ip: m.status.dest_ip.clone(),
        new_epoch: m.status.new_epoch.unwrap_or(0),
        source_deleted: delete_source,
        freeze_ms: m.status.freeze_ms.unwrap_or(0.0),
        move_ms: m.status.move_ms.unwrap_or(0.0),
        adopt_ready_ms: m.status.adopt_ready_ms.unwrap_or(0.0),
        total_ms: m.status.total_ms.unwrap_or(0.0),
    }
}

fn print_report(report: &MigrationReport, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    if json {
        println!("{}", serde_json::to_string_pretty(report)?);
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
    Ok(())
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
        Commands::Controller {
            namespace,
            lease_namespace,
            lease_name,
            holder_id,
            webhook_listen,
            webhook_tls_cert,
            webhook_tls_key,
            kubeconfig,
            ownership_port,
            tls_ca,
            tls_cert,
            tls_key,
            ready_timeout_secs,
            poll_interval_ms,
            default_max_downtime_ms,
        } => {
            let tls = parse_tls_files(tls_ca, tls_cert, tls_key)?;
            let use_tls = tls.is_some();
            let kube: Arc<dyn KubeClient> = Arc::new(KubectlClient::new(kubeconfig));
            let ownership: Arc<dyn OwnershipClient> = Arc::new(GrpcOwnershipClient::new(tls));
            let backend: Arc<dyn VirtaxBackend> = Arc::new(RealVirtaxBackend::from_env().await?);
            let registry = AdoptionRegistry::new();
            let holder = holder_id.unwrap_or_else(|| {
                format!(
                    "vessi-migrator-{}",
                    &Uuid::new_v4().simple().to_string()[..8]
                )
            });
            let lease = LeaseManager::new(
                lease_namespace,
                lease_name,
                holder.clone(),
                Duration::from_secs(15),
            );
            let controller = MigrationController {
                kube: kube.clone(),
                ownership,
                backend,
                registry: registry.clone(),
                lease,
                config: ControllerConfig {
                    namespace,
                    ownership_port,
                    use_tls,
                    ready_timeout: Duration::from_secs(ready_timeout_secs),
                    poll_interval: Duration::from_millis(poll_interval_ms),
                    default_max_downtime_ms,
                },
            };

            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let sig_task = tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = shutdown_tx.send(true);
            });

            info!(holder = %holder, webhook = %webhook_listen, "starting vessi-migrator controller");
            let mut loop_rx = shutdown_rx.clone();
            let loop_fut = async move {
                let interval = controller.config.poll_interval;
                loop {
                    if let Err(err) = controller.reconcile_once().await {
                        warn!(error = %err, "controller reconcile loop error");
                    }
                    tokio::select! {
                        _ = loop_rx.changed() => break,
                        _ = tokio::time::sleep(interval) => {}
                    }
                }
                Ok::<(), vessi_migrator::error::MigratorError>(())
            };
            let webhook_fut = serve_https_webhook(
                webhook_listen,
                &webhook_tls_cert,
                &webhook_tls_key,
                registry,
                kube,
                shutdown_rx,
            );
            tokio::try_join!(loop_fut, webhook_fut)?;
            sig_task.abort();
        }
        Commands::Migrate {
            pod,
            namespace,
            to_node,
            max_downtime_ms,
            delete_source,
            ready_timeout_secs,
            direct,
            kubeconfig,
            ownership_port,
            tls_ca,
            tls_cert,
            tls_key,
            json,
        } => {
            let tls = parse_tls_files(tls_ca, tls_cert, tls_key)?;
            let use_tls = tls.is_some();
            let kube: Arc<dyn KubeClient> = Arc::new(KubectlClient::new(kubeconfig));

            if direct {
                let ownership: Arc<dyn OwnershipClient> = Arc::new(GrpcOwnershipClient::new(tls));
                let backend: Arc<dyn VirtaxBackend> =
                    Arc::new(RealVirtaxBackend::from_env().await?);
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
                print_report(&report, json)?;
                return Ok(());
            }

            let suffix = &Uuid::new_v4().simple().to_string()[..6];
            let max_prefix = 63usize.saturating_sub(suffix.len() + 1);
            let mut prefix: String = pod.chars().take(max_prefix).collect();
            while prefix.ends_with('-') || prefix.ends_with('.') {
                prefix.pop();
            }
            let cr_name = format!("{prefix}-{suffix}");
            let cr_obj = build_vessimigration_object(
                &namespace,
                &cr_name,
                &VessiMigrationSpec {
                    pod_name: pod,
                    to_node,
                    max_downtime_ms,
                    delete_source,
                },
            )?;
            kube.create_object(&namespace, &cr_obj).await?;
            info!(migration = %format!("{namespace}/{cr_name}"), "created VessiMigration CR");

            let deadline = tokio::time::Instant::now() + Duration::from_secs(ready_timeout_secs);
            loop {
                if let Some(raw) = kube
                    .get_optional_object(CRD_RESOURCE, &namespace, &cr_name)
                    .await?
                {
                    let m = VessiMigration::from_value(raw)?;
                    match m.status.phase {
                        MigrationPhase::Succeeded => {
                            let report = report_from_crd(&m, delete_source);
                            print_report(&report, json)?;
                            return Ok(());
                        }
                        MigrationPhase::Failed => {
                            return Err(format!(
                                "VessiMigration {namespace}/{cr_name} failed ({}): {}",
                                m.status.reason.unwrap_or_default(),
                                m.status.message.unwrap_or_default()
                            )
                            .into());
                        }
                        _ => {}
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(format!(
                        "timed out waiting for VessiMigration {namespace}/{cr_name}"
                    )
                    .into());
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
    Ok(())
}

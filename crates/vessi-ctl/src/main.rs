use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};
use vessi_backend::{
    CreateFromPointSpec, CreateOciSpec, RealVirtaxBackend, VirtaxBackend,
};
use vessi_core::checkpoint::read_manifest;
use vessi_core::{LABEL_MANAGED, LABEL_NODE};

#[derive(Parser, Debug)]
#[command(name = "vessictl", about = "CLI for Vessi checkpoint/restore and spikes")]
struct Cli {
    #[arg(long, default_value = "/run/vessi/vessid.sock")]
    socket: PathBuf,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Inspect an on-disk checkpoint manifest.
    Inspect {
        /// Path to checkpoint directory containing manifest.json.
        checkpoint_path: PathBuf,
    },
    /// Checkpoint a running pod via CRI CheckpointPod (implemented in Phase 3).
    Checkpoint {
        pod_sandbox_id: String,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value_t = 60)]
        timeout: u64,
    },
    /// Restore a pod via CRI RestorePod (implemented in Phase 3).
    Restore {
        checkpoint_path: PathBuf,
    },
    /// Run day-one spikes against a real virtax cluster (VIRTAX_API + VIRTAX_API_KEY).
    Spike {
        #[command(subcommand)]
        which: SpikeCommand,
    },
}

#[derive(Subcommand, Debug)]
enum SpikeCommand {
    /// S1 & S2: Boot OCI image, capture point, fork, verify memory + IP/hostname, clean up.
    S1S2 {
        #[arg(long, default_value = "docker.io/library/python:3.13-alpine")]
        image: String,
        #[arg(long, default_value = "vessi-spike")]
        network: String,
    },
    /// S4: Run short-lived containers exiting with 0 and 7, print logs and exit code.
    S4 {
        #[arg(long, default_value = "docker.io/library/busybox:1.37")]
        image: String,
        #[arg(long, default_value = "vessi-spike")]
        network: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Inspect { checkpoint_path } => {
            let manifest = read_manifest(&checkpoint_path)?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
        }
        Commands::Checkpoint { .. } => {
            return Err("CheckpointPod client wiring lands in Phase 3".into());
        }
        Commands::Restore { .. } => {
            return Err("RestorePod client wiring lands in Phase 3".into());
        }
        Commands::Spike { which } => run_spike(which).await?,
    }
    Ok(())
}

async fn run_spike(which: SpikeCommand) -> Result<(), Box<dyn std::error::Error>> {
    let backend = RealVirtaxBackend::from_env().await?;
    let mut labels = BTreeMap::new();
    labels.insert(LABEL_MANAGED.to_string(), "true".to_string());
    labels.insert(LABEL_NODE.to_string(), "spike".to_string());

    match which {
        SpikeCommand::S1S2 { image, network } => {
            let net_id = backend.ensure_network(&network).await?;
            println!("network: {net_id}");

            let mut img_labels = labels.clone();
            img_labels.insert("vessi.dev/image-ref".to_string(), image.clone());
            let base = backend.pull_image(&image, img_labels).await?;
            let boot1 = backend
                .copy_disk(&base.id, "vessi-s1-src-boot", labels.clone())
                .await?;
            println!("base_disk: {} boot1: {}", base.id, boot1.id);

            let script = "import os,random,http.server; tok=hex(random.getrandbits(64)); \
                host=os.uname().nodename; \
                print(f'INIT tok={tok} host={host}', flush=True); \
                H=type('H',(http.server.BaseHTTPRequestHandler,),{\
                  'do_GET':lambda s:(s.send_response(200),s.end_headers(),\
                    s.wfile.write(f'{tok} {os.uname().nodename}\\n'.encode())),\
                  'log_message':lambda s,*a:None}); \
                http.server.HTTPServer(('0.0.0.0',8080),H).serve_forever()";

            let src = backend
                .create_oci_machine(CreateOciSpec {
                    boot_disk_id: boot1.id.clone(),
                    name: "vessi-s1-src".to_string(),
                    labels: labels.clone(),
                    network_id: net_id.clone(),
                    cpus: 1,
                    memory_bytes: 512 * 1024 * 1024,
                    command: vec!["python3".to_string()],
                    args: vec!["-c".to_string(), script.to_string()],
                    workdir: None,
                    user: None,
                    env: BTreeMap::new(),
                })
                .await?;
            println!("src machine: {} addr={:?}", src.id, src.address);

            tokio::time::sleep(Duration::from_secs(2)).await;
            let src_resp = backend
                .exec_sync(
                    &src.id,
                    vec![
                        "python3".to_string(),
                        "-c".to_string(),
                        "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode().strip())".to_string(),
                    ],
                    Some(Duration::from_secs(10)),
                )
                .await?;
            println!(
                "src check (exit {}): {}",
                src_resp.exit_code,
                String::from_utf8_lossy(&src_resp.stdout).trim()
            );

            let pnt = backend
                .capture_point(&src.id, "vessi-s1-pnt", labels.clone())
                .await?;
            let pnt = backend.wait_point_ready(&pnt.id).await?;
            println!("point ready: {}", pnt.id);

            let boot2 = backend
                .copy_point_boot_disk(&pnt.id, "vessi-s1-fork-boot", labels.clone())
                .await?;
            let fork = backend
                .create_from_point_machine(CreateFromPointSpec {
                    point_id: pnt.id.clone(),
                    boot_disk_id: boot2.id.clone(),
                    name: "vessi-s1-fork".to_string(),
                    labels: labels.clone(),
                    network_id: net_id.clone(),
                    deny_egress: false,
                })
                .await?;
            println!("fork machine: {} addr={:?}", fork.id, fork.address);

            let fork_resp = backend
                .exec_sync(
                    &fork.id,
                    vec![
                        "python3".to_string(),
                        "-c".to_string(),
                        "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode().strip())".to_string(),
                    ],
                    Some(Duration::from_secs(10)),
                )
                .await?;
            println!(
                "fork check (exit {}): {}",
                fork_resp.exit_code,
                String::from_utf8_lossy(&fork_resp.stdout).trim()
            );

            // Cleanup spike resources.
            let _ = backend.stop_machine(&fork.id, true).await;
            let _ = backend.remove_machine(&fork.id, true).await;
            let _ = backend.stop_machine(&src.id, true).await;
            let _ = backend.remove_machine(&src.id, true).await;
            let _ = backend.remove_point(&pnt.id).await;
        }
        SpikeCommand::S4 { image, network } => {
            let net_id = backend.ensure_network(&network).await?;
            let mut img_labels = labels.clone();
            img_labels.insert("vessi.dev/image-ref".to_string(), image.clone());
            let base = backend.pull_image(&image, img_labels).await?;

            for expected_code in [0, 7] {
                let boot = backend
                    .copy_disk(
                        &base.id,
                        &format!("vessi-s4-boot-{expected_code}"),
                        labels.clone(),
                    )
                    .await?;
                let m = backend
                    .create_oci_machine(CreateOciSpec {
                        boot_disk_id: boot.id.clone(),
                        name: format!("vessi-s4-{expected_code}"),
                        labels: labels.clone(),
                        network_id: net_id.clone(),
                        cpus: 1,
                        memory_bytes: 256 * 1024 * 1024,
                        command: vec!["sh".to_string()],
                        args: vec![
                            "-c".to_string(),
                            format!("echo S4_LINE_{expected_code}; exit {expected_code}"),
                        ],
                        workdir: None,
                        user: None,
                        env: BTreeMap::new(),
                    })
                    .await?;

                tokio::time::sleep(Duration::from_secs(2)).await;
                let final_m = backend.get_machine(&m.id).await?;
                println!(
                    "expected={expected_code} phase={:?} ended={:?}",
                    final_m.phase, final_m.ended
                );
                let _ = backend.stop_machine(&m.id, true).await;
                let _ = backend.remove_machine(&m.id, true).await;
            }
        }
    }
    Ok(())
}

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Parser, Subcommand};
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;
use tonic::Request;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;
use uuid::Uuid;
use vessi_backend::{CreateFromPointSpec, CreateOciSpec, RealVirtaxBackend, VirtaxBackend};
use vessi_core::checkpoint::read_manifest;
use vessi_core::{LABEL_MANAGED, LABEL_NODE, RUNTIME_NAME};
use vessi_cri::runtime::v1::runtime_service_client::RuntimeServiceClient;
use vessi_cri::runtime::v1::{
    CheckpointPodRequest, ContainerConfig, ContainerFilter, ContainerMetadata, ContainerState,
    ContainerStateValue, ImageSpec, Int64Value, KeyValue, LinuxContainerConfig,
    LinuxContainerResources, LinuxContainerSecurityContext, ListContainersRequest,
    PodSandboxConfig, PodSandboxMetadata, RestorePodRequest, StartContainerRequest,
};

#[derive(Parser, Debug)]
#[command(
    name = "vessictl",
    about = "CLI for Vessi checkpoint/restore and spikes"
)]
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
    /// Checkpoint a running pod via CRI CheckpointPod.
    Checkpoint {
        pod_sandbox_id: String,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value_t = 60)]
        timeout: u64,
    },
    /// Restore a pod via CRI RestorePod.
    Restore {
        checkpoint_path: PathBuf,
        #[arg(long, default_value = "restored-pod")]
        name: String,
        #[arg(long, default_value = "default")]
        namespace: String,
        /// Environment variable matching the checkpoint (repeatable: KEY=VAL).
        #[arg(long = "env")]
        envs: Vec<String>,
        #[arg(long, default_value_t = 60)]
        timeout: u64,
        /// Also call StartContainer after RestorePod completes.
        #[arg(long)]
        start: bool,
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

async fn connect_cri(
    socket: &Path,
) -> Result<RuntimeServiceClient<Channel>, Box<dyn std::error::Error>> {
    let sock_path = socket.to_path_buf();
    let channel = Endpoint::try_from("http://[::]:50051")?
        .connect_with_connector(service_fn(move |_: Uri| {
            let path = sock_path.clone();
            async move {
                let stream = UnixStream::connect(path).await?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        }))
        .await?;
    Ok(RuntimeServiceClient::new(channel))
}

fn parse_env_pair(raw: &str) -> Result<KeyValue, Box<dyn std::error::Error>> {
    let (k, v) = raw
        .split_once('=')
        .ok_or_else(|| format!("invalid --env '{raw}', expected KEY=VALUE"))?;
    Ok(KeyValue {
        key: k.to_string(),
        value: v.as_bytes().to_vec(),
    })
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
        Commands::Checkpoint {
            pod_sandbox_id,
            output,
            timeout,
        } => {
            let abs_output = if output.is_absolute() {
                output
            } else {
                std::env::current_dir()?.join(output)
            };
            tokio::fs::create_dir_all(&abs_output).await?;

            let mut client = connect_cri(&cli.socket).await?;
            let list = client
                .list_containers(ListContainersRequest {
                    filter: Some(ContainerFilter {
                        pod_sandbox_id: pod_sandbox_id.clone(),
                        state: Some(ContainerStateValue {
                            state: ContainerState::ContainerRunning as i32,
                        }),
                        ..Default::default()
                    }),
                })
                .await?
                .into_inner();
            let container_ids: Vec<String> = list.containers.into_iter().map(|c| c.id).collect();
            if container_ids.is_empty() {
                return Err(
                    format!("no running containers found in sandbox '{pod_sandbox_id}'").into(),
                );
            }

            let mut req = Request::new(CheckpointPodRequest {
                pod_sandbox_id: pod_sandbox_id.clone(),
                output_path: abs_output.display().to_string(),
                container_ids,
                options: Default::default(),
            });
            req.set_timeout(Duration::from_secs(timeout));
            client.checkpoint_pod(req).await?;
            println!(
                "checkpointed sandbox {pod_sandbox_id} to {}",
                abs_output.display()
            );
        }
        Commands::Restore {
            checkpoint_path,
            name,
            namespace,
            envs,
            timeout,
            start,
        } => {
            let abs_ckpt = if checkpoint_path.is_absolute() {
                checkpoint_path
            } else {
                std::env::current_dir()?.join(checkpoint_path)
            };
            let manifest = read_manifest(&abs_ckpt)?;
            let kv_envs: Vec<KeyValue> = envs
                .iter()
                .map(|e| parse_env_pair(e))
                .collect::<Result<_, _>>()?;

            let security_context = if manifest.user.is_empty() {
                None
            } else if let Ok(uid) = manifest.user.parse::<i64>() {
                Some(LinuxContainerSecurityContext {
                    run_as_user: Some(Int64Value { value: uid }),
                    ..Default::default()
                })
            } else {
                Some(LinuxContainerSecurityContext {
                    run_as_username: manifest.user.clone(),
                    ..Default::default()
                })
            };

            let resources = Some(LinuxContainerResources {
                cpu_period: 100_000,
                cpu_quota: i64::from(manifest.cpus) * 100_000,
                memory_limit_in_bytes: manifest.memory_bytes as i64,
                ..Default::default()
            });

            let mut client = connect_cri(&cli.socket).await?;
            let mut req = Request::new(RestorePodRequest {
                checkpoint_path: abs_ckpt.display().to_string(),
                config: Some(PodSandboxConfig {
                    metadata: Some(PodSandboxMetadata {
                        name,
                        namespace,
                        uid: Uuid::new_v4().to_string(),
                        attempt: 0,
                    }),
                    ..Default::default()
                }),
                runtime_handler: RUNTIME_NAME.to_string(),
                options: Default::default(),
                container_configs: vec![ContainerConfig {
                    metadata: Some(ContainerMetadata {
                        name: manifest.container_name,
                        attempt: 0,
                    }),
                    image: Some(ImageSpec {
                        image: manifest.image_ref,
                        ..Default::default()
                    }),
                    command: manifest.command,
                    args: manifest.args,
                    working_dir: manifest.workdir,
                    envs: kv_envs,
                    linux: Some(LinuxContainerConfig {
                        resources,
                        security_context,
                    }),
                    ..Default::default()
                }],
            });
            req.set_timeout(Duration::from_secs(timeout));
            let resp = client.restore_pod(req).await?.into_inner();
            println!("restored sandbox: {}", resp.pod_sandbox_id);
            for c in &resp.restored_containers {
                println!("  container {} -> {} (CREATED)", c.name, c.container_id);
                if start {
                    client
                        .start_container(StartContainerRequest {
                            container_id: c.container_id.clone(),
                        })
                        .await?;
                    println!("  started {}", c.container_id);
                }
            }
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

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::oneshot;
use tokio_stream::StreamExt;
use tonic::Request;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;
use uuid::Uuid;
use vessi_backend::{
    BackendError, CreateFromPointSpec, CreateOciSpec, MoveMachineSpec, RealVirtaxBackend,
    VirtaxBackend, WorkerHealth,
};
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
    /// S6: Live-move a running microVM across two Virtax workers, measuring progress and TCP survival.
    #[command(visible_alias = "live-move")]
    S6 {
        #[arg(long)]
        from_worker: String,
        #[arg(long)]
        to_worker: String,
        #[arg(long, default_value = "docker.io/library/python:3.13-alpine")]
        image: String,
        #[arg(long, default_value = "vessi-spike")]
        network: String,
        #[arg(long)]
        max_downtime_ms: Option<u64>,
        /// Optional dirty-memory loop size (MiB) inside guest to test pre-copy convergence or call-off.
        #[arg(long, default_value_t = 0)]
        dirty_mb: u32,
        /// Skip opening a direct TCP client stream to the guest IP (use exec_sync state checks only).
        #[arg(long)]
        skip_direct_tcp: bool,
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
                    worker: None,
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
                    worker: None,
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
                        worker: None,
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
        SpikeCommand::S6 {
            from_worker,
            to_worker,
            image,
            network,
            max_downtime_ms,
            dirty_mb,
            skip_direct_tcp,
        } => {
            run_spike_s6(
                &backend,
                labels,
                from_worker,
                to_worker,
                image,
                network,
                max_downtime_ms,
                dirty_mb,
                skip_direct_tcp,
            )
            .await?;
        }
    }
    Ok(())
}

#[derive(Debug)]
struct TcpProbeResult {
    replies: u64,
    max_gap_ms: f64,
    survived: bool,
    error: Option<String>,
    first_token: Option<String>,
    last_token: Option<String>,
    first_counter: Option<u64>,
    last_counter: Option<u64>,
    monotonic: bool,
}

async fn run_tcp_probe(addr: String, mut stop_rx: oneshot::Receiver<()>) -> TcpProbeResult {
    let mut result = TcpProbeResult {
        replies: 0,
        max_gap_ms: 0.0,
        survived: true,
        error: None,
        first_token: None,
        last_token: None,
        first_counter: None,
        last_counter: None,
        monotonic: true,
    };

    let stream = match TcpStream::connect(&addr).await {
        Ok(s) => s,
        Err(e) => {
            result.survived = false;
            result.error = Some(format!("connect {addr}: {e}"));
            return result;
        }
    };
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    let mut seq: u64 = 0;

    loop {
        if stop_rx.try_recv().is_ok() {
            break;
        }
        seq += 1;
        let t0 = Instant::now();
        let payload = format!("{seq}\n");
        if let Err(e) = write_half.write_all(payload.as_bytes()).await {
            result.survived = false;
            result.error = Some(format!("write failed at seq {seq}: {e}"));
            break;
        }
        line.clear();
        match tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut line)).await {
            Ok(Ok(0)) => {
                result.survived = false;
                result.error = Some(format!("EOF at seq {seq}"));
                break;
            }
            Ok(Ok(_)) => {
                let gap_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if gap_ms > result.max_gap_ms {
                    result.max_gap_ms = gap_ms;
                }
                let mut parts = line.split_whitespace();
                let _reply_seq = parts.next();
                let tok = parts.next().map(str::to_string);
                let ctr = parts.next().and_then(|s| s.parse::<u64>().ok());
                if result.first_token.is_none() {
                    result.first_token = tok.clone();
                }
                result.last_token = tok;
                if let Some(c) = ctr {
                    if result.first_counter.is_none() {
                        result.first_counter = Some(c);
                    }
                    if let Some(prev) = result.last_counter
                        && c <= prev
                    {
                        result.monotonic = false;
                    }
                    result.last_counter = Some(c);
                }
                result.replies += 1;
            }
            Ok(Err(e)) => {
                result.survived = false;
                result.error = Some(format!("read failed at seq {seq}: {e}"));
                break;
            }
            Err(_) => {
                result.survived = false;
                result.error = Some(format!("read timed out at seq {seq}"));
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    result
}

async fn query_guest_state(
    backend: &RealVirtaxBackend,
    machine_id: &str,
) -> Result<(String, u64, String), Box<dyn std::error::Error>> {
    let res = backend
        .exec_sync(
            machine_id,
            vec![
                "python3".to_string(),
                "-c".to_string(),
                "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/state', timeout=3).read().decode().strip())".to_string(),
            ],
            Some(Duration::from_secs(10)),
        )
        .await?;
    let raw = String::from_utf8_lossy(&res.stdout).trim().to_string();
    if res.exit_code != 0 {
        return Err(format!(
            "state probe failed (exit {}): stdout='{raw}' stderr='{}'",
            res.exit_code,
            String::from_utf8_lossy(&res.stderr).trim()
        )
        .into());
    }
    let val: serde_json::Value = serde_json::from_str(&raw)?;
    let tok = val["token"]
        .as_str()
        .ok_or("missing token in /state")?
        .to_string();
    let ctr = val["counter"].as_u64().ok_or("missing counter in /state")?;
    let host = val["hostname"].as_str().unwrap_or_default().to_string();
    Ok((tok, ctr, host))
}

#[allow(clippy::too_many_arguments)]
async fn run_spike_s6(
    backend: &RealVirtaxBackend,
    labels: BTreeMap<String, String>,
    from_worker: String,
    to_worker: String,
    image: String,
    network: String,
    max_downtime_ms: Option<u64>,
    dirty_mb: u32,
    skip_direct_tcp: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if from_worker == to_worker {
        return Err("--from-worker and --to-worker must be different workers".into());
    }

    let workers = backend.list_workers().await?;
    println!("discovered {} worker(s):", workers.len());
    for w in &workers {
        println!(
            "  {} addr={} arch={:?} membership={:?} placement={:?} health={:?}",
            w.name, w.address, w.architecture, w.membership, w.placement, w.health
        );
    }

    let src_w = workers
        .iter()
        .find(|w| w.name == from_worker)
        .ok_or_else(|| format!("source worker '{from_worker}' not found"))?;
    let dst_w = workers
        .iter()
        .find(|w| w.name == to_worker)
        .ok_or_else(|| format!("destination worker '{to_worker}' not found"))?;
    if src_w.health != WorkerHealth::Alive || dst_w.health != WorkerHealth::Alive {
        return Err("both source and destination workers must be Alive".into());
    }
    println!(
        "architectures: from={} ({:?}) -> to={} ({:?})",
        src_w.name, src_w.architecture, dst_w.name, dst_w.architecture
    );

    let net_id = backend.ensure_network(&network).await?;
    let mut img_labels = labels.clone();
    img_labels.insert("vessi.dev/image-ref".to_string(), image.clone());
    let base = backend.pull_image(&image, img_labels).await?;
    let boot = backend
        .copy_disk(&base.id, "vessi-s6-boot", labels.clone())
        .await?;

    let script = r#"import json, os, secrets, socket, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

token = secrets.token_hex(16)
lock = threading.Lock()
counter = 0
dirty_mb = int(os.environ.get("DIRTY_MB", "0"))

def next_counter():
    global counter
    with lock:
        counter += 1
        return counter

if dirty_mb > 0:
    def dirty_loop():
        buf = bytearray(dirty_mb * 1024 * 1024)
        step = 4096
        while True:
            for i in range(0, len(buf), step):
                buf[i] = (buf[i] + 1) & 0xff
    threading.Thread(target=dirty_loop, daemon=True).start()

class H(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/state":
            c = next_counter()
            body = (json.dumps({"token": token, "counter": c, "hostname": socket.gethostname()}) + "\n").encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()
    def log_message(self, *a):
        pass

def tcp_client(conn):
    try:
        f = conn.makefile("r", encoding="utf-8", newline="\n")
        while True:
            line = f.readline()
            if not line:
                break
            seq = line.strip()
            c = next_counter()
            conn.sendall(f"{seq} {token} {c}\n".encode("utf-8"))
    except Exception:
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass

def tcp_server():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("0.0.0.0", 9090))
    s.listen(16)
    while True:
        conn, _ = s.accept()
        threading.Thread(target=tcp_client, args=(conn,), daemon=True).start()

threading.Thread(target=tcp_server, daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8080), H).serve_forever()
"#;

    let mut env = BTreeMap::new();
    env.insert("DIRTY_MB".to_string(), dirty_mb.to_string());
    let src = backend
        .create_oci_machine(CreateOciSpec {
            boot_disk_id: boot.id.clone(),
            name: "vessi-s6-live".to_string(),
            labels,
            network_id: net_id,
            cpus: 1,
            memory_bytes: 512 * 1024 * 1024,
            worker: Some(from_worker.clone()),
            command: vec!["python3".to_string()],
            args: vec!["-c".to_string(), script.to_string()],
            workdir: None,
            user: None,
            env,
        })
        .await?;
    println!(
        "created machine id={} name={} addr={:?} on_worker={:?}",
        src.id, src.name, src.address, src.on_worker
    );

    let test_res: Result<(), Box<dyn std::error::Error>> = async {
        if src.on_worker.as_deref() != Some(from_worker.as_str()) {
            return Err(format!(
                "expected initial worker '{from_worker}', got {:?}",
                src.on_worker
            )
            .into());
        }

        // Wait for guest HTTP server to come up.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let (tok0, ctr0, host0) = query_guest_state(backend, &src.id).await?;
        println!("pre-move state: token={tok0} counter={ctr0} host={host0}");

        // Optionally start persistent TCP heartbeat probe across the move.
        let (stop_tx, stop_rx) = oneshot::channel();
        let tcp_task = if !skip_direct_tcp {
            src.address.as_ref().map(|ip| {
                let target = format!("{ip}:9090");
                println!("starting persistent TCP probe to {target}");
                tokio::spawn(run_tcp_probe(target, stop_rx))
            })
        } else {
            None
        };
        if tcp_task.is_some() {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        // Stream move progress concurrently while invoking move_machine.
        let watch_backend = backend.clone();
        let watch_id = src.id.clone();
        let progress_task = tokio::spawn(async move {
            // Brief yield so the move request registers on the control plane first.
            tokio::time::sleep(Duration::from_millis(150)).await;
            for _ in 0..10 {
                match watch_backend.watch_move(&watch_id).await {
                    Ok(mut stream) => {
                        while let Some(item) = stream.next().await {
                            match item {
                                Ok(p) => {
                                    println!(
                                        "move progress: step={:?} round={:?} remaining_bytes={:?} held_still={:?} why={:?}",
                                        p.step, p.round, p.remaining_bytes, p.held_still, p.why
                                    );
                                }
                                Err(e) => {
                                    println!("move progress stream ended: {e}");
                                    break;
                                }
                            }
                        }
                        break;
                    }
                    Err(BackendError::Conflict(_)) => {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    Err(e) => {
                        println!("watch_move error: {e}");
                        break;
                    }
                }
            }
        });

        let t_move = Instant::now();
        let move_res = backend
            .move_machine(MoveMachineSpec {
                machine_id: src.id.clone(),
                to_worker: Some(to_worker.clone()),
                max_downtime: max_downtime_ms.map(Duration::from_millis),
            })
            .await;
        let move_wall_ms = t_move.elapsed().as_secs_f64() * 1000.0;

        let _ = progress_task.await;
        let tcp_res = if let Some(handle) = tcp_task {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let _ = stop_tx.send(());
            handle.await.ok()
        } else {
            None
        };

        match move_res {
            Ok(moved) => {
                println!(
                    "move SUCCEEDED in {move_wall_ms:.1}ms: id={} on_worker={:?} addr={:?} moving_to={:?} arriving_from={:?}",
                    moved.id, moved.on_worker, moved.address, moved.moving_to, moved.arriving_from
                );
                let (tok1, ctr1, host1) = query_guest_state(backend, &src.id).await?;
                println!("post-move state: token={tok1} counter={ctr1} host={host1}");
                println!(
                    "checks: same_id={} same_addr={} token_match={} counter_monotonic={} on_dest={}",
                    moved.id == src.id,
                    moved.address == src.address,
                    tok1 == tok0,
                    ctr1 > ctr0,
                    moved.on_worker.as_deref() == Some(to_worker.as_str())
                );
            }
            Err(BackendError::MoveCalledOff(why)) => {
                let after = backend.get_machine(&src.id).await?;
                let (tok1, ctr1, host1) = query_guest_state(backend, &src.id).await?;
                println!(
                    "move CALLED OFF after {move_wall_ms:.1}ms: why='{why}' on_worker={:?} phase={:?} token_match={} counter={ctr1} host={host1}",
                    after.on_worker,
                    after.phase,
                    tok1 == tok0
                );
            }
            Err(e) => return Err(e.into()),
        }

        if let Some(tr) = tcp_res {
            println!(
                "tcp probe: survived={} replies={} max_gap_ms={:.2} monotonic={} token_match={} first_ctr={:?} last_ctr={:?} err={:?}",
                tr.survived,
                tr.replies,
                tr.max_gap_ms,
                tr.monotonic,
                tr.first_token.as_deref() == Some(tok0.as_str())
                    && tr.last_token.as_deref() == Some(tok0.as_str()),
                tr.first_counter,
                tr.last_counter,
                tr.error
            );
        }
        Ok(())
    }
    .await;

    // Always clean up spike machine and boot disk.
    let _ = backend.stop_machine(&src.id, true).await;
    let _ = backend.remove_machine(&src.id, true).await;
    test_res
}

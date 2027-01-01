use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status};
use tracing::{info, warn};
use uuid::Uuid;
use vessi_backend::{
    BackendError, CreateFromPointSpec, CreateOciSpec, MachinePhase, VirtaxBackend,
};
use vessi_core::checkpoint::{
    CheckpointManifest, MANIFEST_FILENAME, MANIFEST_VERSION, RestoreExpectation, hash_env_map,
    read_manifest, validate_restore_compat, write_manifest,
};
use vessi_core::state::{
    ContainerPhase, ContainerRecord, ImageRecord, SandboxPhase, SandboxRecord, StateStore,
    VessiState,
};
use vessi_core::validation::{
    validate_container_config, validate_options_empty, validate_runtime_handler,
    validate_sandbox_config,
};
use vessi_core::{
    CRI_API_VERSION, LABEL_CONTAINER_ID, LABEL_IMAGE_REF, LABEL_MANAGED, LABEL_NODE,
    LABEL_SANDBOX_ID, RESTORE_ANNOTATION, RUNTIME_NAME, RUNTIME_VERSION,
};
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;

use crate::logs::spawn_log_pump;
use crate::reconcile::ended_to_exit_code;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

const DEFAULT_CPUS: u32 = 1;
const DEFAULT_MEMORY_BYTES: u64 = 1024 * 1024 * 1024;
const MEMORY_STEP_BYTES: u64 = 128 * 1024 * 1024;

struct ContainerTasks {
    log_pump: Option<JoinHandle<()>>,
    reopen_tx: Option<mpsc::Sender<()>>,
    exit_watcher: JoinHandle<()>,
}

impl ContainerTasks {
    fn abort(self) {
        if let Some(lp) = self.log_pump {
            lp.abort();
        }
        self.exit_watcher.abort();
    }
}

/// Vessi Kubernetes CRI v1.38.0 runtime service.
///
/// Phase 2 implements `ImageService` and `RuntimeService` lifecycle RPCs,
/// CRI log pumping (`ReopenContainerLog`), `ExecSync`, exit reporting, and
/// restart reconciliation. `CheckpointPod` and `RestorePod` land in Phase 3.
#[derive(Clone)]
pub struct VessiService {
    backend: Arc<dyn VirtaxBackend>,
    store: Arc<StateStore>,
    state: Arc<Mutex<VessiState>>,
    tasks: Arc<Mutex<HashMap<String, ContainerTasks>>>,
    node_name: String,
    network_name: String,
    virtax_worker: Option<String>,
}

impl VessiService {
    pub fn new(
        backend: Arc<dyn VirtaxBackend>,
        store: Arc<StateStore>,
        initial: VessiState,
        node_name: impl Into<String>,
        network_name: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            store,
            state: Arc::new(Mutex::new(initial)),
            tasks: Arc::new(Mutex::new(HashMap::new())),
            node_name: node_name.into(),
            network_name: network_name.into(),
            virtax_worker: None,
        }
    }

    /// Pins newly created microVMs to a specific Virtax worker (1:1 node mapping).
    pub fn with_virtax_worker(mut self, worker: Option<String>) -> Self {
        self.virtax_worker = worker;
        self
    }

    /// Resumes log pumps and exit watchers for containers already `Running` after restart (R6).
    pub async fn resume_running_tasks(&self) {
        let to_resume: Vec<(String, String, PathBuf)> = {
            let state = self.state.lock().await;
            state
                .containers
                .values()
                .filter(|c| c.phase == ContainerPhase::Running && c.machine_id.is_some())
                .filter_map(|c| {
                    let sbx = state.sandboxes.get(&c.sandbox_id)?;
                    let mid = c.machine_id.clone()?;
                    let full_log = resolve_log_path(&sbx.log_directory, &c.log_path);
                    Some((c.id.clone(), mid, full_log))
                })
                .collect()
        };
        for (cid, mid, full_log) in to_resume {
            self.start_container_tasks(cid, mid, full_log).await;
        }
    }

    fn base_labels(&self) -> BTreeMap<String, String> {
        let mut labels = BTreeMap::new();
        labels.insert(LABEL_MANAGED.to_string(), "true".to_string());
        labels.insert(LABEL_NODE.to_string(), self.node_name.clone());
        labels
    }

    async fn ensure_network_id(&self) -> Result<String, Status> {
        {
            let state = self.state.lock().await;
            if let Some(ref id) = state.network_id {
                return Ok(id.clone());
            }
        }
        let id = self
            .backend
            .ensure_network(&self.network_name)
            .await
            .map_err(backend_to_status)?;
        let mut state = self.state.lock().await;
        state.network_id = Some(id.clone());
        self.persist_locked(&state)?;
        Ok(id)
    }

    fn persist_locked(&self, state: &VessiState) -> Result<(), Status> {
        self.store
            .save(state)
            .map_err(|e| Status::internal(format!("failed to persist state: {e}")))
    }

    async fn start_container_tasks(
        &self,
        container_id: String,
        machine_id: String,
        full_log_path: PathBuf,
    ) {
        let (log_pump, reopen_tx) = if !full_log_path.as_os_str().is_empty() {
            let (tx, rx) = mpsc::channel(8);
            let handle =
                spawn_log_pump(self.backend.clone(), machine_id.clone(), full_log_path, rx);
            (Some(handle), Some(tx))
        } else {
            (None, None)
        };

        let backend = self.backend.clone();
        let store = self.store.clone();
        let state_arc = self.state.clone();
        let cid_watch = container_id.clone();
        let mid_watch = machine_id.clone();

        let exit_watcher = tokio::spawn(async move {
            let mut stream = match backend.watch_machine(&mid_watch).await {
                Ok(s) => s,
                Err(err) => {
                    warn!(container_id = %cid_watch, machine_id = %mid_watch, error = %err, "watch_machine failed");
                    return;
                }
            };
            while let Some(item) = stream.next().await {
                match item {
                    Ok(info) if info.phase == MachinePhase::Stopped => {
                        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
                        let ended = match info.ended {
                            Some(e) => Some(e),
                            None => backend
                                .get_machine(&mid_watch)
                                .await
                                .ok()
                                .and_then(|m| m.ended),
                        };
                        let exit_code = ended.as_ref().map(ended_to_exit_code).unwrap_or(0);
                        let mut state = state_arc.lock().await;
                        if let Some(ctr) = state.containers.get_mut(&cid_watch) {
                            ctr.phase = ContainerPhase::Exited;
                            ctr.finished_at_ns.get_or_insert(now_ns);
                            ctr.exit_code = Some(exit_code);
                            if let Err(err) = store.save(&state) {
                                warn!(container_id = %cid_watch, error = %err, "failed to save exit state");
                            }
                        }
                        break;
                    }
                    Ok(_) => {}
                    Err(err) => {
                        warn!(container_id = %cid_watch, error = %err, "watch stream error");
                        break;
                    }
                }
            }
        });

        let mut tasks = self.tasks.lock().await;
        if let Some(prev) = tasks.insert(
            container_id,
            ContainerTasks {
                log_pump,
                reopen_tx,
                exit_watcher,
            },
        ) {
            prev.abort();
        }
    }

    async fn abort_container_tasks(&self, container_id: &str) {
        if let Some(t) = self.tasks.lock().await.remove(container_id) {
            t.abort();
        }
    }

    async fn cleanup_container_resources(&self, ctr: &ContainerRecord) -> Result<(), Status> {
        self.abort_container_tasks(&ctr.id).await;
        if let Some(ref mid) = ctr.machine_id {
            self.backend
                .stop_machine(mid, true)
                .await
                .map_err(backend_to_status)?;
            self.backend
                .remove_machine(mid, true)
                .await
                .map_err(backend_to_status)?;
        } else if let Some(ref boot_id) = ctr.boot_disk_id {
            self.backend
                .remove_disk(boot_id)
                .await
                .map_err(backend_to_status)?;
        }
        Ok(())
    }
}

fn backend_to_status(err: BackendError) -> Status {
    match err {
        BackendError::NotFound(m) => Status::not_found(m),
        BackendError::Invalid(m) => Status::invalid_argument(m),
        BackendError::Conflict(m) => Status::failed_precondition(m),
        BackendError::DeadlineExceeded(m) => Status::deadline_exceeded(m),
        BackendError::MoveCalledOff(m) => Status::aborted(m),
        BackendError::Unavailable(m) => Status::unavailable(m),
        BackendError::Other(m) => Status::internal(m),
    }
}

fn resolve_log_path(log_directory: &str, log_path: &str) -> PathBuf {
    if log_path.is_empty() {
        return PathBuf::new();
    }
    let p = Path::new(log_path);
    if p.is_absolute() || log_directory.is_empty() {
        p.to_path_buf()
    } else {
        Path::new(log_directory).join(p)
    }
}

fn round_up_memory(bytes: u64) -> u64 {
    if bytes == 0 {
        return DEFAULT_MEMORY_BYTES;
    }
    let min = bytes.max(MEMORY_STEP_BYTES);
    min.div_ceil(MEMORY_STEP_BYTES) * MEMORY_STEP_BYTES
}

fn parse_resources(config: &ContainerConfig) -> (u32, u64) {
    let Some(res) = config.linux.as_ref().and_then(|l| l.resources.as_ref()) else {
        return (DEFAULT_CPUS, DEFAULT_MEMORY_BYTES);
    };
    let cpus = if res.cpu_quota > 0 && res.cpu_period > 0 {
        ((res.cpu_quota + res.cpu_period - 1) / res.cpu_period).max(1) as u32
    } else {
        DEFAULT_CPUS
    };
    let mem = if res.memory_limit_in_bytes > 0 {
        round_up_memory(res.memory_limit_in_bytes as u64)
    } else {
        DEFAULT_MEMORY_BYTES
    };
    (cpus, mem)
}

fn parse_user(config: &ContainerConfig) -> Option<String> {
    let sc = config
        .linux
        .as_ref()
        .and_then(|l| l.security_context.as_ref())?;
    if !sc.run_as_username.is_empty() {
        return Some(sc.run_as_username.clone());
    }
    sc.run_as_user.as_ref().map(|u| u.value.to_string())
}

fn parse_envs(envs: Vec<KeyValue>) -> Result<BTreeMap<String, String>, Status> {
    let mut map = BTreeMap::new();
    for kv in envs {
        let value = String::from_utf8(kv.value).map_err(|_| {
            Status::invalid_argument(format!(
                "environment variable '{}' is not valid UTF-8",
                kv.key
            ))
        })?;
        map.insert(kv.key, value);
    }
    Ok(map)
}

fn labels_match(actual: &BTreeMap<String, String>, selector: &HashMap<String, String>) -> bool {
    selector
        .iter()
        .all(|(k, v)| actual.get(k).map(String::as_str) == Some(v.as_str()))
}

fn sandbox_phase_to_cri(phase: &SandboxPhase) -> i32 {
    match phase {
        SandboxPhase::Ready => PodSandboxState::SandboxReady as i32,
        SandboxPhase::NotReady => PodSandboxState::SandboxNotready as i32,
    }
}

fn container_phase_to_cri(phase: &ContainerPhase) -> i32 {
    match phase {
        ContainerPhase::Created => ContainerState::ContainerCreated as i32,
        ContainerPhase::Running => ContainerState::ContainerRunning as i32,
        ContainerPhase::Exited => ContainerState::ContainerExited as i32,
        ContainerPhase::Unknown => ContainerState::ContainerUnknown as i32,
    }
}

fn find_image_in_state<'a>(state: &'a VessiState, ref_or_id: &str) -> Option<&'a ImageRecord> {
    state
        .images
        .get(ref_or_id)
        .or_else(|| state.images.values().find(|img| img.image_ref == ref_or_id))
}

/// Parses the standard gRPC `grpc-timeout` metadata header (`<digits><H|M|S|m|u|n>`).
/// `CheckpointPod` and `RestorePod` both require the caller to set a deadline.
fn parse_grpc_timeout(metadata: &tonic::metadata::MetadataMap) -> Result<Duration, Status> {
    let raw = metadata
        .get("grpc-timeout")
        .ok_or_else(|| Status::invalid_argument("caller deadline (grpc-timeout) is required"))?
        .to_str()
        .map_err(|_| Status::invalid_argument("invalid grpc-timeout header encoding"))?;
    if raw.len() < 2 {
        return Err(Status::invalid_argument(format!(
            "invalid grpc-timeout value '{raw}'"
        )));
    }
    let (digits, unit) = raw.split_at(raw.len() - 1);
    let value: u64 = digits
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid grpc-timeout value '{raw}'")))?;
    let dur = match unit {
        "H" => Duration::from_secs(value.saturating_mul(3600)),
        "M" => Duration::from_secs(value.saturating_mul(60)),
        "S" => Duration::from_secs(value),
        "m" => Duration::from_millis(value),
        "u" => Duration::from_micros(value),
        "n" => Duration::from_nanos(value),
        _ => {
            return Err(Status::invalid_argument(format!(
                "invalid grpc-timeout unit in '{raw}'"
            )));
        }
    };
    if dur.is_zero() {
        return Err(Status::deadline_exceeded("caller deadline is zero"));
    }
    Ok(dur)
}

fn validate_empty_checkpoint_output_dir(path: &str) -> Result<PathBuf, Status> {
    if path.is_empty() {
        return Err(Status::invalid_argument("output_path must not be empty"));
    }
    let out_dir = PathBuf::from(path);
    if !out_dir.is_absolute() {
        return Err(Status::invalid_argument(
            "output_path must be an absolute path",
        ));
    }
    let meta = std::fs::metadata(&out_dir).map_err(|e| {
        Status::invalid_argument(format!(
            "output_path '{}' must already exist: {e}",
            out_dir.display()
        ))
    })?;
    if !meta.is_dir() {
        return Err(Status::invalid_argument(format!(
            "output_path '{}' must be a directory",
            out_dir.display()
        )));
    }
    let mut entries = std::fs::read_dir(&out_dir).map_err(|e| {
        Status::internal(format!(
            "failed to read output_path '{}': {e}",
            out_dir.display()
        ))
    })?;
    if entries.next().is_some() {
        return Err(Status::invalid_argument(format!(
            "output_path '{}' must be empty",
            out_dir.display()
        )));
    }
    Ok(out_dir)
}

fn cleanup_partial_manifest_files(out_dir: &Path) {
    let _ = std::fs::remove_file(out_dir.join(format!("{MANIFEST_FILENAME}.tmp")));
    let _ = std::fs::remove_file(out_dir.join(MANIFEST_FILENAME));
}

fn build_restore_expectation(
    config: &ContainerConfig,
    resolved_image_ref: String,
    env: &BTreeMap<String, String>,
    cpus: u32,
    memory_bytes: u64,
) -> RestoreExpectation {
    let container_name = config
        .metadata
        .as_ref()
        .map(|m| m.name.clone())
        .unwrap_or_default();
    let user = parse_user(config).unwrap_or_default();
    RestoreExpectation {
        container_name,
        image_ref: resolved_image_ref,
        image_digest: None,
        command: config.command.clone(),
        args: config.args.clone(),
        workdir: config.working_dir.clone(),
        user,
        env_hashes: hash_env_map(env),
        cpus: Some(cpus),
        memory_bytes: Some(memory_bytes),
    }
}

#[tonic::async_trait]
impl RuntimeService for VessiService {
    type StreamPodSandboxesStream = BoxStream<StreamPodSandboxesResponse>;
    type StreamContainersStream = BoxStream<StreamContainersResponse>;
    type StreamContainerStatsStream = BoxStream<StreamContainerStatsResponse>;
    type StreamPodSandboxStatsStream = BoxStream<StreamPodSandboxStatsResponse>;
    type GetContainerEventsStream = BoxStream<ContainerEventResponse>;
    type StreamPodSandboxMetricsStream = BoxStream<StreamPodSandboxMetricsResponse>;

    async fn version(
        &self,
        _request: Request<VersionRequest>,
    ) -> Result<Response<VersionResponse>, Status> {
        Ok(Response::new(VersionResponse {
            version: "0.1.0".to_string(),
            runtime_name: RUNTIME_NAME.to_string(),
            runtime_version: RUNTIME_VERSION.to_string(),
            runtime_api_version: CRI_API_VERSION.to_string(),
        }))
    }

    async fn status(
        &self,
        request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let info = if request.into_inner().verbose {
            HashMap::from([(
                "runtime".to_string(),
                serde_json::json!({ "name": RUNTIME_NAME, "version": RUNTIME_VERSION }).to_string(),
            )])
        } else {
            HashMap::new()
        };
        Ok(Response::new(StatusResponse {
            status: Some(RuntimeStatus {
                conditions: vec![
                    RuntimeCondition {
                        r#type: "RuntimeReady".to_string(),
                        status: true,
                        reason: String::new(),
                        message: String::new(),
                    },
                    RuntimeCondition {
                        r#type: "NetworkReady".to_string(),
                        status: true,
                        reason: String::new(),
                        message: String::new(),
                    },
                ],
            }),
            info,
            runtime_handlers: vec![RuntimeHandler {
                name: RUNTIME_NAME.to_string(),
                features: Some(RuntimeHandlerFeatures {
                    recursive_read_only_mounts: false,
                    user_namespaces: false,
                    cgroup_namespaces: false,
                }),
            }],
            features: None,
        }))
    }

    async fn runtime_config(
        &self,
        _request: Request<RuntimeConfigRequest>,
    ) -> Result<Response<RuntimeConfigResponse>, Status> {
        Ok(Response::new(RuntimeConfigResponse { linux: None }))
    }

    async fn update_runtime_config(
        &self,
        _request: Request<UpdateRuntimeConfigRequest>,
    ) -> Result<Response<UpdateRuntimeConfigResponse>, Status> {
        Ok(Response::new(UpdateRuntimeConfigResponse {}))
    }

    async fn run_pod_sandbox(
        &self,
        request: Request<RunPodSandboxRequest>,
    ) -> Result<Response<RunPodSandboxResponse>, Status> {
        let req = request.into_inner();
        validate_runtime_handler(&req.runtime_handler)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let config = req
            .config
            .ok_or_else(|| Status::invalid_argument("missing pod sandbox config"))?;
        validate_sandbox_config(&config).map_err(|e| Status::invalid_argument(e.to_string()))?;

        // R12: validate restore annotation upfront so a bad annotation never falls back to cold boot.
        let restore_from = config.annotations.get(RESTORE_ANNOTATION).cloned();
        if let Some(ref name) = restore_from {
            let ckpt_dir = self.store.checkpoints_dir().join(name);
            read_manifest(&ckpt_dir).map_err(|e| {
                Status::failed_precondition(format!(
                    "restore annotation '{RESTORE_ANNOTATION}={name}' is invalid or missing: {e}"
                ))
            })?;
        }

        let meta = config
            .metadata
            .ok_or_else(|| Status::invalid_argument("missing sandbox metadata"))?;
        let id = format!("sbx-{}", Uuid::new_v4().simple());
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();

        let record = SandboxRecord {
            id: id.clone(),
            name: meta.name,
            namespace: meta.namespace,
            uid: meta.uid,
            attempt: meta.attempt,
            phase: SandboxPhase::Ready,
            created_at_ns: now_ns,
            log_directory: config.log_directory,
            annotations: config.annotations.into_iter().collect(),
            labels: config.labels.into_iter().collect(),
            restore_from,
            ip: None,
        };

        let mut state = self.state.lock().await;
        if state.sandboxes.values().any(|s| {
            s.name == record.name
                && s.namespace == record.namespace
                && s.uid == record.uid
                && s.attempt == record.attempt
        }) {
            return Err(Status::already_exists(format!(
                "pod sandbox '{}/{}' (uid={}, attempt={}) already exists",
                record.namespace, record.name, record.uid, record.attempt
            )));
        }
        state.sandboxes.insert(id.clone(), record);
        self.persist_locked(&state)?;

        info!(sandbox_id = %id, "RunPodSandbox succeeded");
        Ok(Response::new(RunPodSandboxResponse { pod_sandbox_id: id }))
    }

    async fn stop_pod_sandbox(
        &self,
        request: Request<StopPodSandboxRequest>,
    ) -> Result<Response<StopPodSandboxResponse>, Status> {
        let sbx_id = request.into_inner().pod_sandbox_id;

        // Idempotent: stopping an unknown or already-stopped sandbox succeeds.
        let containers_to_stop: Vec<(String, Option<String>)> = {
            let state = self.state.lock().await;
            if !state.sandboxes.contains_key(&sbx_id) {
                return Ok(Response::new(StopPodSandboxResponse {}));
            }
            state
                .containers
                .values()
                .filter(|c| c.sandbox_id == sbx_id)
                .map(|c| (c.id.clone(), c.machine_id.clone()))
                .collect()
        };

        for (cid, mid) in &containers_to_stop {
            self.abort_container_tasks(cid).await;
            if let Some(m) = mid {
                self.backend
                    .stop_machine(m, true)
                    .await
                    .map_err(backend_to_status)?;
            }
        }

        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let mut state = self.state.lock().await;
        for (cid, _) in containers_to_stop {
            if let Some(ctr) = state.containers.get_mut(&cid)
                && ctr.phase != ContainerPhase::Exited
            {
                ctr.phase = ContainerPhase::Exited;
                ctr.finished_at_ns.get_or_insert(now_ns);
                ctr.exit_code.get_or_insert(0);
            }
        }
        if let Some(sbx) = state.sandboxes.get_mut(&sbx_id) {
            sbx.phase = SandboxPhase::NotReady;
        }
        self.persist_locked(&state)?;

        Ok(Response::new(StopPodSandboxResponse {}))
    }

    async fn remove_pod_sandbox(
        &self,
        request: Request<RemovePodSandboxRequest>,
    ) -> Result<Response<RemovePodSandboxResponse>, Status> {
        let sbx_id = request.into_inner().pod_sandbox_id;

        let containers: Vec<ContainerRecord> = {
            let state = self.state.lock().await;
            if !state.sandboxes.contains_key(&sbx_id) {
                return Ok(Response::new(RemovePodSandboxResponse {}));
            }
            state
                .containers
                .values()
                .filter(|c| c.sandbox_id == sbx_id)
                .cloned()
                .collect()
        };

        for ctr in &containers {
            self.cleanup_container_resources(ctr).await?;
        }

        let mut state = self.state.lock().await;
        for ctr in containers {
            state.containers.remove(&ctr.id);
        }
        state.sandboxes.remove(&sbx_id);
        self.persist_locked(&state)?;

        Ok(Response::new(RemovePodSandboxResponse {}))
    }

    async fn pod_sandbox_status(
        &self,
        request: Request<PodSandboxStatusRequest>,
    ) -> Result<Response<PodSandboxStatusResponse>, Status> {
        let sbx_id = request.into_inner().pod_sandbox_id;
        let state = self.state.lock().await;
        let sbx = state
            .sandboxes
            .get(&sbx_id)
            .ok_or_else(|| Status::not_found(format!("pod sandbox '{sbx_id}' not found")))?;

        let network = sbx.ip.as_ref().map(|ip| PodSandboxNetworkStatus {
            ip: ip.clone(),
            additional_ips: vec![],
        });

        Ok(Response::new(PodSandboxStatusResponse {
            status: Some(PodSandboxStatus {
                id: sbx.id.clone(),
                metadata: Some(PodSandboxMetadata {
                    name: sbx.name.clone(),
                    uid: sbx.uid.clone(),
                    namespace: sbx.namespace.clone(),
                    attempt: sbx.attempt,
                }),
                state: sandbox_phase_to_cri(&sbx.phase),
                created_at: sbx.created_at_ns,
                network,
                linux: None,
                labels: sbx.labels.clone().into_iter().collect(),
                annotations: sbx.annotations.clone().into_iter().collect(),
                runtime_handler: RUNTIME_NAME.to_string(),
            }),
            info: HashMap::new(),
            containers_statuses: vec![],
            timestamp: Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        }))
    }

    async fn list_pod_sandbox(
        &self,
        request: Request<ListPodSandboxRequest>,
    ) -> Result<Response<ListPodSandboxResponse>, Status> {
        let filter = request.into_inner().filter;
        let state = self.state.lock().await;
        let items = state
            .sandboxes
            .values()
            .filter(|s| {
                if let Some(ref f) = filter {
                    if !f.id.is_empty() && s.id != f.id {
                        return false;
                    }
                    if let Some(ref st) = f.state
                        && sandbox_phase_to_cri(&s.phase) != st.state
                    {
                        return false;
                    }
                    if !labels_match(&s.labels, &f.label_selector) {
                        return false;
                    }
                }
                true
            })
            .map(|s| PodSandbox {
                id: s.id.clone(),
                metadata: Some(PodSandboxMetadata {
                    name: s.name.clone(),
                    uid: s.uid.clone(),
                    namespace: s.namespace.clone(),
                    attempt: s.attempt,
                }),
                state: sandbox_phase_to_cri(&s.phase),
                created_at: s.created_at_ns,
                labels: s.labels.clone().into_iter().collect(),
                annotations: s.annotations.clone().into_iter().collect(),
                runtime_handler: RUNTIME_NAME.to_string(),
            })
            .collect();
        Ok(Response::new(ListPodSandboxResponse { items }))
    }

    async fn stream_pod_sandboxes(
        &self,
        _request: Request<StreamPodSandboxesRequest>,
    ) -> Result<Response<Self::StreamPodSandboxesStream>, Status> {
        Err(Status::unimplemented("StreamPodSandboxes not implemented"))
    }

    async fn create_container(
        &self,
        request: Request<CreateContainerRequest>,
    ) -> Result<Response<CreateContainerResponse>, Status> {
        let req = request.into_inner();
        let sbx_id = req.pod_sandbox_id;
        let config = req
            .config
            .ok_or_else(|| Status::invalid_argument("missing container config"))?;

        let (restore_from, base_disk_info, resolved_restore_image) = {
            let state = self.state.lock().await;
            let sbx = state
                .sandboxes
                .get(&sbx_id)
                .ok_or_else(|| Status::not_found(format!("pod sandbox '{sbx_id}' not found")))?;
            if sbx.phase != SandboxPhase::Ready {
                return Err(Status::failed_precondition(format!(
                    "pod sandbox '{sbx_id}' is not ready"
                )));
            }
            let existing = state
                .containers
                .values()
                .filter(|c| c.sandbox_id == sbx_id)
                .count();
            validate_container_config(&config, existing)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;

            let requested_image = config
                .image
                .as_ref()
                .map(|i| i.image.as_str())
                .unwrap_or_default();
            if let Some(ref ckpt_name) = sbx.restore_from {
                let resolved = find_image_in_state(&state, requested_image)
                    .map(|img| img.image_ref.clone())
                    .unwrap_or_else(|| requested_image.to_string());
                (Some(ckpt_name.clone()), None, Some(resolved))
            } else {
                let img = find_image_in_state(&state, requested_image).ok_or_else(|| {
                    Status::not_found(format!(
                        "image '{requested_image}' has not been pulled on this node"
                    ))
                })?;
                let digest = img.repo_digests.first().cloned().unwrap_or_default();
                (
                    None,
                    Some((img.id.clone(), img.image_ref.clone(), digest)),
                    None,
                )
            }
        };

        let env = parse_envs(config.envs.clone())?;
        let (cpus, memory_bytes) = parse_resources(&config);
        let container_id = format!("ctr-{}", Uuid::new_v4().simple());
        let mut disk_labels = self.base_labels();
        disk_labels.insert(LABEL_SANDBOX_ID.to_string(), sbx_id.clone());
        disk_labels.insert(LABEL_CONTAINER_ID.to_string(), container_id.clone());

        // R12: annotation-based restore validates strictly and never falls back to cold boot.
        let (base_disk_id, boot_disk_id, image_ref, image_digest, from_point_id, deny_egress) =
            if let Some(ckpt_name) = restore_from {
                let ckpt_dir = self.store.checkpoints_dir().join(&ckpt_name);
                let manifest = read_manifest(&ckpt_dir).map_err(|e| {
                    Status::failed_precondition(format!(
                        "restore checkpoint '{ckpt_name}' is invalid or missing: {e}"
                    ))
                })?;
                let expected = build_restore_expectation(
                    &config,
                    resolved_restore_image.unwrap_or_default(),
                    &env,
                    cpus,
                    memory_bytes,
                );
                validate_restore_compat(&manifest, &expected).map_err(|e| {
                    Status::failed_precondition(format!(
                        "restore checkpoint '{ckpt_name}' is incompatible: {e}"
                    ))
                })?;
                let boot_disk = self
                    .backend
                    .copy_point_boot_disk(
                        &manifest.point_id,
                        &format!("vessi-{container_id}"),
                        disk_labels,
                    )
                    .await
                    .map_err(backend_to_status)?;
                (
                    None,
                    boot_disk.id,
                    manifest.image_ref,
                    manifest.image_digest,
                    Some(manifest.point_id),
                    manifest.deny_egress,
                )
            } else {
                let (base_id, img_ref, img_digest) = base_disk_info
                    .ok_or_else(|| Status::internal("missing base image metadata"))?;
                let boot_disk = self
                    .backend
                    .copy_disk(&base_id, &format!("vessi-{container_id}"), disk_labels)
                    .await
                    .map_err(backend_to_status)?;
                (
                    Some(base_id),
                    boot_disk.id,
                    img_ref,
                    img_digest,
                    None,
                    false,
                )
            };

        let meta = config
            .metadata
            .clone()
            .ok_or_else(|| Status::invalid_argument("missing container metadata"))?;
        let user = parse_user(&config);
        let workdir = if config.working_dir.is_empty() {
            None
        } else {
            Some(config.working_dir.clone())
        };

        let record = ContainerRecord {
            id: container_id.clone(),
            sandbox_id: sbx_id,
            name: meta.name,
            attempt: meta.attempt,
            image_ref,
            image_digest,
            command: config.command,
            args: config.args,
            workdir,
            user,
            env,
            cpus,
            memory_bytes,
            base_disk_id,
            boot_disk_id: Some(boot_disk_id.clone()),
            machine_id: None,
            from_point_id,
            deny_egress,
            log_path: config.log_path,
            phase: ContainerPhase::Created,
            created_at_ns: Utc::now().timestamp_nanos_opt().unwrap_or_default(),
            started_at_ns: None,
            finished_at_ns: None,
            exit_code: None,
            reason: None,
            labels: config.labels.into_iter().collect(),
            annotations: config.annotations.into_iter().collect(),
        };

        let mut state = self.state.lock().await;
        state.containers.insert(container_id.clone(), record);
        if let Err(err) = self.persist_locked(&state) {
            state.containers.remove(&container_id);
            drop(state);
            let _ = self.backend.remove_disk(&boot_disk_id).await;
            return Err(err);
        }

        info!(container_id = %container_id, "CreateContainer succeeded");
        Ok(Response::new(CreateContainerResponse { container_id }))
    }

    async fn start_container(
        &self,
        request: Request<StartContainerRequest>,
    ) -> Result<Response<StartContainerResponse>, Status> {
        let container_id = request.into_inner().container_id;
        let network_id = self.ensure_network_id().await?;

        let (ctr, log_dir) = {
            let state = self.state.lock().await;
            let ctr = state
                .containers
                .get(&container_id)
                .ok_or_else(|| Status::not_found(format!("container '{container_id}' not found")))?
                .clone();
            if ctr.phase != ContainerPhase::Created {
                return Err(Status::failed_precondition(format!(
                    "container '{container_id}' is in state {:?}, expected Created",
                    ctr.phase
                )));
            }
            let log_dir = state
                .sandboxes
                .get(&ctr.sandbox_id)
                .map(|s| s.log_directory.clone())
                .unwrap_or_default();
            (ctr, log_dir)
        };

        let boot_disk_id = ctr.boot_disk_id.clone().ok_or_else(|| {
            Status::failed_precondition(format!("container '{container_id}' has no boot disk"))
        })?;

        let mut labels = self.base_labels();
        labels.insert(LABEL_SANDBOX_ID.to_string(), ctr.sandbox_id.clone());
        labels.insert(LABEL_CONTAINER_ID.to_string(), container_id.clone());

        let machine = if let Some(point_id) = ctr.from_point_id {
            self.backend
                .create_from_point_machine(CreateFromPointSpec {
                    point_id,
                    boot_disk_id,
                    name: format!("vessi-{container_id}"),
                    labels,
                    network_id,
                    worker: self.virtax_worker.clone(),
                    deny_egress: ctr.deny_egress,
                })
                .await
                .map_err(backend_to_status)?
        } else {
            self.backend
                .create_oci_machine(CreateOciSpec {
                    boot_disk_id,
                    name: format!("vessi-{container_id}"),
                    labels,
                    network_id,
                    cpus: ctr.cpus,
                    memory_bytes: ctr.memory_bytes,
                    worker: self.virtax_worker.clone(),
                    command: ctr.command,
                    args: ctr.args,
                    workdir: ctr.workdir,
                    user: ctr.user,
                    env: ctr.env,
                })
                .await
                .map_err(backend_to_status)?
        };

        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        {
            let mut state = self.state.lock().await;
            if let Some(c) = state.containers.get_mut(&container_id) {
                c.machine_id = Some(machine.id.clone());
                c.phase = ContainerPhase::Running;
                c.started_at_ns = Some(now_ns);
            }
            if let Some(s) = state.sandboxes.get_mut(&ctr.sandbox_id) {
                s.ip = machine.address.clone();
            }
            self.persist_locked(&state)?;
        }

        let full_log_path = resolve_log_path(&log_dir, &ctr.log_path);
        self.start_container_tasks(container_id.clone(), machine.id.clone(), full_log_path)
            .await;

        info!(container_id = %container_id, machine_id = %machine.id, "StartContainer succeeded");
        Ok(Response::new(StartContainerResponse {}))
    }

    async fn stop_container(
        &self,
        request: Request<StopContainerRequest>,
    ) -> Result<Response<StopContainerResponse>, Status> {
        let req = request.into_inner();
        let container_id = req.container_id;
        let force = req.timeout <= 0;

        let machine_id = {
            let state = self.state.lock().await;
            let Some(ctr) = state.containers.get(&container_id) else {
                // Idempotent: stopping an unknown container succeeds.
                return Ok(Response::new(StopContainerResponse {}));
            };
            if ctr.phase == ContainerPhase::Exited {
                return Ok(Response::new(StopContainerResponse {}));
            }
            ctr.machine_id.clone()
        };

        self.abort_container_tasks(&container_id).await;
        if let Some(ref mid) = machine_id {
            self.backend
                .stop_machine(mid, force)
                .await
                .map_err(backend_to_status)?;
        }

        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let mut state = self.state.lock().await;
        if let Some(ctr) = state.containers.get_mut(&container_id) {
            ctr.phase = ContainerPhase::Exited;
            ctr.finished_at_ns.get_or_insert(now_ns);
            ctr.exit_code.get_or_insert(0);
        }
        self.persist_locked(&state)?;

        Ok(Response::new(StopContainerResponse {}))
    }

    async fn remove_container(
        &self,
        request: Request<RemoveContainerRequest>,
    ) -> Result<Response<RemoveContainerResponse>, Status> {
        let container_id = request.into_inner().container_id;

        // Idempotent: removing an unknown container succeeds.
        let ctr = {
            let state = self.state.lock().await;
            let Some(c) = state.containers.get(&container_id).cloned() else {
                return Ok(Response::new(RemoveContainerResponse {}));
            };
            c
        };

        self.cleanup_container_resources(&ctr).await?;

        let mut state = self.state.lock().await;
        state.containers.remove(&container_id);
        self.persist_locked(&state)?;

        Ok(Response::new(RemoveContainerResponse {}))
    }

    async fn list_containers(
        &self,
        request: Request<ListContainersRequest>,
    ) -> Result<Response<ListContainersResponse>, Status> {
        let filter = request.into_inner().filter;
        let state = self.state.lock().await;
        let containers = state
            .containers
            .values()
            .filter(|c| {
                if let Some(ref f) = filter {
                    if !f.id.is_empty() && c.id != f.id {
                        return false;
                    }
                    if !f.pod_sandbox_id.is_empty() && c.sandbox_id != f.pod_sandbox_id {
                        return false;
                    }
                    if let Some(ref st) = f.state
                        && container_phase_to_cri(&c.phase) != st.state
                    {
                        return false;
                    }
                    if !labels_match(&c.labels, &f.label_selector) {
                        return false;
                    }
                }
                true
            })
            .map(|c| Container {
                id: c.id.clone(),
                pod_sandbox_id: c.sandbox_id.clone(),
                metadata: Some(ContainerMetadata {
                    name: c.name.clone(),
                    attempt: c.attempt,
                }),
                image: Some(ImageSpec {
                    image: c.image_ref.clone(),
                    ..Default::default()
                }),
                image_ref: c.image_ref.clone(),
                state: container_phase_to_cri(&c.phase),
                created_at: c.created_at_ns,
                labels: c.labels.clone().into_iter().collect(),
                annotations: c.annotations.clone().into_iter().collect(),
                image_id: c.base_disk_id.clone().unwrap_or_default(),
            })
            .collect();
        Ok(Response::new(ListContainersResponse { containers }))
    }

    async fn stream_containers(
        &self,
        _request: Request<StreamContainersRequest>,
    ) -> Result<Response<Self::StreamContainersStream>, Status> {
        Err(Status::unimplemented("StreamContainers not implemented"))
    }

    async fn container_status(
        &self,
        request: Request<ContainerStatusRequest>,
    ) -> Result<Response<ContainerStatusResponse>, Status> {
        let cid = request.into_inner().container_id;
        let state = self.state.lock().await;
        let c = state
            .containers
            .get(&cid)
            .ok_or_else(|| Status::not_found(format!("container '{cid}' not found")))?;
        let log_dir = state
            .sandboxes
            .get(&c.sandbox_id)
            .map(|s| s.log_directory.as_str())
            .unwrap_or_default();
        let full_log_path = resolve_log_path(log_dir, &c.log_path);

        Ok(Response::new(ContainerStatusResponse {
            status: Some(ContainerStatus {
                id: c.id.clone(),
                metadata: Some(ContainerMetadata {
                    name: c.name.clone(),
                    attempt: c.attempt,
                }),
                state: container_phase_to_cri(&c.phase),
                created_at: c.created_at_ns,
                started_at: c.started_at_ns.unwrap_or(0),
                finished_at: c.finished_at_ns.unwrap_or(0),
                exit_code: c.exit_code.unwrap_or(0),
                image: Some(ImageSpec {
                    image: c.image_ref.clone(),
                    ..Default::default()
                }),
                image_ref: c.image_ref.clone(),
                reason: c.reason.clone().unwrap_or_default(),
                message: String::new(),
                labels: c.labels.clone().into_iter().collect(),
                annotations: c.annotations.clone().into_iter().collect(),
                mounts: vec![],
                log_path: full_log_path.display().to_string(),
                resources: None,
                image_id: c.base_disk_id.clone().unwrap_or_default(),
                user: None,
                stop_signal: Signal::RuntimeDefault as i32,
            }),
            info: HashMap::new(),
        }))
    }

    async fn update_container_resources(
        &self,
        _request: Request<UpdateContainerResourcesRequest>,
    ) -> Result<Response<UpdateContainerResourcesResponse>, Status> {
        Err(Status::unimplemented(
            "UpdateContainerResources not implemented",
        ))
    }

    async fn reopen_container_log(
        &self,
        request: Request<ReopenContainerLogRequest>,
    ) -> Result<Response<ReopenContainerLogResponse>, Status> {
        let cid = request.into_inner().container_id;
        {
            let state = self.state.lock().await;
            if !state.containers.contains_key(&cid) {
                return Err(Status::not_found(format!("container '{cid}' not found")));
            }
        }
        let reopen_tx = self
            .tasks
            .lock()
            .await
            .get(&cid)
            .and_then(|t| t.reopen_tx.clone());
        if let Some(tx) = reopen_tx {
            let _ = tx.send(()).await;
        }
        Ok(Response::new(ReopenContainerLogResponse {}))
    }

    async fn exec_sync(
        &self,
        request: Request<ExecSyncRequest>,
    ) -> Result<Response<ExecSyncResponse>, Status> {
        let req = request.into_inner();
        let cid = req.container_id;
        let machine_id = {
            let state = self.state.lock().await;
            let c = state
                .containers
                .get(&cid)
                .ok_or_else(|| Status::not_found(format!("container '{cid}' not found")))?;
            if c.phase != ContainerPhase::Running {
                return Err(Status::failed_precondition(format!(
                    "container '{cid}' is not running"
                )));
            }
            c.machine_id.clone().ok_or_else(|| {
                Status::failed_precondition(format!("container '{cid}' has no backing machine"))
            })?
        };

        let timeout = (req.timeout > 0).then(|| Duration::from_secs(req.timeout as u64));
        let res = self
            .backend
            .exec_sync(&machine_id, req.cmd, timeout)
            .await
            .map_err(backend_to_status)?;

        Ok(Response::new(ExecSyncResponse {
            stdout: res.stdout,
            stderr: res.stderr,
            exit_code: res.exit_code,
        }))
    }

    async fn exec(&self, _request: Request<ExecRequest>) -> Result<Response<ExecResponse>, Status> {
        Err(Status::unimplemented("streaming Exec is a stretch goal"))
    }

    async fn attach(
        &self,
        _request: Request<AttachRequest>,
    ) -> Result<Response<AttachResponse>, Status> {
        Err(Status::unimplemented("Attach not implemented"))
    }

    async fn port_forward(
        &self,
        _request: Request<PortForwardRequest>,
    ) -> Result<Response<PortForwardResponse>, Status> {
        Err(Status::unimplemented("PortForward not implemented"))
    }

    async fn container_stats(
        &self,
        _request: Request<ContainerStatsRequest>,
    ) -> Result<Response<ContainerStatsResponse>, Status> {
        Err(Status::unimplemented("ContainerStats not implemented"))
    }

    async fn list_container_stats(
        &self,
        _request: Request<ListContainerStatsRequest>,
    ) -> Result<Response<ListContainerStatsResponse>, Status> {
        Ok(Response::new(ListContainerStatsResponse { stats: vec![] }))
    }

    async fn stream_container_stats(
        &self,
        _request: Request<StreamContainerStatsRequest>,
    ) -> Result<Response<Self::StreamContainerStatsStream>, Status> {
        Err(Status::unimplemented(
            "StreamContainerStats not implemented",
        ))
    }

    async fn pod_sandbox_stats(
        &self,
        _request: Request<PodSandboxStatsRequest>,
    ) -> Result<Response<PodSandboxStatsResponse>, Status> {
        Err(Status::unimplemented("PodSandboxStats not implemented"))
    }

    async fn list_pod_sandbox_stats(
        &self,
        _request: Request<ListPodSandboxStatsRequest>,
    ) -> Result<Response<ListPodSandboxStatsResponse>, Status> {
        Ok(Response::new(ListPodSandboxStatsResponse { stats: vec![] }))
    }

    async fn stream_pod_sandbox_stats(
        &self,
        _request: Request<StreamPodSandboxStatsRequest>,
    ) -> Result<Response<Self::StreamPodSandboxStatsStream>, Status> {
        Err(Status::unimplemented(
            "StreamPodSandboxStats not implemented",
        ))
    }

    async fn checkpoint_container(
        &self,
        _request: Request<CheckpointContainerRequest>,
    ) -> Result<Response<CheckpointContainerResponse>, Status> {
        Err(Status::unimplemented(
            "CheckpointContainer not implemented (use CheckpointPod)",
        ))
    }

    async fn checkpoint_pod(
        &self,
        request: Request<CheckpointPodRequest>,
    ) -> Result<Response<CheckpointPodResponse>, Status> {
        let deadline = parse_grpc_timeout(request.metadata())?;
        let req = request.into_inner();

        validate_options_empty(&req.options)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let out_dir = validate_empty_checkpoint_output_dir(&req.output_path)?;

        if req.container_ids.is_empty() {
            return Err(Status::invalid_argument("container_ids must be non-empty"));
        }
        let mut seen = HashSet::new();
        for cid in &req.container_ids {
            if !seen.insert(cid.as_str()) {
                return Err(Status::invalid_argument(format!(
                    "duplicate container id '{cid}' in checkpoint request"
                )));
            }
        }
        if req.container_ids.len() > 1 {
            return Err(Status::invalid_argument(
                "multi-container pods are out of scope for vessi",
            ));
        }
        let target_cid = req.container_ids[0].clone();

        let (ctr, network_id) = {
            let state = self.state.lock().await;
            let sbx = state.sandboxes.get(&req.pod_sandbox_id).ok_or_else(|| {
                Status::not_found(format!("pod sandbox '{}' not found", req.pod_sandbox_id))
            })?;
            if sbx.phase != SandboxPhase::Ready {
                return Err(Status::failed_precondition(format!(
                    "pod sandbox '{}' is not ready",
                    req.pod_sandbox_id
                )));
            }
            let ctr = state
                .containers
                .get(&target_cid)
                .ok_or_else(|| Status::not_found(format!("container '{target_cid}' not found")))?;
            if ctr.sandbox_id != req.pod_sandbox_id {
                return Err(Status::invalid_argument(format!(
                    "container '{target_cid}' does not belong to sandbox '{}'",
                    req.pod_sandbox_id
                )));
            }
            if ctr.phase != ContainerPhase::Running {
                return Err(Status::failed_precondition(format!(
                    "container '{target_cid}' must be running to checkpoint (is {:?})",
                    ctr.phase
                )));
            }
            let net_id = state.network_id.clone().unwrap_or_default();
            (ctr.clone(), net_id)
        };

        let machine_id = ctr.machine_id.clone().ok_or_else(|| {
            Status::failed_precondition(format!("container '{target_cid}' has no backing machine"))
        })?;

        let mut labels = self.base_labels();
        labels.insert(LABEL_SANDBOX_ID.to_string(), req.pod_sandbox_id.clone());
        labels.insert(LABEL_CONTAINER_ID.to_string(), target_cid.clone());
        let point_name = format!("vessi-ckpt-{}", Uuid::new_v4().simple());

        // Track point_id so we can clean it up on timeout or manifest write failure.
        let captured_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let captured_id_task = captured_id.clone();
        let backend = self.backend.clone();

        let capture_res = tokio::time::timeout(deadline, async move {
            let pnt = backend
                .capture_point(&machine_id, &point_name, labels)
                .await?;
            *captured_id_task.lock().await = Some(pnt.id.clone());
            backend.wait_point_ready(&pnt.id).await
        })
        .await;

        let ready_point = match capture_res {
            Ok(Ok(p)) => p,
            Ok(Err(err)) => {
                if let Some(pid) = captured_id.lock().await.take() {
                    let _ = self.backend.remove_point(&pid).await;
                }
                cleanup_partial_manifest_files(&out_dir);
                return Err(backend_to_status(err));
            }
            Err(_) => {
                if let Some(pid) = captured_id.lock().await.take() {
                    let _ = self.backend.remove_point(&pid).await;
                }
                cleanup_partial_manifest_files(&out_dir);
                return Err(Status::deadline_exceeded(
                    "CheckpointPod exceeded caller deadline",
                ));
            }
        };

        let manifest = CheckpointManifest {
            version: MANIFEST_VERSION,
            point_id: ready_point.id.clone(),
            container_name: ctr.name,
            image_ref: ctr.image_ref,
            image_digest: ctr.image_digest,
            command: ctr.command,
            args: ctr.args,
            workdir: ctr.workdir.unwrap_or_default(),
            user: ctr.user.unwrap_or_default(),
            env_hashes: hash_env_map(&ctr.env),
            cpus: ctr.cpus,
            memory_bytes: ctr.memory_bytes,
            network_id,
            deny_egress: ctr.deny_egress,
        };

        if let Err(err) = write_manifest(&out_dir, &manifest) {
            cleanup_partial_manifest_files(&out_dir);
            let _ = self.backend.remove_point(&ready_point.id).await;
            return Err(Status::internal(format!(
                "failed to write checkpoint manifest: {err}"
            )));
        }

        info!(
            sandbox_id = %req.pod_sandbox_id,
            container_id = %target_cid,
            point_id = %ready_point.id,
            output_path = %out_dir.display(),
            "CheckpointPod succeeded"
        );
        Ok(Response::new(CheckpointPodResponse {}))
    }

    async fn restore_pod(
        &self,
        request: Request<RestorePodRequest>,
    ) -> Result<Response<RestorePodResponse>, Status> {
        let deadline = parse_grpc_timeout(request.metadata())?;
        let req = request.into_inner();

        validate_runtime_handler(&req.runtime_handler)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        validate_options_empty(&req.options)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        if req.checkpoint_path.is_empty() {
            return Err(Status::invalid_argument(
                "checkpoint_path must not be empty",
            ));
        }
        let ckpt_dir = PathBuf::from(&req.checkpoint_path);
        if !ckpt_dir.is_absolute() {
            return Err(Status::invalid_argument(
                "checkpoint_path must be an absolute path",
            ));
        }
        let manifest = read_manifest(&ckpt_dir).map_err(|e| {
            Status::invalid_argument(format!(
                "failed to read checkpoint manifest at '{}': {e}",
                ckpt_dir.display()
            ))
        })?;

        let sbx_cfg = req
            .config
            .ok_or_else(|| Status::invalid_argument("missing pod sandbox config"))?;
        validate_sandbox_config(&sbx_cfg).map_err(|e| Status::invalid_argument(e.to_string()))?;

        if req.container_configs.is_empty() {
            return Err(Status::invalid_argument(
                "container_configs must be non-empty",
            ));
        }
        if req.container_configs.len() > 1 {
            return Err(Status::invalid_argument(
                "multi-container pods are out of scope for vessi",
            ));
        }
        let ctr_cfg = req.container_configs[0].clone();
        validate_container_config(&ctr_cfg, 0)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let env = parse_envs(ctr_cfg.envs.clone())?;
        let (cpus, memory_bytes) = parse_resources(&ctr_cfg);
        let requested_image = ctr_cfg
            .image
            .as_ref()
            .map(|i| i.image.as_str())
            .unwrap_or_default();
        let resolved_image = {
            let state = self.state.lock().await;
            find_image_in_state(&state, requested_image)
                .map(|img| img.image_ref.clone())
                .unwrap_or_else(|| requested_image.to_string())
        };
        let expected =
            build_restore_expectation(&ctr_cfg, resolved_image, &env, cpus, memory_bytes);
        validate_restore_compat(&manifest, &expected)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let sbx_id = format!("sbx-{}", Uuid::new_v4().simple());
        let ctr_id = format!("ctr-{}", Uuid::new_v4().simple());
        let mut disk_labels = self.base_labels();
        disk_labels.insert(LABEL_SANDBOX_ID.to_string(), sbx_id.clone());
        disk_labels.insert(LABEL_CONTAINER_ID.to_string(), ctr_id.clone());

        // Copy only the boot disk from the point; do NOT create or start the machine until StartContainer (R10).
        let backend = self.backend.clone();
        let point_id = manifest.point_id.clone();
        let disk_name = format!("vessi-{ctr_id}");
        let copy_res = tokio::time::timeout(deadline, async move {
            let _ = backend.ensure_network(&self.network_name).await?;
            backend
                .copy_point_boot_disk(&point_id, &disk_name, disk_labels)
                .await
        })
        .await;

        let boot_disk = match copy_res {
            Ok(Ok(d)) => d,
            Ok(Err(err)) => return Err(backend_to_status(err)),
            Err(_) => {
                return Err(Status::deadline_exceeded(
                    "RestorePod exceeded caller deadline",
                ));
            }
        };

        let sbx_meta = sbx_cfg
            .metadata
            .ok_or_else(|| Status::invalid_argument("missing sandbox metadata"))?;
        let ctr_meta = ctr_cfg
            .metadata
            .clone()
            .ok_or_else(|| Status::invalid_argument("missing container metadata"))?;
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();

        let sbx_record = SandboxRecord {
            id: sbx_id.clone(),
            name: sbx_meta.name,
            namespace: sbx_meta.namespace,
            uid: sbx_meta.uid,
            attempt: sbx_meta.attempt,
            phase: SandboxPhase::Ready,
            created_at_ns: now_ns,
            log_directory: sbx_cfg.log_directory,
            annotations: sbx_cfg.annotations.into_iter().collect(),
            labels: sbx_cfg.labels.into_iter().collect(),
            restore_from: None,
            ip: None,
        };

        let user = parse_user(&ctr_cfg);
        let workdir = if ctr_cfg.working_dir.is_empty() {
            None
        } else {
            Some(ctr_cfg.working_dir)
        };
        let ctr_record = ContainerRecord {
            id: ctr_id.clone(),
            sandbox_id: sbx_id.clone(),
            name: ctr_meta.name.clone(),
            attempt: ctr_meta.attempt,
            image_ref: manifest.image_ref,
            image_digest: manifest.image_digest,
            command: ctr_cfg.command,
            args: ctr_cfg.args,
            workdir,
            user,
            env,
            cpus,
            memory_bytes,
            base_disk_id: None,
            boot_disk_id: Some(boot_disk.id.clone()),
            machine_id: None,
            from_point_id: Some(manifest.point_id.clone()),
            deny_egress: manifest.deny_egress,
            log_path: ctr_cfg.log_path,
            phase: ContainerPhase::Created,
            created_at_ns: now_ns,
            started_at_ns: None,
            finished_at_ns: None,
            exit_code: None,
            reason: None,
            labels: ctr_cfg.labels.into_iter().collect(),
            annotations: ctr_cfg.annotations.into_iter().collect(),
        };

        let mut state = self.state.lock().await;
        if state.network_id.is_none() && !manifest.network_id.is_empty() {
            state.network_id = Some(manifest.network_id);
        }
        state.sandboxes.insert(sbx_id.clone(), sbx_record);
        state.containers.insert(ctr_id.clone(), ctr_record);
        if let Err(err) = self.persist_locked(&state) {
            state.containers.remove(&ctr_id);
            state.sandboxes.remove(&sbx_id);
            drop(state);
            let _ = self.backend.remove_disk(&boot_disk.id).await;
            return Err(err);
        }

        info!(
            sandbox_id = %sbx_id,
            container_id = %ctr_id,
            point_id = %manifest.point_id,
            "RestorePod succeeded (container in CREATED state)"
        );
        Ok(Response::new(RestorePodResponse {
            pod_sandbox_id: sbx_id,
            restored_containers: vec![RestoredContainer {
                name: ctr_meta.name,
                container_id: ctr_id,
            }],
        }))
    }

    async fn get_container_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<Self::GetContainerEventsStream>, Status> {
        Err(Status::unimplemented("GetContainerEvents not implemented"))
    }

    async fn list_metric_descriptors(
        &self,
        _request: Request<ListMetricDescriptorsRequest>,
    ) -> Result<Response<ListMetricDescriptorsResponse>, Status> {
        Ok(Response::new(ListMetricDescriptorsResponse {
            descriptors: vec![],
        }))
    }

    async fn list_pod_sandbox_metrics(
        &self,
        _request: Request<ListPodSandboxMetricsRequest>,
    ) -> Result<Response<ListPodSandboxMetricsResponse>, Status> {
        Ok(Response::new(ListPodSandboxMetricsResponse {
            pod_metrics: vec![],
        }))
    }

    async fn stream_pod_sandbox_metrics(
        &self,
        _request: Request<StreamPodSandboxMetricsRequest>,
    ) -> Result<Response<Self::StreamPodSandboxMetricsStream>, Status> {
        Err(Status::unimplemented(
            "StreamPodSandboxMetrics not implemented",
        ))
    }

    async fn update_pod_sandbox_resources(
        &self,
        _request: Request<UpdatePodSandboxResourcesRequest>,
    ) -> Result<Response<UpdatePodSandboxResourcesResponse>, Status> {
        Err(Status::unimplemented(
            "UpdatePodSandboxResources not implemented",
        ))
    }
}

#[tonic::async_trait]
impl ImageService for VessiService {
    type StreamImagesStream = BoxStream<StreamImagesResponse>;

    async fn list_images(
        &self,
        request: Request<ListImagesRequest>,
    ) -> Result<Response<ListImagesResponse>, Status> {
        let filter_ref = request
            .into_inner()
            .filter
            .and_then(|f| f.image)
            .map(|i| i.image)
            .unwrap_or_default();

        let state = self.state.lock().await;
        let images = state
            .images
            .values()
            .filter(|img| {
                filter_ref.is_empty() || img.id == filter_ref || img.image_ref == filter_ref
            })
            .map(|img| Image {
                id: img.id.clone(),
                repo_tags: img.repo_tags.clone(),
                repo_digests: img.repo_digests.clone(),
                size: img.size_bytes,
                uid: None,
                username: String::new(),
                spec: Some(ImageSpec {
                    image: img.image_ref.clone(),
                    ..Default::default()
                }),
                pinned: false,
            })
            .collect();
        Ok(Response::new(ListImagesResponse { images }))
    }

    async fn stream_images(
        &self,
        _request: Request<StreamImagesRequest>,
    ) -> Result<Response<Self::StreamImagesStream>, Status> {
        Err(Status::unimplemented("StreamImages not implemented"))
    }

    async fn image_status(
        &self,
        request: Request<ImageStatusRequest>,
    ) -> Result<Response<ImageStatusResponse>, Status> {
        let image_ref = request
            .into_inner()
            .image
            .map(|i| i.image)
            .unwrap_or_default();
        let state = self.state.lock().await;
        let image = find_image_in_state(&state, &image_ref).map(|img| Image {
            id: img.id.clone(),
            repo_tags: img.repo_tags.clone(),
            repo_digests: img.repo_digests.clone(),
            size: img.size_bytes,
            uid: None,
            username: String::new(),
            spec: Some(ImageSpec {
                image: img.image_ref.clone(),
                ..Default::default()
            }),
            pinned: false,
        });
        Ok(Response::new(ImageStatusResponse {
            image,
            info: HashMap::new(),
        }))
    }

    async fn pull_image(
        &self,
        request: Request<PullImageRequest>,
    ) -> Result<Response<PullImageResponse>, Status> {
        let image_ref = request
            .into_inner()
            .image
            .map(|i| i.image)
            .unwrap_or_default();
        if image_ref.is_empty() {
            return Err(Status::invalid_argument("missing image reference"));
        }

        let mut labels = self.base_labels();
        labels.insert(LABEL_IMAGE_REF.to_string(), image_ref.clone());

        let disk = self
            .backend
            .pull_image(&image_ref, labels)
            .await
            .map_err(backend_to_status)?;

        let record = ImageRecord {
            id: disk.id.clone(),
            image_ref: image_ref.clone(),
            size_bytes: disk.size_bytes,
            repo_tags: vec![image_ref],
            repo_digests: vec![],
        };

        let mut state = self.state.lock().await;
        state.images.insert(disk.id.clone(), record);
        self.persist_locked(&state)?;

        Ok(Response::new(PullImageResponse { image_ref: disk.id }))
    }

    async fn pull_security_profile(
        &self,
        _request: Request<PullSecurityProfileRequest>,
    ) -> Result<Response<PullSecurityProfileResponse>, Status> {
        Err(Status::unimplemented(
            "SecurityProfileInvalid: PullSecurityProfile not implemented",
        ))
    }

    async fn list_security_profiles(
        &self,
        _request: Request<ListSecurityProfilesRequest>,
    ) -> Result<Response<ListSecurityProfilesResponse>, Status> {
        Err(Status::unimplemented(
            "SecurityProfileInvalid: ListSecurityProfiles not implemented",
        ))
    }

    async fn remove_security_profile(
        &self,
        _request: Request<RemoveSecurityProfileRequest>,
    ) -> Result<Response<RemoveSecurityProfileResponse>, Status> {
        Err(Status::unimplemented(
            "SecurityProfileInvalid: RemoveSecurityProfile not implemented",
        ))
    }

    async fn remove_image(
        &self,
        request: Request<RemoveImageRequest>,
    ) -> Result<Response<RemoveImageResponse>, Status> {
        let ref_or_id = request
            .into_inner()
            .image
            .map(|i| i.image)
            .unwrap_or_default();

        // Idempotent: removing an unknown image succeeds.
        let disk_id = {
            let state = self.state.lock().await;
            find_image_in_state(&state, &ref_or_id).map(|i| i.id.clone())
        };
        if let Some(id) = disk_id {
            self.backend
                .remove_disk(&id)
                .await
                .map_err(backend_to_status)?;
            let mut state = self.state.lock().await;
            state.images.remove(&id);
            self.persist_locked(&state)?;
        }
        Ok(Response::new(RemoveImageResponse {}))
    }

    async fn image_fs_info(
        &self,
        _request: Request<ImageFsInfoRequest>,
    ) -> Result<Response<ImageFsInfoResponse>, Status> {
        let now = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        Ok(Response::new(ImageFsInfoResponse {
            image_filesystems: vec![FilesystemUsage {
                timestamp: now,
                fs_id: Some(FilesystemIdentifier {
                    mountpoint: self.store.dir().display().to_string(),
                }),
                used_bytes: Some(UInt64Value { value: 0 }),
                inodes_used: Some(UInt64Value { value: 0 }),
            }],
            container_filesystems: vec![],
        }))
    }
}

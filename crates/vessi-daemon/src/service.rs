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
    AdoptionSpec, ContainerPhase, ContainerRecord, ImageRecord, OwnershipState, SandboxPhase,
    SandboxRecord, StateStore, VessiState,
};
use vessi_core::validation::{
    validate_container_config, validate_options_empty, validate_runtime_handler,
    validate_sandbox_config,
};
use vessi_core::{
    ADOPT_MACHINE_ANNOTATION, CRI_API_VERSION, EXPECTED_EPOCH_ANNOTATION, LABEL_BOOT_DISK_ID,
    LABEL_CONTAINER_ID, LABEL_IMAGE_DIGEST, LABEL_IMAGE_REF, LABEL_MANAGED, LABEL_MIGRATION_TOKEN,
    LABEL_NODE, LABEL_OWNER_EPOCH, LABEL_SANDBOX_ID, MIGRATION_TOKEN_ANNOTATION,
    RESTORE_ANNOTATION, RUNTIME_NAME, RUNTIME_VERSION,
};
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;

use crate::logs::spawn_log_pump;
use crate::reconcile::{ended_to_exit_code, reconcile_on_startup_with_worker};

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
    pub(crate) backend: Arc<dyn VirtaxBackend>,
    pub(crate) store: Arc<StateStore>,
    pub(crate) state: Arc<Mutex<VessiState>>,
    tasks: Arc<Mutex<HashMap<String, ContainerTasks>>>,
    container_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    pub(crate) node_name: String,
    network_name: String,
    pub(crate) virtax_worker: Option<String>,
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
            container_locks: Arc::new(Mutex::new(HashMap::new())),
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

    pub(crate) async fn lock_container(&self, container_id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.container_locks.lock().await;
        locks
            .entry(container_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn drop_container_lock_entry(&self, container_id: &str) {
        self.container_locks.lock().await.remove(container_id);
    }

    /// Reconciles local persisted state against Virtax across all per-container locks.
    pub async fn reconcile(&self) -> Result<(), BackendError> {
        let mut cids: Vec<String> = {
            let state = self.state.lock().await;
            state.containers.keys().cloned().collect()
        };
        cids.sort();
        let mut lock_arcs = Vec::with_capacity(cids.len());
        for cid in &cids {
            lock_arcs.push(self.lock_container(cid).await);
        }
        let mut _guards = Vec::with_capacity(lock_arcs.len());
        for arc in &lock_arcs {
            _guards.push(arc.lock().await);
        }
        let mut state = self.state.lock().await;
        reconcile_on_startup_with_worker(
            &self.backend,
            &self.store,
            &mut state,
            &self.node_name,
            &self.network_name,
            self.virtax_worker.as_deref(),
        )
        .await
    }

    /// Resumes log pumps and exit watchers for owned containers already `Running` after restart (R6).
    pub async fn resume_running_tasks(&self) {
        let to_resume: Vec<(String, String, PathBuf)> = {
            let state = self.state.lock().await;
            state
                .containers
                .values()
                .filter(|c| {
                    c.phase == ContainerPhase::Running
                        && c.machine_id.is_some()
                        && matches!(c.ownership, OwnershipState::Owned { .. })
                })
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

    pub(crate) async fn ensure_container_tasks_running(
        &self,
        container_id: String,
        machine_id: String,
        full_log_path: PathBuf,
    ) {
        let already_running = self.tasks.lock().await.contains_key(&container_id);
        if !already_running {
            self.start_container_tasks(container_id, machine_id, full_log_path)
                .await;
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

    pub(crate) fn persist_locked(&self, state: &VessiState) -> Result<(), Status> {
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
                        if let Some(ctr) = state.containers.get_mut(&cid_watch)
                            && !matches!(ctr.ownership, OwnershipState::Relinquished { .. })
                        {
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

    pub(crate) async fn abort_container_tasks(&self, container_id: &str) {
        if let Some(t) = self.tasks.lock().await.remove(container_id) {
            t.abort();
        }
    }

    async fn cleanup_owned_container_resources(
        &self,
        ctr: &ContainerRecord,
        _guard: &tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<(), Status> {
        if !matches!(ctr.ownership, OwnershipState::Owned { .. }) {
            return Err(Status::failed_precondition(format!(
                "container '{}' cannot be cleaned up while ownership is {:?}",
                ctr.id, ctr.ownership
            )));
        }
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

pub(crate) fn backend_to_status(err: BackendError) -> Status {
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

pub(crate) fn resolve_log_path(log_directory: &str, log_path: &str) -> PathBuf {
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
        let adopt_machine = config.annotations.get(ADOPT_MACHINE_ANNOTATION).cloned();
        let mig_token = config.annotations.get(MIGRATION_TOKEN_ANNOTATION).cloned();
        let expected_epoch_raw = config.annotations.get(EXPECTED_EPOCH_ANNOTATION).cloned();

        if restore_from.is_some()
            && (adopt_machine.is_some() || mig_token.is_some() || expected_epoch_raw.is_some())
        {
            return Err(Status::invalid_argument(format!(
                "'{RESTORE_ANNOTATION}' cannot be combined with live-migration adoption annotations"
            )));
        }

        if let Some(ref name) = restore_from {
            let ckpt_dir = self.store.checkpoints_dir().join(name);
            read_manifest(&ckpt_dir).map_err(|e| {
                Status::failed_precondition(format!(
                    "restore annotation '{RESTORE_ANNOTATION}={name}' is invalid or missing: {e}"
                ))
            })?;
        }

        let adoption =
            if adopt_machine.is_some() || mig_token.is_some() || expected_epoch_raw.is_some() {
                let machine_id = adopt_machine.filter(|s| !s.is_empty()).ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "missing or empty annotation '{ADOPT_MACHINE_ANNOTATION}'"
                    ))
                })?;
                let token = mig_token.filter(|s| !s.is_empty()).ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "missing or empty annotation '{MIGRATION_TOKEN_ANNOTATION}'"
                    ))
                })?;
                let epoch_str = expected_epoch_raw.ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "missing annotation '{EXPECTED_EPOCH_ANNOTATION}'"
                    ))
                })?;
                let expected_epoch: u64 = epoch_str.parse().map_err(|_| {
                    Status::invalid_argument(format!(
                        "invalid '{EXPECTED_EPOCH_ANNOTATION}' value '{epoch_str}'"
                    ))
                })?;
                if expected_epoch < 2 {
                    return Err(Status::invalid_argument(format!(
                        "'{EXPECTED_EPOCH_ANNOTATION}' must be >= 2 (got {expected_epoch})"
                    )));
                }
                self.backend.get_machine(&machine_id).await.map_err(|e| {
                    Status::failed_precondition(format!("cannot adopt machine '{machine_id}': {e}"))
                })?;
                Some(AdoptionSpec {
                    machine_id,
                    token,
                    expected_epoch,
                })
            } else {
                None
            };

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
            adoption: adoption.clone(),
            ip: None,
        };

        let mut state = self.state.lock().await;
        if let Some(ref adopt) = adoption
            && (state
                .containers
                .values()
                .any(|c| c.machine_id.as_deref() == Some(adopt.machine_id.as_str()))
                || state.sandboxes.values().any(|s| {
                    s.adoption
                        .as_ref()
                        .is_some_and(|a| a.machine_id == adopt.machine_id)
                }))
        {
            return Err(Status::already_exists(format!(
                "machine '{}' is already referenced by a local sandbox or container",
                adopt.machine_id
            )));
        }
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
        let mut cids: Vec<String> = {
            let state = self.state.lock().await;
            if !state.sandboxes.contains_key(&sbx_id) {
                return Ok(Response::new(StopPodSandboxResponse {}));
            }
            state
                .containers
                .values()
                .filter(|c| c.sandbox_id == sbx_id)
                .map(|c| c.id.clone())
                .collect()
        };
        cids.sort();

        // Acquire per-container locks in sorted order before inspecting or mutating state.
        let mut lock_arcs = Vec::with_capacity(cids.len());
        for cid in &cids {
            lock_arcs.push(self.lock_container(cid).await);
        }
        let mut _guards = Vec::with_capacity(lock_arcs.len());
        for arc in &lock_arcs {
            _guards.push(arc.lock().await);
        }

        let containers_to_stop: Vec<ContainerRecord> = {
            let state = self.state.lock().await;
            if !state.sandboxes.contains_key(&sbx_id) {
                return Ok(Response::new(StopPodSandboxResponse {}));
            }
            let ctrs: Vec<ContainerRecord> = cids
                .iter()
                .filter_map(|cid| state.containers.get(cid).cloned())
                .collect();
            for ctr in &ctrs {
                if matches!(
                    ctr.ownership,
                    OwnershipState::FrozenForMove { .. } | OwnershipState::Adopting { .. }
                ) {
                    return Err(Status::failed_precondition(format!(
                        "sandbox '{sbx_id}' cannot be stopped while container '{}' is in ownership state {:?}",
                        ctr.id, ctr.ownership
                    )));
                }
            }
            ctrs
        };

        for ctr in &containers_to_stop {
            self.abort_container_tasks(&ctr.id).await;
            if matches!(ctr.ownership, OwnershipState::Owned { .. })
                && ctr.phase != ContainerPhase::Exited
                && let Some(ref m) = ctr.machine_id
            {
                self.backend
                    .stop_machine(m, true)
                    .await
                    .map_err(backend_to_status)?;
            }
        }

        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let mut state = self.state.lock().await;
        for ctr in containers_to_stop {
            if let Some(c) = state.containers.get_mut(&ctr.id)
                && c.phase != ContainerPhase::Exited
            {
                c.phase = ContainerPhase::Exited;
                c.finished_at_ns.get_or_insert(now_ns);
                c.exit_code.get_or_insert(0);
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

        let mut cids: Vec<String> = {
            let state = self.state.lock().await;
            if !state.sandboxes.contains_key(&sbx_id) {
                return Ok(Response::new(RemovePodSandboxResponse {}));
            }
            state
                .containers
                .values()
                .filter(|c| c.sandbox_id == sbx_id)
                .map(|c| c.id.clone())
                .collect()
        };
        cids.sort();

        // Acquire per-container locks in sorted order before inspecting or mutating state.
        let mut lock_arcs = Vec::with_capacity(cids.len());
        for cid in &cids {
            lock_arcs.push(self.lock_container(cid).await);
        }
        let mut guards = Vec::with_capacity(lock_arcs.len());
        for arc in &lock_arcs {
            guards.push(arc.lock().await);
        }

        let containers: Vec<ContainerRecord> = {
            let state = self.state.lock().await;
            if !state.sandboxes.contains_key(&sbx_id) {
                return Ok(Response::new(RemovePodSandboxResponse {}));
            }
            let ctrs: Vec<ContainerRecord> = cids
                .iter()
                .filter_map(|cid| state.containers.get(cid).cloned())
                .collect();
            for ctr in &ctrs {
                if matches!(
                    ctr.ownership,
                    OwnershipState::FrozenForMove { .. } | OwnershipState::Adopting { .. }
                ) {
                    return Err(Status::failed_precondition(format!(
                        "sandbox '{sbx_id}' cannot be removed while container '{}' is in ownership state {:?}",
                        ctr.id, ctr.ownership
                    )));
                }
            }
            ctrs
        };

        for ctr in &containers {
            match ctr.ownership {
                OwnershipState::Owned { .. } => {
                    let idx = cids
                        .iter()
                        .position(|id| id == &ctr.id)
                        .ok_or_else(|| Status::internal("missing container lock guard"))?;
                    self.cleanup_owned_container_resources(ctr, &guards[idx])
                        .await?;
                }
                OwnershipState::Relinquished { .. } => {
                    self.abort_container_tasks(&ctr.id).await;
                }
                OwnershipState::FrozenForMove { .. } | OwnershipState::Adopting { .. } => {
                    return Err(Status::failed_precondition(format!(
                        "sandbox '{sbx_id}' cannot be removed while container '{}' is in ownership state {:?}",
                        ctr.id, ctr.ownership
                    )));
                }
            }
        }

        let mut state = self.state.lock().await;
        for ctr in &containers {
            state.containers.remove(&ctr.id);
        }
        state.sandboxes.remove(&sbx_id);
        self.persist_locked(&state)?;
        drop(state);
        drop(guards);

        for cid in &cids {
            self.drop_container_lock_entry(cid).await;
        }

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

        let (adoption, restore_from, base_disk_info, resolved_image, resolved_digest) = {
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
            if let Some(ref adopt) = sbx.adoption {
                let (res_ref, res_digest) =
                    if let Some(img) = find_image_in_state(&state, requested_image) {
                        (
                            img.image_ref.clone(),
                            img.repo_digests.first().cloned().unwrap_or_default(),
                        )
                    } else {
                        let d = if requested_image.contains("@sha256:") {
                            requested_image.to_string()
                        } else {
                            String::new()
                        };
                        (requested_image.to_string(), d)
                    };
                (
                    Some(adopt.clone()),
                    None,
                    None,
                    Some(res_ref),
                    Some(res_digest),
                )
            } else if let Some(ref ckpt_name) = sbx.restore_from {
                let resolved = find_image_in_state(&state, requested_image)
                    .map(|img| img.image_ref.clone())
                    .unwrap_or_else(|| requested_image.to_string());
                (None, Some(ckpt_name.clone()), None, Some(resolved), None)
            } else {
                let img = find_image_in_state(&state, requested_image).ok_or_else(|| {
                    Status::not_found(format!(
                        "image '{requested_image}' has not been pulled on this node"
                    ))
                })?;
                let digest = img.repo_digests.first().cloned().unwrap_or_default();
                (
                    None,
                    None,
                    Some((img.id.clone(), img.image_ref.clone(), digest)),
                    None,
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

        // Adoption skips disk/VM creation and validates image identity against source machine labels.
        let (
            base_disk_id,
            boot_disk_id,
            machine_id,
            image_ref,
            image_digest,
            from_point_id,
            deny_egress,
            ownership,
        ) = if let Some(adopt) = adoption {
            let machine = self
                .backend
                .get_machine(&adopt.machine_id)
                .await
                .map_err(|e| {
                    Status::failed_precondition(format!(
                        "cannot adopt machine '{}': {e}",
                        adopt.machine_id
                    ))
                })?;
            let src_ref = machine.labels.get(LABEL_IMAGE_REF).ok_or_else(|| {
                Status::failed_precondition(format!(
                    "source machine '{}' is missing '{LABEL_IMAGE_REF}' label",
                    adopt.machine_id
                ))
            })?;
            let src_digest = machine
                .labels
                .get(LABEL_IMAGE_DIGEST)
                .cloned()
                .unwrap_or_default();
            let req_ref = resolved_image.unwrap_or_default();
            let req_digest = resolved_digest.unwrap_or_default();
            if req_ref != *src_ref {
                return Err(Status::failed_precondition(format!(
                    "adoption image mismatch: requested '{req_ref}', source machine runs '{src_ref}'"
                )));
            }
            if !req_digest.is_empty() && !src_digest.is_empty() && req_digest != src_digest {
                return Err(Status::failed_precondition(format!(
                    "adoption image digest mismatch: requested '{req_digest}', source machine runs '{src_digest}'"
                )));
            }
            (
                None,
                None,
                Some(adopt.machine_id),
                src_ref.clone(),
                src_digest,
                machine.from_point,
                false,
                OwnershipState::Adopting {
                    epoch: adopt.expected_epoch,
                    token: adopt.token,
                },
            )
        } else if let Some(ckpt_name) = restore_from {
            // R12: annotation-based restore validates strictly and never falls back to cold boot.
            let ckpt_dir = self.store.checkpoints_dir().join(&ckpt_name);
            let manifest = read_manifest(&ckpt_dir).map_err(|e| {
                Status::failed_precondition(format!(
                    "restore checkpoint '{ckpt_name}' is invalid or missing: {e}"
                ))
            })?;
            let expected = build_restore_expectation(
                &config,
                resolved_image.unwrap_or_default(),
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
                Some(boot_disk.id),
                None,
                manifest.image_ref,
                manifest.image_digest,
                Some(manifest.point_id),
                manifest.deny_egress,
                OwnershipState::Owned { epoch: 1 },
            )
        } else {
            let (base_id, img_ref, img_digest) =
                base_disk_info.ok_or_else(|| Status::internal("missing base image metadata"))?;
            let boot_disk = self
                .backend
                .copy_disk(&base_id, &format!("vessi-{container_id}"), disk_labels)
                .await
                .map_err(backend_to_status)?;
            (
                Some(base_id),
                Some(boot_disk.id),
                None,
                img_ref,
                img_digest,
                None,
                false,
                OwnershipState::Owned { epoch: 1 },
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

        let cleanup_boot_disk = boot_disk_id.clone();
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
            boot_disk_id,
            machine_id,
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
            ownership,
        };

        let mut state = self.state.lock().await;
        state.containers.insert(container_id.clone(), record);
        if let Err(err) = self.persist_locked(&state) {
            state.containers.remove(&container_id);
            drop(state);
            if let Some(disk_id) = cleanup_boot_disk {
                let _ = self.backend.remove_disk(&disk_id).await;
            }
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
        let lock = self.lock_container(&container_id).await;
        let _guard = lock.lock().await;

        let (ctr, sbx_adoption, log_dir) = {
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
            let (sbx_adoption, log_dir) = state
                .sandboxes
                .get(&ctr.sandbox_id)
                .map(|s| (s.adoption.clone(), s.log_directory.clone()))
                .unwrap_or((None, String::new()));
            (ctr, sbx_adoption, log_dir)
        };

        if let Some(adopt) = sbx_adoption {
            // Check no other local container already references this machine.
            {
                let state = self.state.lock().await;
                if state.containers.values().any(|c| {
                    c.id != container_id
                        && c.machine_id.as_deref() == Some(adopt.machine_id.as_str())
                }) {
                    return Err(Status::already_exists(format!(
                        "machine '{}' is already owned by another local container",
                        adopt.machine_id
                    )));
                }
            }

            let machine = self
                .backend
                .get_machine(&adopt.machine_id)
                .await
                .map_err(backend_to_status)?;
            if machine.phase != MachinePhase::Running {
                return Err(Status::failed_precondition(format!(
                    "cannot adopt machine '{}' in phase {:?}",
                    adopt.machine_id, machine.phase
                )));
            }
            if machine.moving_to.is_some() || machine.arriving_from.is_some() {
                return Err(Status::failed_precondition(format!(
                    "cannot adopt machine '{}' while move is still in flight",
                    adopt.machine_id
                )));
            }
            if let Some(ref expected_worker) = self.virtax_worker
                && machine.on_worker.as_deref() != Some(expected_worker.as_str())
            {
                return Err(Status::failed_precondition(format!(
                    "machine '{}' is on worker {:?}, expected '{}'",
                    adopt.machine_id, machine.on_worker, expected_worker
                )));
            }

            let pre_adopt_ok = machine
                .labels
                .get(LABEL_MIGRATION_TOKEN)
                .map(String::as_str)
                == Some(adopt.token.as_str())
                && machine
                    .labels
                    .get(LABEL_OWNER_EPOCH)
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_some_and(|src_epoch| src_epoch + 1 == adopt.expected_epoch);
            let idempotent_retry_ok = machine.labels.get(LABEL_NODE).map(String::as_str)
                == Some(self.node_name.as_str())
                && machine.labels.get(LABEL_CONTAINER_ID).map(String::as_str)
                    == Some(container_id.as_str())
                && machine
                    .labels
                    .get(LABEL_OWNER_EPOCH)
                    .and_then(|s| s.parse::<u64>().ok())
                    == Some(adopt.expected_epoch);
            if !pre_adopt_ok && !idempotent_retry_ok {
                return Err(Status::failed_precondition(format!(
                    "machine '{}' labels do not authorize adoption for token '{}' at epoch {}",
                    adopt.machine_id, adopt.token, adopt.expected_epoch
                )));
            }

            // Step A: Persist Adopting(E+1, token) BEFORE updating Virtax ownership labels.
            let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
            {
                let mut state = self.state.lock().await;
                if let Some(c) = state.containers.get_mut(&container_id) {
                    c.ownership = OwnershipState::Adopting {
                        epoch: adopt.expected_epoch,
                        token: adopt.token.clone(),
                    };
                    c.started_at_ns = Some(now_ns);
                }
                if let Some(s) = state.sandboxes.get_mut(&ctr.sandbox_id) {
                    s.ip = machine.address.clone();
                }
                self.persist_locked(&state)?;
            }

            // Step B: Update Virtax ownership labels (preserving image/boot-disk metadata).
            let mut updated_labels = machine.labels.clone();
            updated_labels.insert(LABEL_MANAGED.to_string(), "true".to_string());
            updated_labels.insert(LABEL_NODE.to_string(), self.node_name.clone());
            updated_labels.insert(LABEL_SANDBOX_ID.to_string(), ctr.sandbox_id.clone());
            updated_labels.insert(LABEL_CONTAINER_ID.to_string(), container_id.clone());
            updated_labels.insert(
                LABEL_OWNER_EPOCH.to_string(),
                adopt.expected_epoch.to_string(),
            );
            updated_labels.remove(LABEL_MIGRATION_TOKEN);
            self.backend
                .update_machine_labels(&adopt.machine_id, updated_labels)
                .await
                .map_err(backend_to_status)?;

            // Step C: Persist Owned(E+1) + Running AFTER Virtax label update succeeds.
            {
                let mut state = self.state.lock().await;
                if let Some(c) = state.containers.get_mut(&container_id) {
                    c.ownership = OwnershipState::Owned {
                        epoch: adopt.expected_epoch,
                    };
                    c.phase = ContainerPhase::Running;
                }
                self.persist_locked(&state)?;
            }

            let full_log_path = resolve_log_path(&log_dir, &ctr.log_path);
            self.start_container_tasks(
                container_id.clone(),
                adopt.machine_id.clone(),
                full_log_path,
            )
            .await;

            info!(
                container_id = %container_id,
                machine_id = %adopt.machine_id,
                epoch = adopt.expected_epoch,
                "StartContainer adopted live-migrated machine"
            );
            return Ok(Response::new(StartContainerResponse {}));
        }

        let network_id = self.ensure_network_id().await?;
        let boot_disk_id = ctr.boot_disk_id.clone().ok_or_else(|| {
            Status::failed_precondition(format!("container '{container_id}' has no boot disk"))
        })?;

        let mut labels = self.base_labels();
        labels.insert(LABEL_SANDBOX_ID.to_string(), ctr.sandbox_id.clone());
        labels.insert(LABEL_CONTAINER_ID.to_string(), container_id.clone());
        labels.insert(LABEL_OWNER_EPOCH.to_string(), "1".to_string());
        labels.insert(LABEL_IMAGE_REF.to_string(), ctr.image_ref.clone());
        labels.insert(LABEL_BOOT_DISK_ID.to_string(), boot_disk_id.clone());
        if !ctr.image_digest.is_empty() {
            labels.insert(LABEL_IMAGE_DIGEST.to_string(), ctr.image_digest.clone());
        }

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
        let lock = self.lock_container(&container_id).await;
        let _guard = lock.lock().await;

        let (ownership, phase, machine_id) = {
            let state = self.state.lock().await;
            let Some(ctr) = state.containers.get(&container_id) else {
                // Idempotent: stopping an unknown container succeeds.
                return Ok(Response::new(StopContainerResponse {}));
            };
            (
                ctr.ownership.clone(),
                ctr.phase.clone(),
                ctr.machine_id.clone(),
            )
        };

        match ownership {
            OwnershipState::FrozenForMove { .. } | OwnershipState::Adopting { .. } => {
                return Err(Status::failed_precondition(format!(
                    "container '{container_id}' cannot be stopped while ownership is {ownership:?}"
                )));
            }
            OwnershipState::Relinquished { .. } => {
                self.abort_container_tasks(&container_id).await;
                let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
                let mut state = self.state.lock().await;
                if let Some(ctr) = state.containers.get_mut(&container_id)
                    && ctr.phase != ContainerPhase::Exited
                {
                    ctr.phase = ContainerPhase::Exited;
                    ctr.finished_at_ns.get_or_insert(now_ns);
                    ctr.exit_code.get_or_insert(0);
                }
                self.persist_locked(&state)?;
                return Ok(Response::new(StopContainerResponse {}));
            }
            OwnershipState::Owned { .. } => {}
        }

        if phase == ContainerPhase::Exited {
            return Ok(Response::new(StopContainerResponse {}));
        }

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
        let lock = self.lock_container(&container_id).await;
        let guard = lock.lock().await;

        // Idempotent: removing an unknown container succeeds.
        let ctr = {
            let state = self.state.lock().await;
            let Some(c) = state.containers.get(&container_id).cloned() else {
                drop(state);
                drop(guard);
                self.drop_container_lock_entry(&container_id).await;
                return Ok(Response::new(RemoveContainerResponse {}));
            };
            c
        };

        match ctr.ownership {
            OwnershipState::FrozenForMove { .. } | OwnershipState::Adopting { .. } => {
                return Err(Status::failed_precondition(format!(
                    "container '{container_id}' cannot be removed while ownership is {:?}",
                    ctr.ownership
                )));
            }
            OwnershipState::Relinquished { .. } => {
                self.abort_container_tasks(&container_id).await;
            }
            OwnershipState::Owned { .. } => {
                self.cleanup_owned_container_resources(&ctr, &guard).await?;
            }
        }

        let mut state = self.state.lock().await;
        state.containers.remove(&container_id);
        self.persist_locked(&state)?;
        drop(state);
        drop(guard);
        self.drop_container_lock_entry(&container_id).await;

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
            if !matches!(c.ownership, OwnershipState::Owned { .. }) {
                return Err(Status::failed_precondition(format!(
                    "container '{cid}' cannot execute commands while ownership is {:?}",
                    c.ownership
                )));
            }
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
        let lock = self.lock_container(&target_cid).await;
        let _guard = lock.lock().await;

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
            if !matches!(ctr.ownership, OwnershipState::Owned { .. }) {
                return Err(Status::failed_precondition(format!(
                    "container '{target_cid}' cannot be checkpointed while ownership is {:?}",
                    ctr.ownership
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
            adoption: None,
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
            ownership: OwnershipState::Owned { epoch: 1 },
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

        let repo_digests = if image_ref.contains("@sha256:") {
            vec![image_ref.clone()]
        } else {
            vec![]
        };
        let record = ImageRecord {
            id: disk.id.clone(),
            image_ref: image_ref.clone(),
            size_bytes: disk.size_bytes,
            repo_tags: vec![image_ref],
            repo_digests,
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

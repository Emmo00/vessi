pub mod fake;
pub mod real;

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use thiserror::Error;
use tokio_stream::Stream;

pub use fake::FakeVirtaxBackend;
pub use real::RealVirtaxBackend;

#[derive(Debug, Error)]
pub enum BackendError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("deadline exceeded: {0}")]
    DeadlineExceeded(String),
    #[error("move called off: {0}")]
    MoveCalledOff(String),
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("backend error: {0}")]
    Other(String),
}

pub type BackendResult<T> = Result<T, BackendError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachinePhase {
    Stopped,
    Running,
    Paused,
    Hibernated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MachineEnded {
    Code(i32),
    Signal(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageSays {
    pub image: String,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub workdir: Option<String>,
    pub user: Option<String>,
    pub stop_signal: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiskInfo {
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub size_bytes: u64,
    pub frozen: bool,
    pub ready: bool,
    pub says: Option<ImageSays>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineInfo {
    pub id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub phase: MachinePhase,
    pub address: Option<String>,
    pub on_worker: Option<String>,
    pub moving_to: Option<String>,
    pub arriving_from: Option<String>,
    pub from_point: Option<String>,
    pub ended: Option<MachineEnded>,
    pub cpus: u32,
    pub memory_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PointState {
    Keeping,
    Ready,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PointInfo {
    pub id: String,
    pub machine_id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub state: PointState,
    pub boot_disk_id: Option<String>,
    pub cpus: u32,
    pub memory_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateOciSpec {
    pub boot_disk_id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub network_id: String,
    pub cpus: u32,
    pub memory_bytes: u64,
    pub worker: Option<String>,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub workdir: Option<String>,
    pub user: Option<String>,
    pub env: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateFromPointSpec {
    pub point_id: String,
    pub boot_disk_id: String,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub network_id: String,
    pub worker: Option<String>,
    /// If `true`, deny all egress on the primary net device; otherwise allow everything.
    pub deny_egress: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecResult {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogStreamKind {
    Stdout,
    Stderr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogLine {
    pub at: Option<SystemTime>,
    pub stream: LogStreamKind,
    pub line: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerMembership {
    Serving,
    Draining,
    Drained,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerPlacement {
    Included,
    Excluded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerHealth {
    Alive,
    Dead,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerInfo {
    pub name: String,
    pub address: String,
    pub architecture: Option<String>,
    pub membership: WorkerMembership,
    pub placement: WorkerPlacement,
    pub health: WorkerHealth,
    pub cpus: Option<u32>,
    pub memory_total_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveStep {
    Preparing,
    CopyingMemory,
    SwitchingOver,
    Done,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveProgress {
    pub machine_id: String,
    pub from_worker: String,
    pub to_worker: String,
    pub step: MoveStep,
    pub round: Option<u32>,
    pub remaining_bytes: Option<u64>,
    pub held_still: Option<Duration>,
    pub why: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveMachineSpec {
    pub machine_id: String,
    pub to_worker: Option<String>,
    pub max_downtime: Option<Duration>,
}

pub type LogLineStream = Pin<Box<dyn Stream<Item = BackendResult<LogLine>> + Send>>;
pub type MachineWatchStream = Pin<Box<dyn Stream<Item = BackendResult<MachineInfo>> + Send>>;
pub type MoveProgressStream = Pin<Box<dyn Stream<Item = BackendResult<MoveProgress>> + Send>>;

/// Abstraction over the virtax control API so contract tests can run against
/// `FakeVirtaxBackend` with fault injection while production runs `RealVirtaxBackend`.
#[async_trait]
pub trait VirtaxBackend: Send + Sync {
    async fn ensure_network(&self, name: &str) -> BackendResult<String>;
    async fn pull_image(
        &self,
        image_ref: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo>;
    async fn list_disks(&self) -> BackendResult<Vec<DiskInfo>>;
    async fn copy_disk(
        &self,
        source_disk_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo>;
    async fn remove_disk(&self, disk_id: &str) -> BackendResult<()>;

    async fn create_oci_machine(&self, spec: CreateOciSpec) -> BackendResult<MachineInfo>;
    async fn create_from_point_machine(
        &self,
        spec: CreateFromPointSpec,
    ) -> BackendResult<MachineInfo>;
    async fn get_machine(&self, machine_id: &str) -> BackendResult<MachineInfo>;
    async fn list_machines(&self) -> BackendResult<Vec<MachineInfo>>;
    async fn stop_machine(&self, machine_id: &str, force: bool) -> BackendResult<()>;
    async fn remove_machine(&self, machine_id: &str, remove_all_disks: bool) -> BackendResult<()>;

    async fn capture_point(
        &self,
        machine_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<PointInfo>;
    async fn wait_point_ready(&self, point_id: &str) -> BackendResult<PointInfo>;
    async fn get_point(&self, point_id: &str) -> BackendResult<PointInfo>;
    async fn copy_point_boot_disk(
        &self,
        point_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo>;
    async fn remove_point(&self, point_id: &str) -> BackendResult<()>;

    async fn exec_sync(
        &self,
        machine_id: &str,
        cmd: Vec<String>,
        timeout: Option<Duration>,
    ) -> BackendResult<ExecResult>;
    async fn logs_stream(
        &self,
        machine_id: &str,
        follow: bool,
        tail: Option<u32>,
    ) -> BackendResult<LogLineStream>;
    async fn watch_machine(&self, machine_id: &str) -> BackendResult<MachineWatchStream>;

    async fn list_workers(&self) -> BackendResult<Vec<WorkerInfo>>;
    async fn move_machine(&self, spec: MoveMachineSpec) -> BackendResult<MachineInfo>;
    async fn watch_move(&self, machine_id: &str) -> BackendResult<MoveProgressStream>;
    async fn bring_machine_back(
        &self,
        machine_id: &str,
        silent: bool,
    ) -> BackendResult<MachineInfo>;
    async fn update_machine_labels(
        &self,
        machine_id: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<MachineInfo>;
}

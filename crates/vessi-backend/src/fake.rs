use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    BackendError, BackendResult, CreateFromPointSpec, CreateOciSpec, DiskInfo, ExecResult,
    ImageSays, LogLine, LogLineStream, LogStreamKind, MachineInfo, MachinePhase,
    MachineWatchStream, PointInfo, PointState, VirtaxBackend,
};

/// Fault injection switches for contract tests (R8, R11, etc.).
#[derive(Clone, Debug, Default)]
pub struct FaultConfig {
    pub fail_capture: Option<String>,
    pub capture_delay: Option<Duration>,
    pub fail_copy_disk: Option<String>,
    pub fail_create_from_point: Option<String>,
}

#[derive(Default)]
struct FakeInner {
    networks: BTreeMap<String, String>,
    disks: BTreeMap<String, DiskInfo>,
    machines: BTreeMap<String, MachineInfo>,
    points: BTreeMap<String, PointInfo>,
    next_ip_octet: u8,
    faults: FaultConfig,
}

/// In-memory fake backend for unit/contract tests and Spike S5 (`vessid --fake`).
#[derive(Clone, Default)]
pub struct FakeVirtaxBackend {
    inner: Arc<Mutex<FakeInner>>,
}

impl FakeVirtaxBackend {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn set_faults(&self, faults: FaultConfig) {
        self.inner.lock().await.faults = faults;
    }

    pub async fn machine_count(&self) -> usize {
        self.inner.lock().await.machines.len()
    }

    pub async fn disk_count(&self) -> usize {
        self.inner.lock().await.disks.len()
    }
}

#[async_trait]
impl VirtaxBackend for FakeVirtaxBackend {
    async fn ensure_network(&self, name: &str) -> BackendResult<String> {
        let mut inner = self.inner.lock().await;
        if let Some(id) = inner.networks.get(name) {
            return Ok(id.clone());
        }
        let id = format!("net_{}", Uuid::new_v4().simple());
        inner.networks.insert(name.to_string(), id.clone());
        Ok(id)
    }

    async fn pull_image(
        &self,
        image_ref: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo> {
        let mut inner = self.inner.lock().await;
        if let Some(disk) = inner.disks.values().find(|d| {
            !d.frozen && d.labels.get("vessi.dev/image-ref").map(String::as_str) == Some(image_ref)
        }) {
            return Ok(disk.clone());
        }
        let id = format!("dsk_{}", Uuid::new_v4().simple());
        let info = DiskInfo {
            id: id.clone(),
            name: format!("img-{image_ref}"),
            labels,
            size_bytes: 128 * 1024 * 1024,
            frozen: false,
            ready: true,
            says: Some(ImageSays {
                image: image_ref.to_string(),
                command: Vec::new(),
                args: Vec::new(),
                env: BTreeMap::new(),
                workdir: None,
                user: None,
                stop_signal: Some("TERM".to_string()),
            }),
        };
        inner.disks.insert(id, info.clone());
        Ok(info)
    }

    async fn list_disks(&self) -> BackendResult<Vec<DiskInfo>> {
        Ok(self.inner.lock().await.disks.values().cloned().collect())
    }

    async fn copy_disk(
        &self,
        source_disk_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo> {
        let mut inner = self.inner.lock().await;
        if let Some(msg) = inner.faults.fail_copy_disk.clone() {
            return Err(BackendError::Other(msg));
        }
        let src = inner
            .disks
            .get(source_disk_id)
            .ok_or_else(|| BackendError::NotFound(format!("disk {source_disk_id}")))?
            .clone();
        let id = format!("dsk_{}", Uuid::new_v4().simple());
        let copy = DiskInfo {
            id: id.clone(),
            name: name.to_string(),
            labels,
            size_bytes: src.size_bytes,
            frozen: false,
            ready: true,
            says: src.says,
        };
        inner.disks.insert(id, copy.clone());
        Ok(copy)
    }

    async fn remove_disk(&self, disk_id: &str) -> BackendResult<()> {
        self.inner.lock().await.disks.remove(disk_id);
        Ok(())
    }

    async fn create_oci_machine(&self, spec: CreateOciSpec) -> BackendResult<MachineInfo> {
        let mut inner = self.inner.lock().await;
        inner.next_ip_octet = inner.next_ip_octet.wrapping_add(1).max(2);
        let id = format!("mch_{}", Uuid::new_v4().simple());
        let info = MachineInfo {
            id: id.clone(),
            name: spec.name,
            labels: spec.labels,
            phase: MachinePhase::Running,
            address: Some(format!("10.64.0.{}", inner.next_ip_octet)),
            on_worker: Some("fake-worker-1".to_string()),
            from_point: None,
            ended: None,
            cpus: spec.cpus,
            memory_bytes: spec.memory_bytes,
        };
        inner.machines.insert(id, info.clone());
        Ok(info)
    }

    async fn create_from_point_machine(
        &self,
        spec: CreateFromPointSpec,
    ) -> BackendResult<MachineInfo> {
        let mut inner = self.inner.lock().await;
        if let Some(msg) = inner.faults.fail_create_from_point.clone() {
            return Err(BackendError::Other(msg));
        }
        let point = inner
            .points
            .get(&spec.point_id)
            .ok_or_else(|| BackendError::NotFound(format!("point {}", spec.point_id)))?
            .clone();
        inner.next_ip_octet = inner.next_ip_octet.wrapping_add(1).max(2);
        let id = format!("mch_{}", Uuid::new_v4().simple());
        let info = MachineInfo {
            id: id.clone(),
            name: spec.name,
            labels: spec.labels,
            phase: MachinePhase::Running,
            address: Some(format!("10.64.0.{}", inner.next_ip_octet)),
            on_worker: Some("fake-worker-1".to_string()),
            from_point: Some(point.id),
            ended: None,
            cpus: point.cpus,
            memory_bytes: point.memory_bytes,
        };
        inner.machines.insert(id, info.clone());
        Ok(info)
    }

    async fn get_machine(&self, machine_id: &str) -> BackendResult<MachineInfo> {
        self.inner
            .lock()
            .await
            .machines
            .get(machine_id)
            .cloned()
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))
    }

    async fn list_machines(&self) -> BackendResult<Vec<MachineInfo>> {
        Ok(self.inner.lock().await.machines.values().cloned().collect())
    }

    async fn stop_machine(&self, machine_id: &str, _force: bool) -> BackendResult<()> {
        if let Some(m) = self.inner.lock().await.machines.get_mut(machine_id) {
            m.phase = MachinePhase::Stopped;
        }
        Ok(())
    }

    async fn remove_machine(&self, machine_id: &str, _remove_all_disks: bool) -> BackendResult<()> {
        self.inner.lock().await.machines.remove(machine_id);
        Ok(())
    }

    async fn capture_point(
        &self,
        machine_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<PointInfo> {
        let delay = self.inner.lock().await.faults.capture_delay;
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
        let mut inner = self.inner.lock().await;
        if let Some(msg) = inner.faults.fail_capture.clone() {
            return Err(BackendError::Other(msg));
        }
        let m = inner
            .machines
            .get(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?
            .clone();
        if m.phase != MachinePhase::Running {
            return Err(BackendError::Conflict(format!(
                "machine {machine_id} is not running"
            )));
        }
        let boot_id = format!("dsk_{}", Uuid::new_v4().simple());
        inner.disks.insert(
            boot_id.clone(),
            DiskInfo {
                id: boot_id.clone(),
                name: format!("{name}-boot"),
                labels: BTreeMap::new(),
                size_bytes: 128 * 1024 * 1024,
                frozen: true,
                ready: true,
                says: None,
            },
        );
        let point_id = format!("pnt_{}", Uuid::new_v4().simple());
        let point = PointInfo {
            id: point_id.clone(),
            machine_id: machine_id.to_string(),
            name: name.to_string(),
            labels,
            state: PointState::Ready,
            boot_disk_id: Some(boot_id),
            cpus: m.cpus,
            memory_bytes: m.memory_bytes,
        };
        inner.points.insert(point_id, point.clone());
        Ok(point)
    }

    async fn wait_point_ready(&self, point_id: &str) -> BackendResult<PointInfo> {
        self.get_point(point_id).await
    }

    async fn get_point(&self, point_id: &str) -> BackendResult<PointInfo> {
        self.inner
            .lock()
            .await
            .points
            .get(point_id)
            .cloned()
            .ok_or_else(|| BackendError::NotFound(format!("point {point_id}")))
    }

    async fn copy_point_boot_disk(
        &self,
        point_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo> {
        let p = self.get_point(point_id).await?;
        let boot_id = p
            .boot_disk_id
            .ok_or_else(|| BackendError::Invalid(format!("point {point_id} has no boot disk")))?;
        self.copy_disk(&boot_id, name, labels).await
    }

    async fn remove_point(&self, point_id: &str) -> BackendResult<()> {
        let mut inner = self.inner.lock().await;
        if let Some(p) = inner.points.remove(point_id)
            && let Some(boot) = p.boot_disk_id
        {
            inner.disks.remove(&boot);
        }
        Ok(())
    }

    async fn exec_sync(
        &self,
        machine_id: &str,
        cmd: Vec<String>,
        _timeout: Option<Duration>,
    ) -> BackendResult<ExecResult> {
        let _ = self.get_machine(machine_id).await?;
        Ok(ExecResult {
            stdout: format!("fake exec: {}\n", cmd.join(" ")).into_bytes(),
            stderr: Vec::new(),
            exit_code: 0,
        })
    }

    async fn logs_stream(
        &self,
        machine_id: &str,
        _follow: bool,
        _tail: Option<u32>,
    ) -> BackendResult<LogLineStream> {
        let _ = self.get_machine(machine_id).await?;
        let lines = vec![Ok(LogLine {
            at: Some(SystemTime::now()),
            stream: LogStreamKind::Stdout,
            line: "fake container started".to_string(),
        })];
        Ok(Box::pin(tokio_stream::iter(lines)))
    }

    async fn watch_machine(&self, machine_id: &str) -> BackendResult<MachineWatchStream> {
        let m = self.get_machine(machine_id).await?;
        Ok(Box::pin(tokio_stream::iter(vec![Ok(m)])))
    }
}

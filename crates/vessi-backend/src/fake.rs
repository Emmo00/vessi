use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use tokio::sync::{Mutex, broadcast};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use uuid::Uuid;

use crate::{
    BackendError, BackendResult, CreateFromPointSpec, CreateOciSpec, DiskInfo, ExecResult,
    ImageSays, LogLine, LogLineStream, LogStreamKind, MachineEnded, MachineInfo, MachinePhase,
    MachineWatchStream, MoveMachineSpec, MoveProgress, MoveProgressStream, MoveStep, PointInfo,
    PointState, VirtaxBackend, WorkerHealth, WorkerInfo, WorkerMembership, WorkerPlacement,
};

/// Fault injection switches for contract tests (R8, R11, live migration, etc.).
#[derive(Clone, Debug, Default)]
pub struct FaultConfig {
    pub fail_capture: Option<String>,
    pub capture_delay: Option<Duration>,
    pub fail_copy_disk: Option<String>,
    pub fail_create_from_point: Option<String>,
    pub fail_move_called_off: Option<String>,
    pub fail_move_unavailable: Option<String>,
    pub move_held_still: Option<Duration>,
    pub stop_delay: Option<Duration>,
    pub update_labels_delay: Option<Duration>,
    pub fail_update_labels: Option<String>,
}

struct FakeMachine {
    info: MachineInfo,
    boot_disk_id: Option<String>,
    watch_tx: broadcast::Sender<MachineInfo>,
    move_events: Vec<MoveProgress>,
}

struct FakeInner {
    workers: Vec<WorkerInfo>,
    networks: BTreeMap<String, String>,
    disks: BTreeMap<String, DiskInfo>,
    machines: BTreeMap<String, FakeMachine>,
    points: BTreeMap<String, PointInfo>,
    custom_logs: BTreeMap<String, Vec<LogLine>>,
    custom_exec: BTreeMap<String, ExecResult>,
    next_ip_octet: u8,
    faults: FaultConfig,
    stop_calls: Vec<String>,
    remove_machine_calls: Vec<String>,
    remove_disk_calls: Vec<String>,
}

fn default_workers() -> Vec<WorkerInfo> {
    vec![
        WorkerInfo {
            name: "fake-worker-1".to_string(),
            address: "10.255.255.249".to_string(),
            architecture: Some("x86-64".to_string()),
            membership: WorkerMembership::Serving,
            placement: WorkerPlacement::Included,
            health: WorkerHealth::Alive,
            cpus: Some(2),
            memory_total_bytes: Some(8 * 1024 * 1024 * 1024),
        },
        WorkerInfo {
            name: "fake-worker-2".to_string(),
            address: "10.255.255.248".to_string(),
            architecture: Some("x86-64".to_string()),
            membership: WorkerMembership::Serving,
            placement: WorkerPlacement::Included,
            health: WorkerHealth::Alive,
            cpus: Some(2),
            memory_total_bytes: Some(8 * 1024 * 1024 * 1024),
        },
    ]
}

impl Default for FakeInner {
    fn default() -> Self {
        Self {
            workers: default_workers(),
            networks: BTreeMap::new(),
            disks: BTreeMap::new(),
            machines: BTreeMap::new(),
            points: BTreeMap::new(),
            custom_logs: BTreeMap::new(),
            custom_exec: BTreeMap::new(),
            next_ip_octet: 0,
            faults: FaultConfig::default(),
            stop_calls: Vec::new(),
            remove_machine_calls: Vec::new(),
            remove_disk_calls: Vec::new(),
        }
    }
}

fn pick_worker(workers: &[WorkerInfo], requested: Option<&str>) -> BackendResult<WorkerInfo> {
    if let Some(name) = requested {
        let w = workers
            .iter()
            .find(|w| w.name == name)
            .ok_or_else(|| BackendError::NotFound(format!("worker {name}")))?;
        if w.membership != WorkerMembership::Serving || w.placement != WorkerPlacement::Included {
            return Err(BackendError::Conflict(format!(
                "worker {name} is not eligible for placement ({:?}/{:?})",
                w.membership, w.placement
            )));
        }
        return Ok(w.clone());
    }
    workers
        .iter()
        .find(|w| {
            w.membership == WorkerMembership::Serving && w.placement == WorkerPlacement::Included
        })
        .cloned()
        .ok_or_else(|| BackendError::Unavailable("no eligible fake worker available".to_string()))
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

    pub async fn set_workers(&self, workers: Vec<WorkerInfo>) {
        self.inner.lock().await.workers = workers;
    }

    /// Simulates a machine stuck in the arriving phase between two workers (for `bring_machine_back` tests).
    pub async fn leave_machine_arriving(
        &self,
        machine_id: &str,
        from_worker: &str,
        to_worker: &str,
    ) -> BackendResult<()> {
        let mut inner = self.inner.lock().await;
        let fm = inner
            .machines
            .get_mut(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?;
        fm.info.on_worker = Some(to_worker.to_string());
        fm.info.arriving_from = Some(from_worker.to_string());
        fm.info.moving_to = None;
        Ok(())
    }

    pub async fn machine_count(&self) -> usize {
        self.inner.lock().await.machines.len()
    }

    pub async fn disk_count(&self) -> usize {
        self.inner.lock().await.disks.len()
    }

    pub async fn stop_calls(&self) -> Vec<String> {
        self.inner.lock().await.stop_calls.clone()
    }

    pub async fn remove_machine_calls(&self) -> Vec<String> {
        self.inner.lock().await.remove_machine_calls.clone()
    }

    pub async fn remove_disk_calls(&self) -> Vec<String> {
        self.inner.lock().await.remove_disk_calls.clone()
    }

    pub async fn clear_call_history(&self) {
        let mut inner = self.inner.lock().await;
        inner.stop_calls.clear();
        inner.remove_machine_calls.clear();
        inner.remove_disk_calls.clear();
    }

    /// Simulates a machine's command exiting and notifies active `watch_machine` streams.
    pub async fn simulate_exit(&self, machine_id: &str, ended: MachineEnded) -> BackendResult<()> {
        let mut inner = self.inner.lock().await;
        let fm = inner
            .machines
            .get_mut(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?;
        fm.info.phase = MachinePhase::Stopped;
        fm.info.ended = Some(ended);
        let _ = fm.watch_tx.send(fm.info.clone());
        Ok(())
    }

    /// Overrides log lines returned by `logs_stream` for a machine.
    pub async fn set_logs(&self, machine_id: &str, lines: Vec<LogLine>) {
        self.inner
            .lock()
            .await
            .custom_logs
            .insert(machine_id.to_string(), lines);
    }

    /// Overrides the result returned by `exec_sync` for a machine.
    pub async fn set_exec_result(&self, machine_id: &str, result: ExecResult) {
        self.inner
            .lock()
            .await
            .custom_exec
            .insert(machine_id.to_string(), result);
    }

    /// Inserts an orphan machine directly (simulating a crash between create and state save).
    pub async fn insert_orphan_machine(
        &self,
        id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
        boot_disk_id: Option<String>,
    ) {
        let (watch_tx, _) = broadcast::channel(16);
        let info = MachineInfo {
            id: id.to_string(),
            name: name.to_string(),
            labels,
            phase: MachinePhase::Running,
            address: Some("10.64.0.250".to_string()),
            on_worker: Some("fake-worker-1".to_string()),
            moving_to: None,
            arriving_from: None,
            from_point: None,
            ended: None,
            cpus: 1,
            memory_bytes: 512 * 1024 * 1024,
        };
        self.inner.lock().await.machines.insert(
            id.to_string(),
            FakeMachine {
                info,
                boot_disk_id,
                watch_tx,
                move_events: Vec::new(),
            },
        );
    }

    /// Inserts an orphan disk directly (simulating a crash between disk copy and state save).
    pub async fn insert_orphan_disk(&self, id: &str, name: &str, labels: BTreeMap<String, String>) {
        let disk = DiskInfo {
            id: id.to_string(),
            name: name.to_string(),
            labels,
            size_bytes: 128 * 1024 * 1024,
            frozen: false,
            ready: true,
            says: None,
        };
        self.inner.lock().await.disks.insert(id.to_string(), disk);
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
        let mut inner = self.inner.lock().await;
        inner.remove_disk_calls.push(disk_id.to_string());
        inner.disks.remove(disk_id);
        Ok(())
    }

    async fn create_oci_machine(&self, spec: CreateOciSpec) -> BackendResult<MachineInfo> {
        let mut inner = self.inner.lock().await;
        let worker = pick_worker(&inner.workers, spec.worker.as_deref())?;
        inner.next_ip_octet = inner.next_ip_octet.wrapping_add(1).max(2);
        let id = format!("mch_{}", Uuid::new_v4().simple());
        let info = MachineInfo {
            id: id.clone(),
            name: spec.name,
            labels: spec.labels,
            phase: MachinePhase::Running,
            address: Some(format!("10.64.0.{}", inner.next_ip_octet)),
            on_worker: Some(worker.name),
            moving_to: None,
            arriving_from: None,
            from_point: None,
            ended: None,
            cpus: spec.cpus,
            memory_bytes: spec.memory_bytes,
        };
        let (watch_tx, _) = broadcast::channel(16);
        inner.machines.insert(
            id,
            FakeMachine {
                info: info.clone(),
                boot_disk_id: Some(spec.boot_disk_id),
                watch_tx,
                move_events: Vec::new(),
            },
        );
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
        let worker = pick_worker(&inner.workers, spec.worker.as_deref())?;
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
            on_worker: Some(worker.name),
            moving_to: None,
            arriving_from: None,
            from_point: Some(point.id),
            ended: None,
            cpus: point.cpus,
            memory_bytes: point.memory_bytes,
        };
        let (watch_tx, _) = broadcast::channel(16);
        inner.machines.insert(
            id,
            FakeMachine {
                info: info.clone(),
                boot_disk_id: Some(spec.boot_disk_id),
                watch_tx,
                move_events: Vec::new(),
            },
        );
        Ok(info)
    }

    async fn get_machine(&self, machine_id: &str) -> BackendResult<MachineInfo> {
        self.inner
            .lock()
            .await
            .machines
            .get(machine_id)
            .map(|fm| fm.info.clone())
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))
    }

    async fn list_machines(&self) -> BackendResult<Vec<MachineInfo>> {
        Ok(self
            .inner
            .lock()
            .await
            .machines
            .values()
            .map(|fm| fm.info.clone())
            .collect())
    }

    async fn stop_machine(&self, machine_id: &str, _force: bool) -> BackendResult<()> {
        let delay = self.inner.lock().await.faults.stop_delay;
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
        let mut inner = self.inner.lock().await;
        inner.stop_calls.push(machine_id.to_string());
        if let Some(fm) = inner.machines.get_mut(machine_id) {
            fm.info.phase = MachinePhase::Stopped;
            if fm.info.ended.is_none() {
                fm.info.ended = Some(MachineEnded::Code(0));
            }
            let _ = fm.watch_tx.send(fm.info.clone());
        }
        Ok(())
    }

    async fn remove_machine(&self, machine_id: &str, remove_all_disks: bool) -> BackendResult<()> {
        let mut inner = self.inner.lock().await;
        inner.remove_machine_calls.push(machine_id.to_string());
        if let Some(fm) = inner.machines.remove(machine_id)
            && remove_all_disks
            && let Some(boot) = fm.boot_disk_id
        {
            inner.disks.remove(&boot);
        }
        inner.custom_logs.remove(machine_id);
        inner.custom_exec.remove(machine_id);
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
            .info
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
        let inner = self.inner.lock().await;
        if !inner.machines.contains_key(machine_id) {
            return Err(BackendError::NotFound(format!("machine {machine_id}")));
        }
        if let Some(res) = inner.custom_exec.get(machine_id) {
            return Ok(res.clone());
        }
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
        let inner = self.inner.lock().await;
        if !inner.machines.contains_key(machine_id) {
            return Err(BackendError::NotFound(format!("machine {machine_id}")));
        }
        let lines = inner
            .custom_logs
            .get(machine_id)
            .cloned()
            .unwrap_or_else(|| {
                vec![LogLine {
                    at: Some(SystemTime::now()),
                    stream: LogStreamKind::Stdout,
                    line: "fake container started".to_string(),
                }]
            });
        Ok(Box::pin(tokio_stream::iter(lines.into_iter().map(Ok))))
    }

    async fn watch_machine(&self, machine_id: &str) -> BackendResult<MachineWatchStream> {
        let inner = self.inner.lock().await;
        let fm = inner
            .machines
            .get(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?;
        let current = fm.info.clone();
        let rx = fm.watch_tx.subscribe();
        drop(inner);

        let updates = BroadcastStream::new(rx).filter_map(|res| res.ok().map(Ok));
        let stream = tokio_stream::iter(vec![Ok(current)]).chain(updates);
        Ok(Box::pin(stream))
    }

    async fn list_workers(&self) -> BackendResult<Vec<WorkerInfo>> {
        Ok(self.inner.lock().await.workers.clone())
    }

    async fn move_machine(&self, spec: MoveMachineSpec) -> BackendResult<MachineInfo> {
        let mut inner = self.inner.lock().await;
        let held_still = inner
            .faults
            .move_held_still
            .unwrap_or_else(|| Duration::from_millis(25));
        let fail_called_off = inner.faults.fail_move_called_off.clone();
        let fail_unavailable = inner.faults.fail_move_unavailable.clone();

        let (from_worker, machine_phase, machine_mem) = {
            let fm = inner
                .machines
                .get(&spec.machine_id)
                .ok_or_else(|| BackendError::NotFound(format!("machine {}", spec.machine_id)))?;
            (
                fm.info.on_worker.clone().unwrap_or_default(),
                fm.info.phase,
                fm.info.memory_bytes,
            )
        };
        if !matches!(machine_phase, MachinePhase::Running | MachinePhase::Paused) {
            return Err(BackendError::Conflict(format!(
                "machine {} cannot move in phase {:?}",
                spec.machine_id, machine_phase
            )));
        }

        let target = if let Some(ref req_worker) = spec.to_worker {
            pick_worker(&inner.workers, Some(req_worker.as_str()))?
        } else {
            inner
                .workers
                .iter()
                .find(|w| {
                    w.name != from_worker
                        && w.membership == WorkerMembership::Serving
                        && w.placement == WorkerPlacement::Included
                        && w.health == WorkerHealth::Alive
                })
                .cloned()
                .ok_or_else(|| {
                    BackendError::Unavailable("no destination worker available".to_string())
                })?
        };
        if let Some(src_w) = inner.workers.iter().find(|w| w.name == from_worker)
            && src_w.architecture != target.architecture
        {
            return Err(BackendError::Conflict(format!(
                "worker {} architecture {:?} does not match {:?}",
                target.name, target.architecture, src_w.architecture
            )));
        }

        if let Some(msg) = fail_unavailable {
            return Err(BackendError::Unavailable(msg));
        }

        if let Some(why) = fail_called_off {
            if let Some(fm) = inner.machines.get_mut(&spec.machine_id) {
                fm.move_events = vec![
                    MoveProgress {
                        machine_id: spec.machine_id.clone(),
                        from_worker: from_worker.clone(),
                        to_worker: target.name.clone(),
                        step: MoveStep::Preparing,
                        round: None,
                        remaining_bytes: Some(machine_mem),
                        held_still: None,
                        why: None,
                    },
                    MoveProgress {
                        machine_id: spec.machine_id.clone(),
                        from_worker,
                        to_worker: target.name,
                        step: MoveStep::Failed,
                        round: Some(0),
                        remaining_bytes: Some(machine_mem),
                        held_still: None,
                        why: Some(why.clone()),
                    },
                ];
            }
            return Err(BackendError::MoveCalledOff(why));
        }

        let fm = inner
            .machines
            .get_mut(&spec.machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {}", spec.machine_id)))?;
        fm.info.on_worker = Some(target.name.clone());
        fm.info.moving_to = None;
        fm.info.arriving_from = None;
        fm.move_events = vec![
            MoveProgress {
                machine_id: spec.machine_id.clone(),
                from_worker: from_worker.clone(),
                to_worker: target.name.clone(),
                step: MoveStep::Preparing,
                round: None,
                remaining_bytes: Some(machine_mem),
                held_still: None,
                why: None,
            },
            MoveProgress {
                machine_id: spec.machine_id.clone(),
                from_worker: from_worker.clone(),
                to_worker: target.name.clone(),
                step: MoveStep::CopyingMemory,
                round: Some(0),
                remaining_bytes: Some(machine_mem / 8),
                held_still: None,
                why: None,
            },
            MoveProgress {
                machine_id: spec.machine_id.clone(),
                from_worker: from_worker.clone(),
                to_worker: target.name.clone(),
                step: MoveStep::SwitchingOver,
                round: Some(1),
                remaining_bytes: Some(0),
                held_still: Some(held_still),
                why: None,
            },
            MoveProgress {
                machine_id: spec.machine_id.clone(),
                from_worker,
                to_worker: target.name,
                step: MoveStep::Done,
                round: Some(1),
                remaining_bytes: Some(0),
                held_still: Some(held_still),
                why: None,
            },
        ];
        let _ = fm.watch_tx.send(fm.info.clone());
        Ok(fm.info.clone())
    }

    async fn watch_move(&self, machine_id: &str) -> BackendResult<MoveProgressStream> {
        let inner = self.inner.lock().await;
        let fm = inner
            .machines
            .get(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?;
        if fm.move_events.is_empty() {
            return Err(BackendError::Conflict(format!(
                "machine {machine_id} is not moving"
            )));
        }
        let events = fm.move_events.clone();
        Ok(Box::pin(tokio_stream::iter(events.into_iter().map(Ok))))
    }

    async fn bring_machine_back(
        &self,
        machine_id: &str,
        silent: bool,
    ) -> BackendResult<MachineInfo> {
        let mut inner = self.inner.lock().await;
        let target_silent = inner.faults.fail_move_unavailable.clone();
        let fm = inner
            .machines
            .get_mut(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?;
        let Some(from_worker) = fm.info.arriving_from.clone() else {
            return Err(BackendError::Conflict(format!(
                "machine {machine_id} is not arriving from a move"
            )));
        };
        if target_silent.is_some() && !silent {
            return Err(BackendError::Conflict(format!(
                "target worker for machine {machine_id} is silent"
            )));
        }
        fm.info.on_worker = Some(from_worker);
        fm.info.arriving_from = None;
        fm.info.moving_to = None;
        let _ = fm.watch_tx.send(fm.info.clone());
        Ok(fm.info.clone())
    }

    async fn update_machine_labels(
        &self,
        machine_id: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<MachineInfo> {
        let delay = self.inner.lock().await.faults.update_labels_delay;
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
        let mut inner = self.inner.lock().await;
        if let Some(msg) = inner.faults.fail_update_labels.clone() {
            return Err(BackendError::Other(msg));
        }
        let fm = inner
            .machines
            .get_mut(machine_id)
            .ok_or_else(|| BackendError::NotFound(format!("machine {machine_id}")))?;
        fm.info.labels = labels;
        let _ = fm.watch_tx.send(fm.info.clone());
        Ok(fm.info.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn spawn_on_worker(
        fake: &FakeVirtaxBackend,
        worker: Option<&str>,
    ) -> (String, MachineInfo) {
        let net_id = fake.ensure_network("vessi-test").await.expect("net");
        let base = fake
            .pull_image("docker.io/library/busybox:1.37", BTreeMap::new())
            .await
            .expect("pull");
        let boot = fake
            .copy_disk(&base.id, "boot-1", BTreeMap::new())
            .await
            .expect("copy");
        let m = fake
            .create_oci_machine(CreateOciSpec {
                boot_disk_id: boot.id,
                name: "vm-test".to_string(),
                labels: BTreeMap::from([("vessi.dev/node".to_string(), "node-a".to_string())]),
                network_id: net_id,
                cpus: 1,
                memory_bytes: 512 * 1024 * 1024,
                worker: worker.map(str::to_string),
                command: vec!["sleep".to_string()],
                args: vec!["60".to_string()],
                workdir: None,
                user: None,
                env: BTreeMap::new(),
            })
            .await
            .expect("create_oci_machine");
        (m.id.clone(), m)
    }

    #[tokio::test]
    async fn multi_worker_placement_and_live_move_preserve_identity() {
        let fake = FakeVirtaxBackend::new();
        let workers = fake.list_workers().await.expect("workers");
        assert_eq!(workers.len(), 2);

        let (mid, src) = spawn_on_worker(&fake, Some("fake-worker-1")).await;
        assert_eq!(src.on_worker.as_deref(), Some("fake-worker-1"));

        let moved = fake
            .move_machine(MoveMachineSpec {
                machine_id: mid.clone(),
                to_worker: Some("fake-worker-2".to_string()),
                max_downtime: Some(Duration::from_millis(50)),
            })
            .await
            .expect("move_machine");
        assert_eq!(moved.id, src.id);
        assert_eq!(moved.name, src.name);
        assert_eq!(moved.address, src.address);
        assert_eq!(moved.on_worker.as_deref(), Some("fake-worker-2"));
        assert!(moved.moving_to.is_none());
        assert!(moved.arriving_from.is_none());

        let mut progress = fake.watch_move(&mid).await.expect("watch_move");
        let mut steps = Vec::new();
        while let Some(ev) = progress.next().await {
            steps.push(ev.expect("event").step);
        }
        assert_eq!(
            steps,
            vec![
                MoveStep::Preparing,
                MoveStep::CopyingMemory,
                MoveStep::SwitchingOver,
                MoveStep::Done,
            ]
        );
    }

    #[tokio::test]
    async fn move_called_off_leaves_machine_on_source_worker() {
        let fake = FakeVirtaxBackend::new();
        let (mid, src) = spawn_on_worker(&fake, Some("fake-worker-1")).await;
        fake.set_faults(FaultConfig {
            fail_move_called_off: Some("dirty rate exceeded 50ms budget".to_string()),
            ..Default::default()
        })
        .await;

        let err = fake
            .move_machine(MoveMachineSpec {
                machine_id: mid.clone(),
                to_worker: Some("fake-worker-2".to_string()),
                max_downtime: Some(Duration::from_millis(50)),
            })
            .await
            .expect_err("expected call-off");
        assert!(matches!(err, BackendError::MoveCalledOff(_)));

        let after = fake.get_machine(&mid).await.expect("get_machine");
        assert_eq!(after.on_worker, src.on_worker);
        assert_eq!(after.phase, MachinePhase::Running);
    }

    #[tokio::test]
    async fn bring_machine_back_guards_non_arriving_and_silent_target() {
        let fake = FakeVirtaxBackend::new();
        let (mid, _) = spawn_on_worker(&fake, Some("fake-worker-1")).await;

        // Reject when not arriving.
        assert!(matches!(
            fake.bring_machine_back(&mid, false).await,
            Err(BackendError::Conflict(_))
        ));

        fake.leave_machine_arriving(&mid, "fake-worker-1", "fake-worker-2")
            .await
            .expect("leave arriving");
        fake.set_faults(FaultConfig {
            fail_move_unavailable: Some("worker-2 silent".to_string()),
            ..Default::default()
        })
        .await;

        // Silent target refused without silent=true.
        assert!(matches!(
            fake.bring_machine_back(&mid, false).await,
            Err(BackendError::Conflict(_))
        ));

        // Explicit silent=true rolls back to source worker.
        let rolled_back = fake.bring_machine_back(&mid, true).await.expect("rollback");
        assert_eq!(rolled_back.on_worker.as_deref(), Some("fake-worker-1"));
        assert!(rolled_back.arriving_from.is_none());
    }

    #[tokio::test]
    async fn update_machine_labels_preserves_machine_name() {
        let fake = FakeVirtaxBackend::new();
        let (mid, src) = spawn_on_worker(&fake, Some("fake-worker-1")).await;
        let updated = fake
            .update_machine_labels(
                &mid,
                BTreeMap::from([
                    ("vessi.dev/node".to_string(), "node-b".to_string()),
                    ("vessi.dev/owner-epoch".to_string(), "2".to_string()),
                ]),
            )
            .await
            .expect("update labels");
        assert_eq!(updated.name, src.name);
        assert_eq!(
            updated.labels.get("vessi.dev/node").map(String::as_str),
            Some("node-b")
        );
        assert_eq!(
            updated
                .labels
                .get("vessi.dev/owner-epoch")
                .map(String::as_str),
            Some("2")
        );
    }
}

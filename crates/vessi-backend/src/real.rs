use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use tokio_stream::StreamExt;
use virtax::{
    Architecture, Arrival, Bytes, Client, Disk, DiskId, DiskState, Egress, Ended, Exec, Health,
    LineStream, Machine, MachineId, Member, Membership, MoveStep as VirtaxMoveStep, Net, NetworkId,
    NodeName, Phase, Placement, Point, PointId, PointState as VirtaxPointState, RemoveDisks, Size,
    Typed, WhenItEnds, Written,
};

use crate::{
    BackendError, BackendResult, CreateFromPointSpec, CreateOciSpec, DiskInfo, ExecResult,
    ImageSays, LogLine, LogLineStream, LogStreamKind, MachineEnded, MachineInfo, MachinePhase,
    MachineWatchStream, MoveMachineSpec, MoveProgress, MoveProgressStream, MoveStep, PointInfo,
    PointState, VirtaxBackend, WorkerHealth, WorkerInfo, WorkerMembership, WorkerPlacement,
};

/// Real virtax backend wrapping `virtax::Client` (public SDK API only).
#[derive(Clone)]
pub struct RealVirtaxBackend {
    client: Client,
}

impl RealVirtaxBackend {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub async fn from_env() -> BackendResult<Self> {
        let client = Client::from_env().await.map_err(map_err)?;
        Ok(Self { client })
    }

    pub fn client(&self) -> &Client {
        &self.client
    }
}

fn map_err(err: virtax::Error) -> BackendError {
    match err {
        virtax::Error::Missing(_) => BackendError::NotFound(err.to_string()),
        virtax::Error::Invalid(_) => BackendError::Invalid(err.to_string()),
        virtax::Error::Conflict(_) => BackendError::Conflict(err.to_string()),
        virtax::Error::Unavailable(_) => BackendError::Unavailable(err.to_string()),
        other => BackendError::Other(other.to_string()),
    }
}

fn map_disk(d: Disk) -> DiskInfo {
    let ready = matches!(d.state, DiskState::Ready);
    DiskInfo {
        id: d.id.to_string(),
        name: d.name,
        labels: d.labels,
        size_bytes: d.size.get(),
        frozen: d.frozen,
        ready,
        says: d.says.map(|s| ImageSays {
            image: s.image,
            command: s.command,
            args: s.args,
            env: s.env,
            workdir: s.workdir,
            user: s.user,
            stop_signal: s.stop_signal,
        }),
    }
}

fn map_machine(m: Machine) -> MachineInfo {
    let phase = match m.phase {
        Phase::Stopped => MachinePhase::Stopped,
        Phase::Running => MachinePhase::Running,
        Phase::Paused => MachinePhase::Paused,
        Phase::Hibernated => MachinePhase::Hibernated,
        _ => MachinePhase::Stopped,
    };
    let address = m.shape.nets().find_map(|n| n.address.clone());
    let ended = m.ended.map(|e| match e {
        Ended::Code(c) => MachineEnded::Code(c),
        Ended::Signal(s) => MachineEnded::Signal(s),
    });
    MachineInfo {
        id: m.id.to_string(),
        name: m.name,
        labels: m.labels,
        phase,
        address,
        on_worker: m.on.map(|w| w.to_string()),
        moving_to: m.moving.map(|w| w.to_string()),
        arriving_from: m.arriving.map(|w| w.to_string()),
        from_point: m.from.map(|p| p.to_string()),
        ended,
        cpus: m.shape.cpus,
        memory_bytes: m.shape.memory.get(),
    }
}

fn map_point(p: Point) -> PointInfo {
    let boot_disk_id = p.disk("boot").map(|d| d.to_string());
    let state = match p.state {
        VirtaxPointState::Keeping => PointState::Keeping,
        VirtaxPointState::Ready => PointState::Ready,
        VirtaxPointState::Failed { why } => PointState::Failed(why),
    };
    PointInfo {
        id: p.id.to_string(),
        machine_id: p.of.to_string(),
        name: p.name,
        labels: p.labels,
        state,
        boot_disk_id,
        cpus: p.shape.cpus,
        memory_bytes: p.shape.memory.get(),
    }
}

fn parse_disk_id(s: &str) -> BackendResult<DiskId> {
    s.parse()
        .map_err(|e| BackendError::Invalid(format!("invalid disk id '{s}': {e}")))
}

fn parse_machine_id(s: &str) -> BackendResult<MachineId> {
    s.parse()
        .map_err(|e| BackendError::Invalid(format!("invalid machine id '{s}': {e}")))
}

fn parse_point_id(s: &str) -> BackendResult<PointId> {
    s.parse()
        .map_err(|e| BackendError::Invalid(format!("invalid point id '{s}': {e}")))
}

fn parse_network_id(s: &str) -> BackendResult<NetworkId> {
    s.parse()
        .map_err(|e| BackendError::Invalid(format!("invalid network id '{s}': {e}")))
}

#[async_trait]
impl VirtaxBackend for RealVirtaxBackend {
    async fn ensure_network(&self, name: &str) -> BackendResult<String> {
        let existing = self.client.networks().list().await.map_err(map_err)?;
        if let Some(net) = existing.into_iter().find(|n| n.name == name) {
            return Ok(net.id.to_string());
        }
        let created = self
            .client
            .networks()
            .create()
            .name(name)
            .await
            .map_err(map_err)?;
        Ok(created.id.to_string())
    }

    async fn pull_image(
        &self,
        image_ref: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo> {
        let existing = self.client.disks().list().await.map_err(map_err)?;
        if let Some(disk) = existing.into_iter().find(|d| {
            !d.frozen
                && matches!(d.state, DiskState::Ready)
                && d.labels.get("vessi.dev/image-ref").map(String::as_str) == Some(image_ref)
        }) {
            return Ok(map_disk(disk));
        }

        let mut builder = self.client.disks().from_image(image_ref);
        for (k, v) in labels {
            builder = builder.label(k, v);
        }
        let disk = builder.wait().await.map_err(map_err)?;
        Ok(map_disk(disk))
    }

    async fn list_disks(&self) -> BackendResult<Vec<DiskInfo>> {
        let disks = self.client.disks().list().await.map_err(map_err)?;
        Ok(disks.into_iter().map(map_disk).collect())
    }

    async fn copy_disk(
        &self,
        source_disk_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo> {
        let id = parse_disk_id(source_disk_id)?;
        let mut builder = self.client.disk(&id).copy().name(name);
        for (k, v) in labels {
            builder = builder.label(k, v);
        }
        let disk = builder.wait().await.map_err(map_err)?;
        Ok(map_disk(disk))
    }

    async fn remove_disk(&self, disk_id: &str) -> BackendResult<()> {
        let id = parse_disk_id(disk_id)?;
        match self.client.disk(&id).remove().await {
            Ok(_) => Ok(()),
            Err(virtax::Error::Missing(_)) => Ok(()),
            Err(e) => Err(map_err(e)),
        }
    }

    async fn create_oci_machine(&self, spec: CreateOciSpec) -> BackendResult<MachineInfo> {
        let boot_id = parse_disk_id(&spec.boot_disk_id)?;
        let net_id = parse_network_id(&spec.network_id)?;
        let size = Size::new(spec.cpus, Bytes::new(spec.memory_bytes));

        let mut builder = self
            .client
            .machines()
            .create_oci(&boot_id, size)
            .name(&spec.name)
            .net(Net::new("eth0", &net_id))
            .when_it_ends(WhenItEnds::Stop);

        if let Some(w) = spec.worker {
            builder = builder.on(NodeName::from(w));
        }
        for (k, v) in spec.labels {
            builder = builder.label(k, v);
        }
        if !spec.command.is_empty() {
            builder = builder.command(spec.command);
        }
        if !spec.args.is_empty() {
            builder = builder.args(spec.args);
        }
        if let Some(wd) = spec.workdir {
            builder = builder.workdir(wd);
        }
        if let Some(user) = spec.user {
            builder = builder.user(user);
        }
        for (k, v) in spec.env {
            builder = builder.env(k, v);
        }

        match builder.wait().await.map_err(map_err)? {
            Arrival::Arrived(m) => Ok(map_machine(m)),
            Arrival::CalledOff { why, .. } => Err(BackendError::Other(format!(
                "machine start called off: {why}"
            ))),
            Arrival::Overtaken(m) => Err(BackendError::Conflict(format!(
                "machine start overtaken (wanted {:?})",
                m.wanted
            ))),
        }
    }

    async fn create_from_point_machine(
        &self,
        spec: CreateFromPointSpec,
    ) -> BackendResult<MachineInfo> {
        let point_id = parse_point_id(&spec.point_id)?;
        let boot_id = parse_disk_id(&spec.boot_disk_id)?;
        let net_id = parse_network_id(&spec.network_id)?;

        let egress = if spec.deny_egress {
            Egress::Nothing
        } else {
            Egress::Everything
        };
        let net = Net::new("eth0", &net_id).egress(egress);

        let mut builder = self
            .client
            .machines()
            .create_from_point(&point_id, &boot_id)
            .name(&spec.name)
            .net(net);

        if let Some(w) = spec.worker {
            builder = builder.on(NodeName::from(w));
        }
        for (k, v) in spec.labels {
            builder = builder.label(k, v);
        }

        match builder.wait().await.map_err(map_err)? {
            Arrival::Arrived(m) => Ok(map_machine(m)),
            Arrival::CalledOff { why, .. } => Err(BackendError::Other(format!(
                "machine restore called off: {why}"
            ))),
            Arrival::Overtaken(m) => Err(BackendError::Conflict(format!(
                "machine restore overtaken (wanted {:?})",
                m.wanted
            ))),
        }
    }

    async fn get_machine(&self, machine_id: &str) -> BackendResult<MachineInfo> {
        let id = parse_machine_id(machine_id)?;
        let m = self.client.machine(&id).get().await.map_err(map_err)?;
        Ok(map_machine(m))
    }

    async fn list_machines(&self) -> BackendResult<Vec<MachineInfo>> {
        let machines = self.client.machines().list().await.map_err(map_err)?;
        Ok(machines.into_iter().map(map_machine).collect())
    }

    async fn stop_machine(&self, machine_id: &str, force: bool) -> BackendResult<()> {
        let id = parse_machine_id(machine_id)?;
        let mut req = self.client.machine(&id).stop();
        if force {
            req = req.force();
        }
        match req.wait().await {
            Ok(_) => Ok(()),
            Err(virtax::Error::Missing(_)) => Ok(()),
            Err(e) => Err(map_err(e)),
        }
    }

    async fn remove_machine(&self, machine_id: &str, remove_all_disks: bool) -> BackendResult<()> {
        let id = parse_machine_id(machine_id)?;
        let mut req = self.client.machine(&id).remove();
        if remove_all_disks {
            req = req.disks(RemoveDisks::All);
        }
        match req.await {
            Ok(_) => Ok(()),
            Err(virtax::Error::Missing(_)) => Ok(()),
            Err(e) => Err(map_err(e)),
        }
    }

    async fn capture_point(
        &self,
        machine_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<PointInfo> {
        let id = parse_machine_id(machine_id)?;
        let mut req = self.client.machine(&id).capture().name(name);
        for (k, v) in labels {
            req = req.label(k, v);
        }
        let point = req.await.map_err(map_err)?;
        Ok(map_point(point))
    }

    async fn wait_point_ready(&self, point_id: &str) -> BackendResult<PointInfo> {
        let id = parse_point_id(point_id)?;
        let point = self.client.point(&id).ready().await.map_err(map_err)?;
        Ok(map_point(point))
    }

    async fn get_point(&self, point_id: &str) -> BackendResult<PointInfo> {
        let id = parse_point_id(point_id)?;
        let point = self.client.point(&id).get().await.map_err(map_err)?;
        Ok(map_point(point))
    }

    async fn copy_point_boot_disk(
        &self,
        point_id: &str,
        name: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<DiskInfo> {
        let point = self.wait_point_ready(point_id).await?;
        let boot_id = point
            .boot_disk_id
            .ok_or_else(|| BackendError::Invalid(format!("point '{point_id}' has no boot disk")))?;
        self.copy_disk(&boot_id, name, labels).await
    }

    async fn remove_point(&self, point_id: &str) -> BackendResult<()> {
        let id = parse_point_id(point_id)?;
        match self.client.point(&id).remove().await {
            Ok(_) => Ok(()),
            Err(virtax::Error::Missing(_)) => Ok(()),
            Err(e) => Err(map_err(e)),
        }
    }

    async fn exec_sync(
        &self,
        machine_id: &str,
        cmd: Vec<String>,
        timeout: Option<Duration>,
    ) -> BackendResult<ExecResult> {
        let id = parse_machine_id(machine_id)?;
        let mut exec = Exec::new(cmd);
        if let Some(t) = timeout {
            exec = exec.timeout(t);
        }
        let input = tokio_stream::iter(vec![Typed::End]);
        let mut stream = self
            .client
            .machine(&id)
            .exec(exec, input)
            .await
            .map_err(map_err)?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_code = 0;

        while let Some(item) = stream.next().await {
            match item.map_err(map_err)? {
                Written::Output(b) => stdout.extend_from_slice(&b),
                Written::Errors(b) => stderr.extend_from_slice(&b),
                Written::Exited(Ended::Code(c)) => exit_code = c,
                Written::Exited(Ended::Signal(_)) => exit_code = 137,
                _ => {}
            }
        }

        Ok(ExecResult {
            stdout,
            stderr,
            exit_code,
        })
    }

    async fn logs_stream(
        &self,
        machine_id: &str,
        follow: bool,
        tail: Option<u32>,
    ) -> BackendResult<LogLineStream> {
        let id = parse_machine_id(machine_id)?;
        let stream = self
            .client
            .machine(&id)
            .logs(follow, tail)
            .await
            .map_err(map_err)?;
        let mapped = stream.map(|item| {
            item.map(|line| LogLine {
                at: line.at,
                stream: match line.stream {
                    LineStream::Output => LogStreamKind::Stdout,
                    LineStream::Errors => LogStreamKind::Stderr,
                    _ => LogStreamKind::Stdout,
                },
                line: line.line,
            })
            .map_err(map_err)
        });
        Ok(Box::pin(mapped))
    }

    async fn watch_machine(&self, machine_id: &str) -> BackendResult<MachineWatchStream> {
        let id = parse_machine_id(machine_id)?;
        let stream = self.client.machine(&id).watch();
        let mapped = stream.map(|item| item.map(map_machine).map_err(map_err));
        Ok(Box::pin(mapped))
    }

    async fn list_workers(&self) -> BackendResult<Vec<WorkerInfo>> {
        let nodes = self.client.nodes().await.map_err(map_err)?;
        let workers = nodes
            .members
            .into_iter()
            .filter_map(|member| match member {
                Member::Worker(w) => {
                    let membership = match w.membership {
                        Membership::Serving => WorkerMembership::Serving,
                        Membership::Draining => WorkerMembership::Draining,
                        Membership::Drained => WorkerMembership::Drained,
                        _ => WorkerMembership::Drained,
                    };
                    let placement = match w.placement {
                        Placement::Included => WorkerPlacement::Included,
                        Placement::Excluded => WorkerPlacement::Excluded,
                        _ => WorkerPlacement::Excluded,
                    };
                    let health = match w.health {
                        Health::Alive => WorkerHealth::Alive,
                        Health::Dead => WorkerHealth::Dead,
                        _ => WorkerHealth::Dead,
                    };
                    let architecture = w.has.as_ref().map(|h| match h.architecture {
                        Architecture::X86_64 => "x86-64".to_string(),
                        Architecture::Arm64 => "arm64".to_string(),
                        _ => "unknown".to_string(),
                    });
                    Some(WorkerInfo {
                        name: w.name.to_string(),
                        address: w.at,
                        architecture,
                        membership,
                        placement,
                        health,
                        cpus: w.cpus,
                        memory_total_bytes: w.memory_total.map(|b| b.get()),
                    })
                }
                _ => None,
            })
            .collect();
        Ok(workers)
    }

    async fn move_machine(&self, spec: MoveMachineSpec) -> BackendResult<MachineInfo> {
        let id = parse_machine_id(&spec.machine_id)?;
        let mut req = self.client.machine(&id).move_();
        if let Some(w) = spec.to_worker {
            req = req.to(NodeName::from(w));
        }
        if let Some(d) = spec.max_downtime {
            req = req.held_still_at_most(d);
        }
        match req.wait().await.map_err(map_err)? {
            Arrival::Arrived(m) => Ok(map_machine(m)),
            Arrival::CalledOff { why, .. } => Err(BackendError::MoveCalledOff(why)),
            Arrival::Overtaken(m) => Err(BackendError::Conflict(format!(
                "machine move overtaken (wanted {:?})",
                m.wanted
            ))),
        }
    }

    async fn watch_move(&self, machine_id: &str) -> BackendResult<MoveProgressStream> {
        let id = parse_machine_id(machine_id)?;
        let stream = self.client.machine(&id).moving().await.map_err(map_err)?;
        let mapped = stream.map(|item| {
            item.map(|p| MoveProgress {
                machine_id: p.machine.to_string(),
                from_worker: p.from.to_string(),
                to_worker: p.to.to_string(),
                step: match p.step {
                    VirtaxMoveStep::Preparing => MoveStep::Preparing,
                    VirtaxMoveStep::CopyingMemory => MoveStep::CopyingMemory,
                    VirtaxMoveStep::SwitchingOver => MoveStep::SwitchingOver,
                    VirtaxMoveStep::Done => MoveStep::Done,
                    VirtaxMoveStep::Failed => MoveStep::Failed,
                    _ => MoveStep::Failed,
                },
                round: p.round,
                remaining_bytes: p.remaining.map(|b| b.get()),
                held_still: p.held_still,
                why: p.why,
            })
            .map_err(map_err)
        });
        Ok(Box::pin(mapped))
    }

    async fn bring_machine_back(
        &self,
        machine_id: &str,
        silent: bool,
    ) -> BackendResult<MachineInfo> {
        let id = parse_machine_id(machine_id)?;
        let mut req = self.client.machine(&id).back();
        if silent {
            req = req.silent();
        }
        let m = req.await.map_err(map_err)?;
        Ok(map_machine(m))
    }

    async fn update_machine_labels(
        &self,
        machine_id: &str,
        labels: BTreeMap<String, String>,
    ) -> BackendResult<MachineInfo> {
        let id = parse_machine_id(machine_id)?;
        // UpdateMachine replaces name, labels, and tags whole — preserve name and tags.
        let current = self.client.machine(&id).get().await.map_err(map_err)?;
        let mut req = self
            .client
            .machine(&id)
            .update()
            .labels(labels)
            .tags(current.tags);
        if !current.name.is_empty() {
            req = req.name(current.name);
        }
        let updated = req.await.map_err(map_err)?;
        Ok(map_machine(updated))
    }
}

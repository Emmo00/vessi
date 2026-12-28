use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use tracing::{info, warn};
use vessi_backend::{BackendError, MachineEnded, MachinePhase, VirtaxBackend};
use vessi_core::state::{ContainerPhase, StateStore, VessiState};
use vessi_core::{LABEL_CONTAINER_ID, LABEL_IMAGE_REF, LABEL_MANAGED, LABEL_NODE};

fn is_managed_for_node(labels: &BTreeMap<String, String>, node_name: &str) -> bool {
    labels.get(LABEL_MANAGED).map(String::as_str) == Some("true")
        && labels.get(LABEL_NODE).map(String::as_str) == Some(node_name)
}

pub fn ended_to_exit_code(ended: &MachineEnded) -> i32 {
    match ended {
        MachineEnded::Code(c) => *c,
        MachineEnded::Signal(_) => 137,
    }
}

/// Reconciles local persisted state against virtax machines and disks for `node_name`.
/// Cleans up orphan machines and unreferenced container boot disks left from a crash (R6).
pub async fn reconcile_on_startup(
    backend: &Arc<dyn VirtaxBackend>,
    store: &StateStore,
    state: &mut VessiState,
    node_name: &str,
    network_name: &str,
) -> Result<(), BackendError> {
    let network_id = backend.ensure_network(network_name).await?;
    state.network_id = Some(network_id);

    let machines = backend.list_machines().await?;
    let machine_map: BTreeMap<String, _> = machines
        .into_iter()
        .filter(|m| is_managed_for_node(&m.labels, node_name))
        .map(|m| (m.id.clone(), m))
        .collect();

    let mut referenced_machines = HashSet::new();
    let mut referenced_disks = HashSet::new();
    let mut sandbox_ips: BTreeMap<String, String> = BTreeMap::new();

    for img in state.images.values() {
        referenced_disks.insert(img.id.clone());
    }

    let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
    for ctr in state.containers.values_mut() {
        if let Some(ref d) = ctr.base_disk_id {
            referenced_disks.insert(d.clone());
        }
        if let Some(ref d) = ctr.boot_disk_id {
            referenced_disks.insert(d.clone());
        }
        if let Some(ref mid) = ctr.machine_id {
            referenced_machines.insert(mid.clone());
            if let Some(m) = machine_map.get(mid) {
                if let Some(ref ip) = m.address {
                    sandbox_ips.insert(ctr.sandbox_id.clone(), ip.clone());
                }
                match m.phase {
                    MachinePhase::Running => {
                        ctr.phase = ContainerPhase::Running;
                    }
                    MachinePhase::Stopped => {
                        if ctr.phase != ContainerPhase::Exited {
                            ctr.phase = ContainerPhase::Exited;
                            ctr.finished_at_ns.get_or_insert(now_ns);
                        }
                        if let Some(ref ended) = m.ended {
                            ctr.exit_code = Some(ended_to_exit_code(ended));
                        }
                    }
                    _ => {}
                }
            } else if ctr.phase == ContainerPhase::Running {
                ctr.phase = ContainerPhase::Exited;
                ctr.finished_at_ns.get_or_insert(now_ns);
                ctr.reason = Some("MachineNotFound".to_string());
            }
        }
    }

    for (sbx_id, ip) in sandbox_ips {
        if let Some(sbx) = state.sandboxes.get_mut(&sbx_id) {
            sbx.ip = Some(ip);
        }
    }

    // Remove orphan machines belonging to this node that are not in state.
    for (mid, _) in machine_map {
        if !referenced_machines.contains(&mid) {
            warn!(machine_id = %mid, node = %node_name, "cleaning up orphan virtax machine");
            if let Err(err) = backend.stop_machine(&mid, true).await {
                warn!(machine_id = %mid, error = %err, "failed stopping orphan machine");
            }
            if let Err(err) = backend.remove_machine(&mid, true).await {
                warn!(machine_id = %mid, error = %err, "failed removing orphan machine");
            }
        }
    }

    // Remove orphan container boot disks belonging to this node.
    let disks = backend.list_disks().await?;
    for disk in disks {
        if !is_managed_for_node(&disk.labels, node_name) {
            continue;
        }
        if disk.frozen || disk.labels.contains_key(LABEL_IMAGE_REF) {
            continue;
        }
        if disk.labels.contains_key(LABEL_CONTAINER_ID) && !referenced_disks.contains(&disk.id) {
            warn!(disk_id = %disk.id, node = %node_name, "cleaning up orphan virtax disk");
            if let Err(err) = backend.remove_disk(&disk.id).await {
                warn!(disk_id = %disk.id, error = %err, "failed removing orphan disk");
            }
        }
    }

    if let Err(err) = store.save(state) {
        return Err(BackendError::Other(format!(
            "failed saving reconciled state: {err}"
        )));
    }

    info!(
        node = %node_name,
        sandboxes = state.sandboxes.len(),
        containers = state.containers.len(),
        images = state.images.len(),
        "reconcile complete"
    );
    Ok(())
}

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use tracing::{info, warn};
use vessi_backend::{BackendError, MachineEnded, MachineInfo, MachinePhase, VirtaxBackend};
use vessi_core::state::{ContainerPhase, OwnershipState, StateStore, VessiState};
use vessi_core::{
    LABEL_BOOT_DISK_ID, LABEL_CONTAINER_ID, LABEL_IMAGE_REF, LABEL_MANAGED, LABEL_MIGRATION_TOKEN,
    LABEL_NODE, LABEL_OWNER_EPOCH, LABEL_SANDBOX_ID,
};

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

fn apply_machine_phase(
    ctr: &mut vessi_core::state::ContainerRecord,
    sandbox_ips: &mut BTreeMap<String, String>,
    m: &MachineInfo,
    now_ns: i64,
) {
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
    reconcile_on_startup_with_worker(backend, store, state, node_name, network_name, None).await
}

/// Worker- and ownership-aware reconciliation supporting cross-node live migration recovery.
pub async fn reconcile_on_startup_with_worker(
    backend: &Arc<dyn VirtaxBackend>,
    store: &StateStore,
    state: &mut VessiState,
    node_name: &str,
    network_name: &str,
    virtax_worker: Option<&str>,
) -> Result<(), BackendError> {
    let network_id = backend.ensure_network(network_name).await?;
    state.network_id = Some(network_id);

    let all_machines = backend.list_machines().await?;

    // Track boot disks and container IDs referenced by ANY machine across the cluster
    // so Node A's orphan disk reaper never deletes a disk belonging to a migrated VM.
    let mut cluster_attached_disks = HashSet::new();
    let mut cluster_active_container_ids = HashSet::new();
    let mut local_node_machines: BTreeMap<String, MachineInfo> = BTreeMap::new();

    for m in all_machines {
        if is_managed_for_node(&m.labels, node_name) {
            local_node_machines.insert(m.id.clone(), m);
        } else {
            if let Some(boot_disk) = m.labels.get(LABEL_BOOT_DISK_ID) {
                cluster_attached_disks.insert(boot_disk.clone());
            }
            if let Some(cid) = m.labels.get(LABEL_CONTAINER_ID) {
                cluster_active_container_ids.insert(cid.clone());
            }
        }
    }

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
        let Some(mid) = ctr.machine_id.clone() else {
            continue;
        };
        referenced_machines.insert(mid.clone());

        match ctr.ownership.clone() {
            OwnershipState::Owned { epoch } => {
                let looked_up = match local_node_machines.get(&mid).cloned() {
                    Some(m) => Ok(m),
                    None => backend.get_machine(&mid).await,
                };
                match looked_up {
                    Ok(m) => {
                        let v_epoch = m
                            .labels
                            .get(LABEL_OWNER_EPOCH)
                            .and_then(|s| s.parse::<u64>().ok())
                            .unwrap_or(epoch);
                        if m.labels.get(LABEL_NODE).map(String::as_str) != Some(node_name)
                            || v_epoch > epoch
                        {
                            // Machine has moved to a newer owner on another node; do not mark Exited.
                            warn!(
                                container_id = %ctr.id,
                                machine_id = %mid,
                                local_epoch = epoch,
                                virtax_epoch = v_epoch,
                                virtax_node = ?m.labels.get(LABEL_NODE),
                                "owned container's machine appears owned elsewhere; skipping exit transition"
                            );
                        } else {
                            apply_machine_phase(ctr, &mut sandbox_ips, &m, now_ns);
                        }
                    }
                    Err(BackendError::NotFound(_)) => {
                        if ctr.phase == ContainerPhase::Running {
                            ctr.phase = ContainerPhase::Exited;
                            ctr.finished_at_ns.get_or_insert(now_ns);
                            ctr.reason = Some("MachineNotFound".to_string());
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
            OwnershipState::FrozenForMove { epoch, token, .. } => {
                // Always inspect by machine ID directly; a changed node label or worker MUST NOT
                // mark the container as Exited.
                match backend.get_machine(&mid).await {
                    Ok(m) => {
                        let v_epoch = m
                            .labels
                            .get(LABEL_OWNER_EPOCH)
                            .and_then(|s| s.parse::<u64>().ok());
                        let v_node = m.labels.get(LABEL_NODE).map(String::as_str);
                        if let Some(ve) = v_epoch
                            && ve > epoch
                            && v_node.is_some_and(|vn| vn != node_name)
                        {
                            // Destination completed adoption while this source daemon was down;
                            // self-heal to Relinquished so future local cleanup succeeds safely.
                            ctr.ownership = OwnershipState::Relinquished { epoch: ve, token };
                            info!(
                                container_id = %ctr.id,
                                machine_id = %mid,
                                new_epoch = ve,
                                dest_node = ?v_node,
                                "self-healed FrozenForMove container to Relinquished after reboot"
                            );
                        } else if m.phase == MachinePhase::Stopped && v_node == Some(node_name) {
                            apply_machine_phase(ctr, &mut sandbox_ips, &m, now_ns);
                        }
                    }
                    Err(BackendError::NotFound(_)) => {
                        warn!(
                            container_id = %ctr.id,
                            machine_id = %mid,
                            "frozen container's machine not found during reconcile; leaving FrozenForMove"
                        );
                    }
                    Err(err) => return Err(err),
                }
            }
            OwnershipState::Adopting { epoch, token } => {
                match backend.get_machine(&mid).await {
                    Ok(m) => {
                        let v_epoch = m
                            .labels
                            .get(LABEL_OWNER_EPOCH)
                            .and_then(|s| s.parse::<u64>().ok());
                        let v_node = m.labels.get(LABEL_NODE).map(String::as_str);
                        let v_cid = m.labels.get(LABEL_CONTAINER_ID).map(String::as_str);
                        let v_tok = m.labels.get(LABEL_MIGRATION_TOKEN).map(String::as_str);

                        if v_node == Some(node_name)
                            && v_epoch == Some(epoch)
                            && v_cid == Some(ctr.id.as_str())
                        {
                            // Crash after updating Virtax labels, before persisting Owned(E+1).
                            ctr.ownership = OwnershipState::Owned { epoch };
                            ctr.started_at_ns.get_or_insert(now_ns);
                            apply_machine_phase(ctr, &mut sandbox_ips, &m, now_ns);
                            info!(
                                container_id = %ctr.id,
                                machine_id = %mid,
                                epoch,
                                "recovered Adopting container directly to Owned after label update"
                            );
                        } else if ctr.started_at_ns.is_some()
                            && v_tok == Some(token.as_str())
                            && v_epoch == epoch.checked_sub(1)
                            && m.moving_to.is_none()
                            && m.arriving_from.is_none()
                            && virtax_worker.is_none_or(|w| m.on_worker.as_deref() == Some(w))
                        {
                            // Crash after persisting Adopting(E+1), before Virtax label update.
                            let mut updated_labels = m.labels.clone();
                            updated_labels.insert(LABEL_MANAGED.to_string(), "true".to_string());
                            updated_labels.insert(LABEL_NODE.to_string(), node_name.to_string());
                            updated_labels
                                .insert(LABEL_SANDBOX_ID.to_string(), ctr.sandbox_id.clone());
                            updated_labels.insert(LABEL_CONTAINER_ID.to_string(), ctr.id.clone());
                            updated_labels.insert(LABEL_OWNER_EPOCH.to_string(), epoch.to_string());
                            updated_labels.remove(LABEL_MIGRATION_TOKEN);

                            let updated =
                                backend.update_machine_labels(&mid, updated_labels).await?;
                            ctr.ownership = OwnershipState::Owned { epoch };
                            apply_machine_phase(ctr, &mut sandbox_ips, &updated, now_ns);
                            info!(
                                container_id = %ctr.id,
                                machine_id = %mid,
                                epoch,
                                "replayed Virtax label update and recovered Adopting container to Owned"
                            );
                        }
                    }
                    Err(BackendError::NotFound(_)) => {
                        warn!(
                            container_id = %ctr.id,
                            machine_id = %mid,
                            "adopting container's machine not found during reconcile; leaving Adopting"
                        );
                    }
                    Err(err) => return Err(err),
                }
            }
            OwnershipState::Relinquished { .. } => {
                // Never touch Virtax or mark MachineNotFound for relinquished records.
            }
        }
    }

    for (sbx_id, ip) in sandbox_ips {
        if let Some(sbx) = state.sandboxes.get_mut(&sbx_id) {
            sbx.ip = Some(ip);
        }
    }

    // Remove orphan machines belonging to this node that are not in state and not migrating.
    for (mid, m) in local_node_machines {
        let keep_machine = referenced_machines.contains(&mid)
            || m.labels.contains_key(LABEL_MIGRATION_TOKEN)
            || m.moving_to.is_some()
            || m.arriving_from.is_some()
            || virtax_worker.is_some_and(|w| m.on_worker.as_deref() != Some(w));
        if keep_machine {
            if let Some(boot_disk) = m.labels.get(LABEL_BOOT_DISK_ID) {
                cluster_attached_disks.insert(boot_disk.clone());
            }
            if let Some(cid) = m.labels.get(LABEL_CONTAINER_ID) {
                cluster_active_container_ids.insert(cid.clone());
            }
            if !referenced_machines.contains(&mid) {
                info!(
                    machine_id = %mid,
                    node = %node_name,
                    on_worker = ?m.on_worker,
                    "skipping orphan reap for migrating or remote-worker machine"
                );
            }
            continue;
        }
        warn!(machine_id = %mid, node = %node_name, "cleaning up orphan virtax machine");
        if let Err(err) = backend.stop_machine(&mid, true).await {
            warn!(machine_id = %mid, error = %err, "failed stopping orphan machine");
        }
        if let Err(err) = backend.remove_machine(&mid, true).await {
            warn!(machine_id = %mid, error = %err, "failed removing orphan machine");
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
        if referenced_disks.contains(&disk.id) || cluster_attached_disks.contains(&disk.id) {
            continue;
        }
        if let Some(cid) = disk.labels.get(LABEL_CONTAINER_ID) {
            if cluster_active_container_ids.contains(cid) {
                continue;
            }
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

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use tracing::{info, warn};
use uuid::Uuid;
use vessi_backend::{MoveMachineSpec, VirtaxBackend};
use vessi_cri::ownership::v1::*;

use crate::error::MigratorError;
use crate::kube::KubeClient;
use crate::ownership_client::OwnershipClient;
use crate::planner::{
    build_destination_pod, node_ownership_endpoint, node_virtax_worker, pod_container_id,
    pod_is_ready, select_destination_node, validate_source_pod,
};

#[derive(Clone, Debug)]
pub struct MigrationSpec {
    pub namespace: String,
    pub pod_name: String,
    pub to_node: Option<String>,
    pub max_downtime: Option<Duration>,
    pub delete_source: bool,
    pub ready_timeout: Duration,
    pub poll_interval: Duration,
    pub ownership_port: u16,
    pub use_tls: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct MigrationReport {
    pub machine_id: String,
    pub namespace: String,
    pub source_pod: String,
    pub dest_pod: String,
    pub source_node: String,
    pub dest_node: String,
    pub source_worker: String,
    pub dest_worker: String,
    pub source_container_id: String,
    pub dest_container_id: String,
    pub source_ip: Option<String>,
    pub dest_ip: Option<String>,
    pub new_epoch: u64,
    pub source_deleted: bool,
    pub freeze_ms: f64,
    pub move_ms: f64,
    pub adopt_ready_ms: f64,
    pub total_ms: f64,
}

pub async fn migrate_pod(
    kube: &Arc<dyn KubeClient>,
    ownership: &Arc<dyn OwnershipClient>,
    backend: &Arc<dyn VirtaxBackend>,
    spec: MigrationSpec,
) -> Result<MigrationReport, MigratorError> {
    let total_start = Instant::now();

    // 1. Validate source Pod, nodes, and Virtax workers.
    let src_pod = kube.get_pod(&spec.namespace, &spec.pod_name).await?;
    let src_info = validate_source_pod(&src_pod)?;
    let src_node = kube.get_node(&src_info.node_name).await?;
    let src_worker = node_virtax_worker(&src_node)?;
    let src_ep = node_ownership_endpoint(&src_node, spec.ownership_port, spec.use_tls)?;

    let nodes = kube.list_nodes().await?;
    let workers = backend.list_workers().await?;
    let dst = select_destination_node(
        &nodes,
        &workers,
        &src_info.node_name,
        &src_worker,
        spec.to_node.as_deref(),
    )?;
    let dst_ep = node_ownership_endpoint(&dst.node_json, spec.ownership_port, spec.use_tls)?;

    // 2. Read current ownership from source vessid.
    let src_own = ownership
        .get_container_ownership(
            &src_ep,
            GetContainerOwnershipRequest {
                container_id: src_info.container_id.clone(),
            },
        )
        .await?;
    if src_own.kind != OwnershipKind::Owned as i32 {
        return Err(MigratorError::Validation(format!(
            "source container '{}' is not Owned (kind={})",
            src_info.container_id, src_own.kind
        )));
    }
    let old_epoch = src_own.epoch;
    let new_epoch = old_epoch + 1;
    let token = format!("mig-{}", Uuid::new_v4().simple());

    // 3. Freeze source container before calling Virtax move_().
    let freeze_start = Instant::now();
    let frozen = ownership
        .freeze_for_move(
            &src_ep,
            FreezeForMoveRequest {
                container_id: src_info.container_id.clone(),
                expected_epoch: old_epoch,
                token: token.clone(),
                to_worker: dst.worker_name.clone(),
            },
        )
        .await?;
    let machine_id = frozen.machine_id;
    let freeze_ms = freeze_start.elapsed().as_secs_f64() * 1000.0;

    // 4. Move microVM in Virtax (Move-Before-Create-Pod-B strategy).
    info!(
        machine_id = %machine_id,
        from_worker = %src_worker,
        to_worker = %dst.worker_name,
        "moving microVM in Virtax"
    );
    let move_start = Instant::now();
    let moved = match backend
        .move_machine(MoveMachineSpec {
            machine_id: machine_id.clone(),
            to_worker: Some(dst.worker_name.clone()),
            max_downtime: spec.max_downtime,
        })
        .await
    {
        Ok(m) => m,
        Err(err) => {
            warn!(machine_id = %machine_id, error = %err, "Virtax move failed; unfreezing source");
            if let Err(uerr) = ownership
                .unfreeze_move(
                    &src_ep,
                    UnfreezeMoveRequest {
                        container_id: src_info.container_id.clone(),
                        expected_epoch: old_epoch,
                        token: token.clone(),
                    },
                )
                .await
            {
                return Err(MigratorError::Other(format!(
                    "move failed ({err}) AND unfreeze failed ({uerr})"
                )));
            }
            return Err(MigratorError::RolledBack(format!(
                "Virtax move failed and source was unfrozen: {err}"
            )));
        }
    };
    let move_ms = move_start.elapsed().as_secs_f64() * 1000.0;

    // 5. Create destination Pod B using nodeAffinity (never spec.nodeName).
    let adopt_start = Instant::now();
    let dst_pod_manifest =
        build_destination_pod(&src_pod, &dst.node_name, &machine_id, &token, new_epoch)?;
    let dst_pod_name = dst_pod_manifest["metadata"]["name"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let created = match kube.create_pod(&spec.namespace, &dst_pod_manifest).await {
        Ok(p) => p,
        Err(err) => {
            rollback_after_move(
                kube,
                ownership,
                backend,
                &spec.namespace,
                None,
                &machine_id,
                &src_worker,
                &src_ep,
                &src_info.container_id,
                old_epoch,
                &token,
                spec.max_downtime,
            )
            .await?;
            return Err(MigratorError::RolledBack(format!(
                "failed creating destination pod '{dst_pod_name}' and rolled back: {err}"
            )));
        }
    };
    let _ = created;

    // 6. Wait for kube-scheduler + destination kubelet to adopt & report Ready.
    let deadline = Instant::now() + spec.ready_timeout;
    let (dst_container_id, dst_ip) = loop {
        let pod = kube.get_pod(&spec.namespace, &dst_pod_name).await?;
        let phase = pod
            .pointer("/status/phase")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        if phase == "Failed" {
            rollback_after_move(
                kube,
                ownership,
                backend,
                &spec.namespace,
                Some(&dst_pod_name),
                &machine_id,
                &src_worker,
                &src_ep,
                &src_info.container_id,
                old_epoch,
                &token,
                spec.max_downtime,
            )
            .await?;
            return Err(MigratorError::RolledBack(format!(
                "destination pod '{dst_pod_name}' entered Failed phase; rolled back"
            )));
        }
        let bound_node = pod
            .pointer("/spec/nodeName")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        if pod_is_ready(&pod)
            && bound_node == dst.node_name
            && let Some(cid) = pod_container_id(&pod)
        {
            let ip = pod
                .pointer("/status/podIP")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| moved.address.clone());
            break (cid, ip);
        }
        if Instant::now() >= deadline {
            rollback_after_move(
                kube,
                ownership,
                backend,
                &spec.namespace,
                Some(&dst_pod_name),
                &machine_id,
                &src_worker,
                &src_ep,
                &src_info.container_id,
                old_epoch,
                &token,
                spec.max_downtime,
            )
            .await?;
            return Err(MigratorError::RolledBack(format!(
                "timed out waiting for destination pod '{dst_pod_name}' to become Ready; rolled back"
            )));
        }
        tokio::time::sleep(spec.poll_interval).await;
    };
    let adopt_ready_ms = adopt_start.elapsed().as_secs_f64() * 1000.0;

    // 7. Verify destination vessid durably owns epoch E+1.
    let dst_own = ownership
        .get_container_ownership(
            &dst_ep,
            GetContainerOwnershipRequest {
                container_id: dst_container_id.clone(),
            },
        )
        .await?;
    if dst_own.kind != OwnershipKind::Owned as i32 || dst_own.epoch != new_epoch {
        return Err(MigratorError::Ownership(format!(
            "destination container '{dst_container_id}' reported kind={} epoch={}, expected Owned({new_epoch})",
            dst_own.kind, dst_own.epoch
        )));
    }

    // 8. Relinquish ownership on source vessid.
    ownership
        .relinquish_ownership(
            &src_ep,
            RelinquishOwnershipRequest {
                container_id: src_info.container_id.clone(),
                new_epoch,
                token,
            },
        )
        .await?;

    // 9. Optionally delete source Pod A (safe because source is Relinquished).
    if spec.delete_source {
        kube.delete_pod(&spec.namespace, &src_info.name).await?;
    }

    let total_ms = total_start.elapsed().as_secs_f64() * 1000.0;
    Ok(MigrationReport {
        machine_id,
        namespace: src_info.namespace,
        source_pod: src_info.name,
        dest_pod: dst_pod_name,
        source_node: src_info.node_name,
        dest_node: dst.node_name,
        source_worker: src_worker,
        dest_worker: dst.worker_name,
        source_container_id: src_info.container_id,
        dest_container_id: dst_container_id,
        source_ip: src_info.pod_ip,
        dest_ip: dst_ip,
        new_epoch,
        source_deleted: spec.delete_source,
        freeze_ms,
        move_ms,
        adopt_ready_ms,
        total_ms,
    })
}

#[allow(clippy::too_many_arguments)]
async fn rollback_after_move(
    kube: &Arc<dyn KubeClient>,
    ownership: &Arc<dyn OwnershipClient>,
    backend: &Arc<dyn VirtaxBackend>,
    namespace: &str,
    dst_pod_name: Option<&str>,
    machine_id: &str,
    src_worker: &str,
    src_ep: &str,
    src_container_id: &str,
    old_epoch: u64,
    token: &str,
    max_downtime: Option<Duration>,
) -> Result<(), MigratorError> {
    if let Some(name) = dst_pod_name
        && let Err(err) = kube.delete_pod(namespace, name).await
    {
        warn!(pod = %name, error = %err, "failed deleting failed destination pod during rollback");
    }
    backend
        .move_machine(MoveMachineSpec {
            machine_id: machine_id.to_string(),
            to_worker: Some(src_worker.to_string()),
            max_downtime,
        })
        .await
        .map_err(|e| {
            MigratorError::Other(format!(
                "rollback move back to '{src_worker}' failed for machine '{machine_id}': {e}"
            ))
        })?;
    ownership
        .unfreeze_move(
            src_ep,
            UnfreezeMoveRequest {
                container_id: src_container_id.to_string(),
                expected_epoch: old_epoch,
                token: token.to_string(),
            },
        )
        .await?;
    Ok(())
}

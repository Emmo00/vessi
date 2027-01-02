use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use tracing::{info, warn};
use uuid::Uuid;
use vessi_backend::{MoveMachineSpec, VirtaxBackend};
use vessi_core::{ADOPT_MACHINE_ANNOTATION, LIVE_MIGRATE_ANNOTATION};
use vessi_cri::ownership::v1::*;

use crate::crd::{
    CRD_RESOURCE, LABEL_MIGRATION_TRIGGER, LABEL_SOURCE_NODE, MigrationPhase, TRIGGER_NODE_DRAIN,
    VessiMigration, VessiMigrationSpec, build_vessimigration_object_with_labels,
};
use crate::error::MigratorError;
use crate::kube::KubeClient;
use crate::lease::LeaseManager;
use crate::ownership_client::OwnershipClient;
use crate::planner::{
    LABEL_RUNTIME, PodOwner, build_destination_pod, make_drain_migration_name, node_is_ready,
    node_ownership_endpoint, node_virtax_worker, pod_container_id, pod_is_ready,
    select_destination_node_for_pod, validate_replicaset_for_pod, validate_source_pod,
};
use crate::webhook::{AdoptionRegistry, AdoptionTicket};

#[derive(Clone, Debug)]
pub struct ControllerConfig {
    pub namespace: Option<String>,
    pub ownership_port: u16,
    pub use_tls: bool,
    pub ready_timeout: Duration,
    pub poll_interval: Duration,
    pub default_max_downtime_ms: Option<u64>,
}

#[derive(Clone)]
pub struct MigrationController {
    pub kube: Arc<dyn KubeClient>,
    pub ownership: Arc<dyn OwnershipClient>,
    pub backend: Arc<dyn VirtaxBackend>,
    pub registry: AdoptionRegistry,
    pub lease: LeaseManager,
    pub config: ControllerConfig,
}

fn now_rfc3339() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn elapsed_since(ts: Option<&str>, fallback: Duration) -> Duration {
    let Some(raw) = ts else {
        return fallback;
    };
    let Ok(dt) = DateTime::parse_from_rfc3339(raw) else {
        return fallback;
    };
    let secs = (Utc::now() - dt.with_timezone(&Utc)).to_std();
    secs.unwrap_or(Duration::ZERO)
}

fn is_cordoned_vessi_node(node: &serde_json::Value) -> Option<String> {
    let unschedulable = node
        .pointer("/spec/unschedulable")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let is_vessi = node
        .pointer(&format!(
            "/metadata/labels/{}",
            LABEL_RUNTIME.replace('/', "~1")
        ))
        .and_then(|v| v.as_str())
        == Some("true");
    if unschedulable && is_vessi {
        node.pointer("/metadata/name")
            .and_then(|v| v.as_str())
            .map(str::to_string)
    } else {
        None
    }
}

impl MigrationController {
    pub async fn reconcile_once(&self) -> Result<(), MigratorError> {
        let is_leader = self.lease.try_acquire_or_renew(&self.kube).await?;
        if !is_leader {
            self.registry.clear_unclaimed();
            return Ok(());
        }

        let nodes = self.kube.list_nodes().await?;
        let cordoned_vessi_nodes: HashSet<String> =
            nodes.iter().filter_map(is_cordoned_vessi_node).collect();

        let raw_list = self
            .kube
            .list_objects(CRD_RESOURCE, self.config.namespace.as_deref())
            .await?;

        let mut migrations: Vec<VessiMigration> = Vec::new();
        for raw in raw_list {
            match VessiMigration::from_value(raw) {
                Ok(m) => migrations.push(m),
                Err(err) => warn!(error = %err, "skipping malformed VessiMigration"),
            }
        }

        // Cancel pending drain-triggered migrations if the node was uncordoned before starting.
        let trigger_ptr = format!(
            "/metadata/labels/{}",
            LABEL_MIGRATION_TRIGGER.replace('/', "~1")
        );
        let src_node_ptr = format!("/metadata/labels/{}", LABEL_SOURCE_NODE.replace('/', "~1"));
        for m in &mut migrations {
            if m.status.phase != MigrationPhase::Pending {
                continue;
            }
            if m.raw.pointer(&trigger_ptr).and_then(|v| v.as_str()) != Some(TRIGGER_NODE_DRAIN) {
                continue;
            }
            let src_node = m
                .raw
                .pointer(&src_node_ptr)
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let node_name = match src_node {
                Some(n) => Some(n),
                None => self
                    .kube
                    .get_optional_object("pod", &m.namespace, &m.spec.pod_name)
                    .await?
                    .and_then(|p| {
                        p.pointer("/spec/nodeName")
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                    }),
            };
            if let Some(n) = node_name
                && !cordoned_vessi_nodes.contains(&n)
            {
                info!(migration = %m.key(), node = %n, "source node uncordoned; cancelling pending drain migration");
                let _ = self
                    .mark_failed(
                        m,
                        "DrainCancelled",
                        format!("source node '{n}' was uncordoned before migration started"),
                    )
                    .await;
            }
        }

        // Auto-create deterministic VessiMigration CRs for eligible Pods on cordoned Vessi nodes.
        if !cordoned_vessi_nodes.is_empty() {
            let mut existing_keys: HashSet<String> = migrations.iter().map(|m| m.key()).collect();
            let mut active_pod_targets: HashSet<(String, String)> = migrations
                .iter()
                .filter(|m| !m.status.phase.is_terminal())
                .map(|m| (m.namespace.clone(), m.spec.pod_name.clone()))
                .collect();

            let pods = self
                .kube
                .list_pods(self.config.namespace.as_deref())
                .await?;
            for pod in pods {
                if pod.pointer("/metadata/deletionTimestamp").is_some() {
                    continue;
                }
                let node_name = pod
                    .pointer("/spec/nodeName")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                if !cordoned_vessi_nodes.contains(node_name) {
                    continue;
                }
                let live_mig_anno = pod
                    .pointer(&format!(
                        "/metadata/annotations/{}",
                        LIVE_MIGRATE_ANNOTATION.replace('/', "~1")
                    ))
                    .and_then(|v| v.as_str());
                if live_mig_anno == Some("false") {
                    continue;
                }
                let Ok(src_info) = validate_source_pod(&pod) else {
                    continue;
                };
                let Some(pod_uid) = pod
                    .pointer("/metadata/uid")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };

                let cr_name = make_drain_migration_name(&src_info.name, pod_uid);
                let cr_key = format!("{}/{cr_name}", src_info.namespace);
                let pod_target = (src_info.namespace.clone(), src_info.name.clone());
                if existing_keys.contains(&cr_key) || active_pod_targets.contains(&pod_target) {
                    continue;
                }

                let labels = BTreeMap::from([
                    (
                        LABEL_MIGRATION_TRIGGER.to_string(),
                        TRIGGER_NODE_DRAIN.to_string(),
                    ),
                    (LABEL_SOURCE_NODE.to_string(), src_info.node_name.clone()),
                ]);
                let delete_source = matches!(src_info.owner, PodOwner::ReplicaSet { .. });
                let spec = VessiMigrationSpec {
                    pod_name: src_info.name.clone(),
                    to_node: None,
                    max_downtime_ms: self.config.default_max_downtime_ms,
                    delete_source,
                };
                let obj = build_vessimigration_object_with_labels(
                    &src_info.namespace,
                    &cr_name,
                    labels,
                    &spec,
                )?;
                match self.kube.create_object(&src_info.namespace, &obj).await {
                    Ok(created) => {
                        info!(
                            migration = %cr_key,
                            pod = %src_info.name,
                            node = %src_info.node_name,
                            delete_source,
                            "created drain VessiMigration CR"
                        );
                        existing_keys.insert(cr_key);
                        active_pod_targets.insert(pod_target);
                        if let Ok(m) = VessiMigration::from_value(created) {
                            migrations.push(m);
                        }
                    }
                    Err(err) => {
                        warn!(migration = %cr_key, error = %err, "failed creating drain VessiMigration CR");
                    }
                }
            }
        }

        let mut active_owners = HashSet::new();
        let mut active_machines = HashSet::new();
        let mut active_source_nodes = HashSet::new();
        for m in &migrations {
            if m.status.phase.is_active() {
                if let Some(ref uid) = m.status.owner_uid {
                    active_owners.insert(uid.clone());
                }
                if let Some(ref mid) = m.status.machine_id {
                    active_machines.insert(mid.clone());
                }
                if matches!(
                    m.status.phase,
                    MigrationPhase::Frozen
                        | MigrationPhase::Moved
                        | MigrationPhase::AwaitingReplacement
                ) && let Some(ref sn) = m.status.source_node
                {
                    active_source_nodes.insert(sn.clone());
                }
            }
        }

        // First advance active migrations, then eligible Pending ones.
        for mut m in migrations
            .iter()
            .filter(|m| m.status.phase.is_active())
            .cloned()
        {
            if let Err(err) = self.reconcile_one(&mut m).await {
                warn!(migration = %m.key(), phase = ?m.status.phase, error = %err, "reconcile error");
            }
        }

        for mut m in migrations
            .into_iter()
            .filter(|m| m.status.phase == MigrationPhase::Pending)
        {
            if let Err(err) = self
                .reconcile_pending(
                    &mut m,
                    &mut active_owners,
                    &mut active_machines,
                    &mut active_source_nodes,
                )
                .await
            {
                warn!(migration = %m.key(), error = %err, "pending reconcile error");
            }
        }

        Ok(())
    }

    async fn persist_status(&self, m: &mut VessiMigration) -> Result<(), MigratorError> {
        let updated_obj = m.to_updated_value()?;
        let saved = self.kube.replace_object(&m.namespace, &updated_obj).await?;
        m.raw = saved;
        Ok(())
    }

    async fn mark_failed(
        &self,
        m: &mut VessiMigration,
        reason: &str,
        message: impl Into<String>,
    ) -> Result<(), MigratorError> {
        self.registry.remove_ticket(&m.key());
        m.status.phase = MigrationPhase::Failed;
        m.status.reason = Some(reason.to_string());
        m.status.message = Some(message.into());
        m.status.completed_at = Some(now_rfc3339());
        self.persist_status(m).await
    }

    async fn reconcile_pending(
        &self,
        m: &mut VessiMigration,
        active_owners: &mut HashSet<String>,
        active_machines: &mut HashSet<String>,
        active_source_nodes: &mut HashSet<String>,
    ) -> Result<(), MigratorError> {
        let src_pod = match self.kube.get_pod(&m.namespace, &m.spec.pod_name).await {
            Ok(p) => p,
            Err(err) => {
                return self
                    .mark_failed(m, "SourcePodNotFound", err.to_string())
                    .await;
            }
        };
        let src_info = match validate_source_pod(&src_pod) {
            Ok(i) => i,
            Err(err) => {
                return self
                    .mark_failed(m, "ValidationFailed", err.to_string())
                    .await;
            }
        };

        // Serialize per source node so multi-Pod drains avoid bandwidth contention and
        // measure destination node remaining capacity accurately after each Pod lands.
        if active_source_nodes.contains(&src_info.node_name) {
            return Ok(());
        }

        let (owner_kind, owner_name, owner_uid) = match &src_info.owner {
            PodOwner::Standalone => ("Standalone".to_string(), String::new(), None),
            PodOwner::ReplicaSet { name, uid } => {
                if active_owners.contains(uid) {
                    return Ok(());
                }
                let rs = match self.kube.get_replicaset(&m.namespace, name).await {
                    Ok(r) => r,
                    Err(err) => {
                        return self
                            .mark_failed(m, "ReplicaSetNotFound", err.to_string())
                            .await;
                    }
                };
                if let Err(err) = validate_replicaset_for_pod(&rs, uid, &src_info.image) {
                    return self
                        .mark_failed(m, "ReplicaSetValidationFailed", err.to_string())
                        .await;
                }
                ("ReplicaSet".to_string(), name.clone(), Some(uid.clone()))
            }
        };

        let src_node = self.kube.get_node(&src_info.node_name).await?;
        let src_worker = match node_virtax_worker(&src_node) {
            Ok(w) => w,
            Err(err) => {
                return self
                    .mark_failed(m, "SourceNodeInvalid", err.to_string())
                    .await;
            }
        };
        let src_ep =
            node_ownership_endpoint(&src_node, self.config.ownership_port, self.config.use_tls)?;

        let nodes = self.kube.list_nodes().await?;
        let all_pods = self.kube.list_pods(None).await?;
        let workers = self.backend.list_workers().await?;
        let dst = match select_destination_node_for_pod(
            &nodes,
            &workers,
            &src_pod,
            &all_pods,
            &src_info.node_name,
            &src_worker,
            m.spec.to_node.as_deref(),
        ) {
            Ok(d) => d,
            Err(err) => {
                return self
                    .mark_failed(m, "NoDestinationNode", err.to_string())
                    .await;
            }
        };

        let src_own = match self
            .ownership
            .get_container_ownership(
                &src_ep,
                GetContainerOwnershipRequest {
                    container_id: src_info.container_id.clone(),
                },
            )
            .await
        {
            Ok(o) => o,
            Err(err) => {
                return self
                    .mark_failed(m, "OwnershipQueryFailed", err.to_string())
                    .await;
            }
        };
        if src_own.kind != OwnershipKind::Owned as i32 {
            return self
                .mark_failed(
                    m,
                    "SourceNotOwned",
                    format!("source container kind={} is not Owned", src_own.kind),
                )
                .await;
        }
        if active_machines.contains(&src_own.machine_id) {
            return Ok(());
        }

        let old_epoch = src_own.epoch;
        let new_epoch = old_epoch + 1;
        let token = format!("mig-{}", Uuid::new_v4().simple());

        let freeze_start = Instant::now();
        let frozen = match self
            .ownership
            .freeze_for_move(
                &src_ep,
                FreezeForMoveRequest {
                    container_id: src_info.container_id.clone(),
                    expected_epoch: old_epoch,
                    token: token.clone(),
                    to_worker: dst.worker_name.clone(),
                },
            )
            .await
        {
            Ok(f) => f,
            Err(err) => return self.mark_failed(m, "FreezeFailed", err.to_string()).await,
        };
        let freeze_ms = freeze_start.elapsed().as_secs_f64() * 1000.0;

        if let Some(ref uid) = owner_uid {
            active_owners.insert(uid.clone());
        }
        active_machines.insert(frozen.machine_id.clone());
        active_source_nodes.insert(src_info.node_name.clone());

        m.status.phase = MigrationPhase::Frozen;
        m.status.reason = None;
        m.status.message = None;
        m.status.machine_id = Some(frozen.machine_id);
        m.status.token = Some(token);
        m.status.source_epoch = Some(old_epoch);
        m.status.new_epoch = Some(new_epoch);
        m.status.source_pod = Some(src_info.name);
        m.status.source_node = Some(src_info.node_name);
        m.status.dest_node = Some(dst.node_name);
        m.status.source_worker = Some(src_worker);
        m.status.dest_worker = Some(dst.worker_name);
        m.status.source_container_id = Some(src_info.container_id);
        m.status.source_ip = src_info.pod_ip;
        m.status.owner_kind = Some(owner_kind);
        m.status.owner_name = if owner_name.is_empty() {
            None
        } else {
            Some(owner_name)
        };
        m.status.owner_uid = owner_uid;
        m.status.image = Some(src_info.image);
        m.status.freeze_ms = Some(freeze_ms);
        m.status.started_at = Some(now_rfc3339());
        self.persist_status(m).await
    }

    async fn reconcile_one(&self, m: &mut VessiMigration) -> Result<(), MigratorError> {
        match m.status.phase {
            MigrationPhase::Frozen => self.step_move(m).await,
            MigrationPhase::Moved => self.step_trigger_replacement(m).await,
            MigrationPhase::AwaitingReplacement => self.step_wait_adoption(m).await,
            MigrationPhase::Adopted => self.step_finalize(m).await,
            _ => Ok(()),
        }
    }

    async fn step_move(&self, m: &mut VessiMigration) -> Result<(), MigratorError> {
        let mid = m.status.machine_id.clone().unwrap_or_default();
        let src_node_name = m.status.source_node.clone().unwrap_or_default();
        let dst_worker = m.status.dest_worker.clone().unwrap_or_default();
        let src_cid = m.status.source_container_id.clone().unwrap_or_default();
        let old_epoch = m.status.source_epoch.unwrap_or(1);
        let token = m.status.token.clone().unwrap_or_default();

        // Idempotent check after controller crash: if the VM already arrived on dst_worker, skip move_machine.
        // If it is stuck arriving, roll it back cleanly via bring_machine_back(silent=true).
        if let Ok(cur) = self.backend.get_machine(&mid).await {
            if cur.arriving_from.is_some() {
                warn!(migration = %m.key(), machine_id = %mid, "machine stuck arriving; rolling back via bring_machine_back");
                self.backend.bring_machine_back(&mid, true).await?;
                if let Ok(src_node) = self.kube.get_node(&src_node_name).await
                    && let Ok(src_ep) = node_ownership_endpoint(
                        &src_node,
                        self.config.ownership_port,
                        self.config.use_tls,
                    )
                {
                    let _ = self
                        .ownership
                        .unfreeze_move(
                            &src_ep,
                            UnfreezeMoveRequest {
                                container_id: src_cid,
                                expected_epoch: old_epoch,
                                token,
                            },
                        )
                        .await;
                }
                return self
                    .mark_failed(
                        m,
                        "ArrivingRolledBack",
                        format!("machine '{mid}' was stuck arriving and was rolled back"),
                    )
                    .await;
            }
            if cur.on_worker.as_deref() == Some(dst_worker.as_str())
                && cur.moving_to.is_none()
                && cur.arriving_from.is_none()
            {
                m.status.phase = MigrationPhase::Moved;
                return self.persist_status(m).await;
            }
        }

        let max_downtime = m.spec.max_downtime_ms.map(Duration::from_millis);
        info!(migration = %m.key(), machine_id = %mid, to_worker = %dst_worker, "moving microVM in Virtax");
        let move_start = Instant::now();
        if let Err(err) = self
            .backend
            .move_machine(MoveMachineSpec {
                machine_id: mid.clone(),
                to_worker: Some(dst_worker),
                max_downtime,
            })
            .await
        {
            warn!(migration = %m.key(), error = %err, "Virtax move failed; unfreezing source");
            if let Ok(src_node) = self.kube.get_node(&src_node_name).await
                && let Ok(src_ep) = node_ownership_endpoint(
                    &src_node,
                    self.config.ownership_port,
                    self.config.use_tls,
                )
            {
                let _ = self
                    .ownership
                    .unfreeze_move(
                        &src_ep,
                        UnfreezeMoveRequest {
                            container_id: src_cid,
                            expected_epoch: old_epoch,
                            token,
                        },
                    )
                    .await;
            }
            return self.mark_failed(m, "MoveFailed", err.to_string()).await;
        }
        m.status.move_ms = Some(move_start.elapsed().as_secs_f64() * 1000.0);
        m.status.phase = MigrationPhase::Moved;
        self.persist_status(m).await
    }

    async fn step_trigger_replacement(&self, m: &mut VessiMigration) -> Result<(), MigratorError> {
        let mid = m.status.machine_id.clone().unwrap_or_default();
        let src_pod_name = m.status.source_pod.clone().unwrap_or_default();
        let dst_node = m.status.dest_node.clone().unwrap_or_default();
        let token = m.status.token.clone().unwrap_or_default();
        let new_epoch = m.status.new_epoch.unwrap_or(2);
        let owner_kind = m.status.owner_kind.as_deref().unwrap_or("Standalone");

        if owner_kind == "ReplicaSet" {
            let rs_uid = m.status.owner_uid.clone().unwrap_or_default();
            let image = m.status.image.clone().unwrap_or_default();
            self.registry.upsert_ticket(AdoptionTicket {
                migration_key: m.key(),
                namespace: m.namespace.clone(),
                replicaset_uid: rs_uid,
                image,
                machine_id: mid,
                token,
                expected_epoch: new_epoch,
                dest_node: dst_node,
                migrated_from: format!("{}/{}", m.namespace, src_pod_name),
                claimed: false,
                claimed_by_pod: None,
            });
            // Persist AwaitingReplacement BEFORE triggering deletion so a crash recovers cleanly.
            m.status.phase = MigrationPhase::AwaitingReplacement;
            self.persist_status(m).await?;
            self.kube
                .delete_pod_nowait(&m.namespace, &src_pod_name)
                .await?;
            return Ok(());
        }

        // Standalone Pod: check if destination Pod already exists (crash recovery).
        let existing_dst = self.find_adopting_pod(&m.namespace, &mid).await?;
        let dest_pod_name = if let Some(p) = existing_dst {
            p.pointer("/metadata/name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string()
        } else {
            let src_pod = self.kube.get_pod(&m.namespace, &src_pod_name).await?;
            let dst_manifest = build_destination_pod(&src_pod, &dst_node, &mid, &token, new_epoch)?;
            let name = dst_manifest["metadata"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            self.kube.create_pod(&m.namespace, &dst_manifest).await?;
            name
        };

        m.status.dest_pod = Some(dest_pod_name);
        m.status.phase = MigrationPhase::AwaitingReplacement;
        self.persist_status(m).await
    }

    async fn find_adopting_pod(
        &self,
        namespace: &str,
        machine_id: &str,
    ) -> Result<Option<serde_json::Value>, MigratorError> {
        let pods = self.kube.list_pods(Some(namespace)).await?;
        let anno_ptr = format!(
            "/metadata/annotations/{}",
            ADOPT_MACHINE_ANNOTATION.replace('/', "~1")
        );
        Ok(pods
            .into_iter()
            .find(|p| p.pointer(&anno_ptr).and_then(|v| v.as_str()) == Some(machine_id)))
    }

    async fn step_wait_adoption(&self, m: &mut VessiMigration) -> Result<(), MigratorError> {
        let mid = m.status.machine_id.clone().unwrap_or_default();
        let dst_node_name = m.status.dest_node.clone().unwrap_or_default();
        let src_node_name = m.status.source_node.clone().unwrap_or_default();
        let src_worker = m.status.source_worker.clone().unwrap_or_default();
        let src_pod_name = m.status.source_pod.clone().unwrap_or_default();
        let src_cid = m.status.source_container_id.clone().unwrap_or_default();
        let old_epoch = m.status.source_epoch.unwrap_or(1);
        let new_epoch = m.status.new_epoch.unwrap_or(2);
        let token = m.status.token.clone().unwrap_or_default();
        let owner_kind = m.status.owner_kind.as_deref().unwrap_or("Standalone");

        let maybe_dst_pod = self.find_adopting_pod(&m.namespace, &mid).await?;

        // Fast rollback for standalone Pods if the destination node goes NotReady before adoption.
        if owner_kind == "Standalone"
            && let Ok(dst_node) = self.kube.get_node(&dst_node_name).await
            && !node_is_ready(&dst_node)
        {
            warn!(migration = %m.key(), dest_node = %dst_node_name, "destination node became NotReady mid-adoption; rolling back immediately");
            self.registry.remove_ticket(&m.key());
            if let Some(ref dp) = m.status.dest_pod {
                let _ = self.kube.delete_pod(&m.namespace, dp).await;
            }
            let _ = self
                .backend
                .move_machine(MoveMachineSpec {
                    machine_id: mid,
                    to_worker: Some(src_worker),
                    max_downtime: m.spec.max_downtime_ms.map(Duration::from_millis),
                })
                .await;
            if let Ok(src_node) = self.kube.get_node(&src_node_name).await
                && let Ok(src_ep) = node_ownership_endpoint(
                    &src_node,
                    self.config.ownership_port,
                    self.config.use_tls,
                )
            {
                let _ = self
                    .ownership
                    .unfreeze_move(
                        &src_ep,
                        UnfreezeMoveRequest {
                            container_id: src_cid,
                            expected_epoch: old_epoch,
                            token,
                        },
                    )
                    .await;
            }
            return self
                .mark_failed(
                    m,
                    "DestinationNodeNotReady",
                    format!("destination node '{dst_node_name}' became NotReady during adoption"),
                )
                .await;
        }

        if owner_kind == "ReplicaSet" && maybe_dst_pod.is_none() {
            // Re-hydrate ticket on controller restart after lease failover.
            self.registry.upsert_ticket(AdoptionTicket {
                migration_key: m.key(),
                namespace: m.namespace.clone(),
                replicaset_uid: m.status.owner_uid.clone().unwrap_or_default(),
                image: m.status.image.clone().unwrap_or_default(),
                machine_id: mid.clone(),
                token: token.clone(),
                expected_epoch: new_epoch,
                dest_node: dst_node_name.clone(),
                migrated_from: format!("{}/{}", m.namespace, src_pod_name),
                claimed: false,
                claimed_by_pod: None,
            });
            // Ensure source deletion was actually issued if a crash occurred between persist & delete.
            if let Some(src_pod) = self
                .kube
                .get_optional_object("pod", &m.namespace, &src_pod_name)
                .await?
                && src_pod.pointer("/metadata/deletionTimestamp").is_none()
            {
                self.kube
                    .delete_pod_nowait(&m.namespace, &src_pod_name)
                    .await?;
            }
        }

        if let Some(dst_pod) = maybe_dst_pod {
            let dst_name = dst_pod
                .pointer("/metadata/name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let bound = dst_pod
                .pointer("/spec/nodeName")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            let phase = dst_pod
                .pointer("/status/phase")
                .and_then(|v| v.as_str())
                .unwrap_or_default();

            if phase == "Failed" {
                self.registry.remove_ticket(&m.key());
                let _ = self.kube.delete_pod(&m.namespace, &dst_name).await;
                return self
                    .mark_failed(
                        m,
                        "DestinationPodFailed",
                        format!("destination pod '{dst_name}' entered Failed phase"),
                    )
                    .await;
            }

            if pod_is_ready(&dst_pod)
                && bound == dst_node_name
                && let Some(dst_cid) = pod_container_id(&dst_pod)
            {
                let dst_node = self.kube.get_node(&dst_node_name).await?;
                let dst_ep = node_ownership_endpoint(
                    &dst_node,
                    self.config.ownership_port,
                    self.config.use_tls,
                )?;
                let dst_own = self
                    .ownership
                    .get_container_ownership(
                        &dst_ep,
                        GetContainerOwnershipRequest {
                            container_id: dst_cid.clone(),
                        },
                    )
                    .await?;
                if dst_own.kind == OwnershipKind::Owned as i32 && dst_own.epoch == new_epoch {
                    self.registry.remove_ticket(&m.key());
                    let dst_ip = dst_pod
                        .pointer("/status/podIP")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    m.status.dest_pod = Some(dst_name);
                    m.status.dest_container_id = Some(dst_cid);
                    m.status.dest_ip = dst_ip;
                    let total_so_far =
                        elapsed_since(m.status.started_at.as_deref(), Duration::ZERO);
                    let prior_ms =
                        m.status.freeze_ms.unwrap_or(0.0) + m.status.move_ms.unwrap_or(0.0);
                    m.status.adopt_ready_ms =
                        Some((total_so_far.as_secs_f64() * 1000.0 - prior_ms).max(0.0));
                    m.status.phase = MigrationPhase::Adopted;
                    return self.persist_status(m).await;
                }
            }
        }

        // Check timeout.
        let elapsed = elapsed_since(m.status.started_at.as_deref(), Duration::ZERO);
        if elapsed >= self.config.ready_timeout {
            self.registry.remove_ticket(&m.key());
            let src_terminating = self
                .kube
                .get_optional_object("pod", &m.namespace, &src_pod_name)
                .await?
                .and_then(|p| p.pointer("/metadata/deletionTimestamp").cloned())
                .is_some();

            if let Some(ref dp) = m.status.dest_pod {
                let _ = self.kube.delete_pod(&m.namespace, dp).await;
            }
            if !src_terminating {
                let _ = self
                    .backend
                    .move_machine(MoveMachineSpec {
                        machine_id: mid,
                        to_worker: Some(src_worker),
                        max_downtime: m.spec.max_downtime_ms.map(Duration::from_millis),
                    })
                    .await;
                if let Ok(src_node) = self.kube.get_node(&src_node_name).await
                    && let Ok(src_ep) = node_ownership_endpoint(
                        &src_node,
                        self.config.ownership_port,
                        self.config.use_tls,
                    )
                {
                    let _ = self
                        .ownership
                        .unfreeze_move(
                            &src_ep,
                            UnfreezeMoveRequest {
                                container_id: src_cid,
                                expected_epoch: old_epoch,
                                token,
                            },
                        )
                        .await;
                }
            }
            return self
                .mark_failed(
                    m,
                    "ReadyTimeout",
                    "timed out waiting for replacement Pod to adopt and become Ready",
                )
                .await;
        }

        Ok(())
    }

    async fn step_finalize(&self, m: &mut VessiMigration) -> Result<(), MigratorError> {
        let src_node_name = m.status.source_node.clone().unwrap_or_default();
        let src_pod_name = m.status.source_pod.clone().unwrap_or_default();
        let src_cid = m.status.source_container_id.clone().unwrap_or_default();
        let new_epoch = m.status.new_epoch.unwrap_or(2);
        let token = m.status.token.clone().unwrap_or_default();
        let must_delete =
            m.spec.delete_source || m.status.owner_kind.as_deref() == Some("ReplicaSet");

        let mut source_unreachable_note: Option<String> = None;
        if let Ok(src_node) = self.kube.get_node(&src_node_name).await
            && let Ok(src_ep) =
                node_ownership_endpoint(&src_node, self.config.ownership_port, self.config.use_tls)
            && let Err(err) = self
                .ownership
                .relinquish_ownership(
                    &src_ep,
                    RelinquishOwnershipRequest {
                        container_id: src_cid,
                        new_epoch,
                        token,
                    },
                )
                .await
            && !err.to_string().contains("not found")
        {
            if !node_is_ready(&src_node) {
                warn!(
                    migration = %m.key(),
                    source_node = %src_node_name,
                    error = %err,
                    "source node is NotReady and unreachable during relinquish; completing (fenced by epoch)"
                );
                source_unreachable_note = Some(
                    "destination adopted; source node unreachable during relinquish (fenced by epoch)"
                        .to_string(),
                );
            } else {
                return Err(err);
            }
        }

        if must_delete
            && source_unreachable_note.is_none()
            && let Some(src_pod) = self
                .kube
                .get_optional_object("pod", &m.namespace, &src_pod_name)
                .await?
        {
            if src_pod.pointer("/metadata/deletionTimestamp").is_none() {
                self.kube
                    .delete_pod_nowait(&m.namespace, &src_pod_name)
                    .await?;
            }
            // Wait for source kubelet to finish deleting Pod A cleanly.
            return Ok(());
        }

        let total_ms =
            elapsed_since(m.status.started_at.as_deref(), Duration::ZERO).as_secs_f64() * 1000.0;
        m.status.total_ms = Some(total_ms);
        m.status.phase = MigrationPhase::Succeeded;
        if source_unreachable_note.is_some() {
            m.status.message = source_unreachable_note;
        }
        m.status.completed_at = Some(now_rfc3339());
        info!(
            migration = %m.key(),
            source_pod = %src_pod_name,
            dest_pod = ?m.status.dest_pod,
            epoch = new_epoch,
            total_ms = total_ms,
            "VessiMigration succeeded"
        );
        self.persist_status(m).await
    }
}

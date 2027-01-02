use serde_json::{Map, Value, json};
use uuid::Uuid;
use vessi_backend::{WorkerHealth, WorkerInfo, WorkerMembership, WorkerPlacement};
use vessi_core::{
    ADOPT_MACHINE_ANNOTATION, EXPECTED_EPOCH_ANNOTATION, MIGRATION_TOKEN_ANNOTATION,
    RESTORE_ANNOTATION, RUNTIME_NAME,
};

use crate::error::MigratorError;

pub const LABEL_RUNTIME: &str = "vessi.dev/runtime";
pub const LABEL_VIRTAX_WORKER: &str = "vessi.dev/virtax-worker";
pub const ANNOTATION_OWNERSHIP_ENDPOINT: &str = "vessi.dev/ownership-endpoint";
pub const ANNOTATION_MIGRATED_FROM: &str = "vessi.dev/migrated-from";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PodOwner {
    Standalone,
    ReplicaSet { name: String, uid: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourcePodInfo {
    pub namespace: String,
    pub name: String,
    pub node_name: String,
    pub container_name: String,
    pub container_id: String,
    pub image: String,
    pub pod_ip: Option<String>,
    pub owner: PodOwner,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DestinationNode {
    pub node_name: String,
    pub worker_name: String,
    pub node_json: Value,
}

pub fn extract_controller_replicaset(meta: &Value) -> Result<PodOwner, MigratorError> {
    let Some(owners) = meta.get("ownerReferences").and_then(Value::as_array) else {
        return Ok(PodOwner::Standalone);
    };
    if owners.is_empty() {
        return Ok(PodOwner::Standalone);
    }

    let controllers: Vec<&Value> = owners
        .iter()
        .filter(|o| o.get("controller").and_then(Value::as_bool) == Some(true))
        .collect();
    if controllers.len() != 1 {
        return Err(MigratorError::Validation(
            "only standalone Pods and Pods with a single ReplicaSet controller ownerReference are supported".to_string(),
        ));
    }
    let owner = controllers[0];
    let kind = owner
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if kind != "ReplicaSet" {
        return Err(MigratorError::Validation(format!(
            "unsupported controller owner kind '{kind}'; only standalone and ReplicaSet/Deployment-managed Pods are supported"
        )));
    }
    let name = owner
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            MigratorError::Validation("ReplicaSet ownerReference missing name".to_string())
        })?;
    let uid = owner
        .get("uid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            MigratorError::Validation("ReplicaSet ownerReference missing uid".to_string())
        })?;
    Ok(PodOwner::ReplicaSet {
        name: name.to_string(),
        uid: uid.to_string(),
    })
}

pub fn validate_source_pod(pod: &Value) -> Result<SourcePodInfo, MigratorError> {
    let meta = pod
        .get("metadata")
        .ok_or_else(|| MigratorError::Validation("pod missing metadata".to_string()))?;
    let name = meta
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MigratorError::Validation("pod missing metadata.name".to_string()))?;
    let namespace = meta
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or("default");

    let owner = extract_controller_replicaset(meta)?;

    let spec = pod
        .get("spec")
        .ok_or_else(|| MigratorError::Validation("pod missing spec".to_string()))?;
    let runtime_class = spec
        .get("runtimeClassName")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if runtime_class != RUNTIME_NAME {
        return Err(MigratorError::Validation(format!(
            "pod '{namespace}/{name}' runtimeClassName is '{runtime_class}', expected '{RUNTIME_NAME}'"
        )));
    }

    let node_name = spec
        .get("nodeName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            MigratorError::Validation(format!("pod '{namespace}/{name}' is unscheduled"))
        })?;

    let containers = spec
        .get("containers")
        .and_then(Value::as_array)
        .ok_or_else(|| MigratorError::Validation("pod missing spec.containers".to_string()))?;
    if containers.len() != 1 {
        return Err(MigratorError::Validation(format!(
            "pod '{namespace}/{name}' has {} containers; Vessi only supports single-container Pods",
            containers.len()
        )));
    }
    let container_name = containers[0]
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let image = containers[0]
        .get("image")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            MigratorError::Validation(format!("pod '{namespace}/{name}' missing container image"))
        })?
        .to_string();

    let status = pod
        .get("status")
        .ok_or_else(|| MigratorError::Validation("pod missing status".to_string()))?;
    let phase = status
        .get("phase")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if phase != "Running" {
        return Err(MigratorError::Validation(format!(
            "pod '{namespace}/{name}' phase is '{phase}', expected 'Running'"
        )));
    }

    let raw_cid = status
        .get("containerStatuses")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|cs| cs.get("containerID"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            MigratorError::Validation(format!(
                "pod '{namespace}/{name}' missing status.containerStatuses[0].containerID"
            ))
        })?;
    let container_id = raw_cid.strip_prefix("vessi://").ok_or_else(|| {
        MigratorError::Validation(format!(
            "pod '{namespace}/{name}' containerID '{raw_cid}' does not have 'vessi://' prefix"
        ))
    })?;
    if container_id.is_empty() {
        return Err(MigratorError::Validation(format!(
            "pod '{namespace}/{name}' has empty containerID"
        )));
    }

    let pod_ip = status
        .get("podIP")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    Ok(SourcePodInfo {
        namespace: namespace.to_string(),
        name: name.to_string(),
        node_name: node_name.to_string(),
        container_name,
        container_id: container_id.to_string(),
        image,
        pod_ip,
        owner,
    })
}

pub fn validate_replicaset_for_pod(
    rs: &Value,
    expected_uid: &str,
    pod_image: &str,
) -> Result<(), MigratorError> {
    let rs_name = rs
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or("<unknown>");
    let uid = rs
        .pointer("/metadata/uid")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if uid != expected_uid {
        return Err(MigratorError::Validation(format!(
            "ReplicaSet '{rs_name}' uid '{uid}' does not match pod owner uid '{expected_uid}'"
        )));
    }
    let replicas = rs
        .pointer("/spec/replicas")
        .and_then(Value::as_i64)
        .unwrap_or(1);
    if replicas < 1 {
        return Err(MigratorError::Validation(format!(
            "ReplicaSet '{rs_name}' has replicas={replicas}; cannot replace migrated Pod"
        )));
    }
    let tmpl_image = rs
        .pointer("/spec/template/spec/containers/0/image")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if tmpl_image != pod_image {
        return Err(MigratorError::Validation(format!(
            "ReplicaSet '{rs_name}' template image '{tmpl_image}' does not match pod image '{pod_image}'"
        )));
    }
    Ok(())
}

pub fn node_virtax_worker(node: &Value) -> Result<String, MigratorError> {
    let name = node
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or("<unknown>");
    node.pointer(&format!(
        "/metadata/labels/{}",
        escape_json_pointer(LABEL_VIRTAX_WORKER)
    ))
    .and_then(Value::as_str)
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .ok_or_else(|| {
        MigratorError::Validation(format!(
            "node '{name}' is missing required label '{LABEL_VIRTAX_WORKER}'"
        ))
    })
}

pub fn node_is_ready(node: &Value) -> bool {
    node.pointer("/status/conditions")
        .and_then(Value::as_array)
        .is_some_and(|conds| {
            conds.iter().any(|c| {
                c.get("type").and_then(Value::as_str) == Some("Ready")
                    && c.get("status").and_then(Value::as_str) == Some("True")
            })
        })
}

pub fn node_is_ready_and_schedulable(node: &Value) -> bool {
    if node
        .pointer("/spec/unschedulable")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return false;
    }
    let has_runtime = node
        .pointer(&format!(
            "/metadata/labels/{}",
            escape_json_pointer(LABEL_RUNTIME)
        ))
        .and_then(Value::as_str)
        == Some("true");
    if !has_runtime {
        return false;
    }
    node_is_ready(node)
}

pub fn parse_cpu_millis(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if let Some(m) = s.strip_suffix('m') {
        return m.parse::<u64>().ok();
    }
    let f = s.parse::<f64>().ok()?;
    if f < 0.0 || !f.is_finite() {
        return None;
    }
    Some((f * 1000.0).round() as u64)
}

pub fn parse_memory_bytes(raw: &str) -> Option<u64> {
    let s = raw.trim();
    let (num_str, mult): (&str, u64) = if let Some(n) = s.strip_suffix("Ki") {
        (n, 1024)
    } else if let Some(n) = s.strip_suffix("Mi") {
        (n, 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("Gi") {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("Ti") {
        (n, 1024u64.pow(4))
    } else if let Some(n) = s.strip_suffix('K') {
        (n, 1000)
    } else if let Some(n) = s.strip_suffix('M') {
        (n, 1_000_000)
    } else if let Some(n) = s.strip_suffix('G') {
        (n, 1_000_000_000)
    } else if let Some(n) = s.strip_suffix('T') {
        (n, 1_000_000_000_000)
    } else {
        (s, 1)
    };
    let val = num_str.parse::<u64>().ok()?;
    val.checked_mul(mult)
}

fn pod_resource_requests(pod: &Value) -> (u64, u64) {
    let mut cpu_m = 0u64;
    let mut mem_b = 0u64;
    if let Some(containers) = pod.pointer("/spec/containers").and_then(Value::as_array) {
        for c in containers {
            if let Some(raw) = c.pointer("/resources/requests/cpu").and_then(Value::as_str)
                && let Some(m) = parse_cpu_millis(raw)
            {
                cpu_m = cpu_m.saturating_add(m);
            }
            if let Some(raw) = c
                .pointer("/resources/requests/memory")
                .and_then(Value::as_str)
                && let Some(b) = parse_memory_bytes(raw)
            {
                mem_b = mem_b.saturating_add(b);
            }
        }
    }
    (cpu_m, mem_b)
}

pub fn pod_tolerates_node_taints(pod: &Value, node: &Value) -> bool {
    let Some(taints) = node.pointer("/spec/taints").and_then(Value::as_array) else {
        return true;
    };
    let tolerations = pod
        .pointer("/spec/tolerations")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    for taint in taints {
        let effect = taint
            .get("effect")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(effect, "NoSchedule" | "NoExecute") {
            continue;
        }
        let t_key = taint.get("key").and_then(Value::as_str).unwrap_or_default();
        let t_val = taint
            .get("value")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let tolerated = tolerations.iter().any(|tol| {
            let tol_effect = tol
                .get("effect")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if !tol_effect.is_empty() && tol_effect != effect {
                return false;
            }
            let tol_key = tol.get("key").and_then(Value::as_str).unwrap_or_default();
            let op = tol
                .get("operator")
                .and_then(Value::as_str)
                .unwrap_or("Equal");
            if op == "Exists" {
                return tol_key.is_empty() || tol_key == t_key;
            }
            let tol_val = tol.get("value").and_then(Value::as_str).unwrap_or_default();
            tol_key == t_key && tol_val == t_val
        });
        if !tolerated {
            return false;
        }
    }
    true
}

pub fn node_has_capacity_for_pod(node: &Value, pod: &Value, all_pods: &[Value]) -> bool {
    let node_name = match node.pointer("/metadata/name").and_then(Value::as_str) {
        Some(n) => n,
        None => return false,
    };
    let (req_cpu, req_mem) = pod_resource_requests(pod);
    if req_cpu == 0 && req_mem == 0 {
        return true;
    }

    let mut used_cpu = 0u64;
    let mut used_mem = 0u64;
    for p in all_pods {
        if p.pointer("/spec/nodeName").and_then(Value::as_str) != Some(node_name) {
            continue;
        }
        let phase = p
            .pointer("/status/phase")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if matches!(phase, "Succeeded" | "Failed") {
            continue;
        }
        let (c, m) = pod_resource_requests(p);
        used_cpu = used_cpu.saturating_add(c);
        used_mem = used_mem.saturating_add(m);
    }

    if req_cpu > 0
        && let Some(alloc_raw) = node
            .pointer("/status/allocatable/cpu")
            .and_then(Value::as_str)
        && let Some(alloc) = parse_cpu_millis(alloc_raw)
        && used_cpu.saturating_add(req_cpu) > alloc
    {
        return false;
    }
    if req_mem > 0
        && let Some(alloc_raw) = node
            .pointer("/status/allocatable/memory")
            .and_then(Value::as_str)
        && let Some(alloc) = parse_memory_bytes(alloc_raw)
        && used_mem.saturating_add(req_mem) > alloc
    {
        return false;
    }
    true
}

pub fn select_destination_node(
    nodes: &[Value],
    workers: &[WorkerInfo],
    source_node: &str,
    source_worker: &str,
    requested_node: Option<&str>,
) -> Result<DestinationNode, MigratorError> {
    select_destination_node_internal(
        nodes,
        workers,
        source_node,
        source_worker,
        requested_node,
        None,
        &[],
    )
}

pub fn select_destination_node_for_pod(
    nodes: &[Value],
    workers: &[WorkerInfo],
    source_pod: &Value,
    all_pods: &[Value],
    source_node: &str,
    source_worker: &str,
    requested_node: Option<&str>,
) -> Result<DestinationNode, MigratorError> {
    select_destination_node_internal(
        nodes,
        workers,
        source_node,
        source_worker,
        requested_node,
        Some(source_pod),
        all_pods,
    )
}

fn select_destination_node_internal(
    nodes: &[Value],
    workers: &[WorkerInfo],
    source_node: &str,
    source_worker: &str,
    requested_node: Option<&str>,
    source_pod: Option<&Value>,
    all_pods: &[Value],
) -> Result<DestinationNode, MigratorError> {
    let src_w = workers
        .iter()
        .find(|w| w.name == source_worker)
        .ok_or_else(|| {
            MigratorError::Validation(format!(
                "source Virtax worker '{source_worker}' not found in cluster"
            ))
        })?;

    for node in nodes {
        let name = match node.pointer("/metadata/name").and_then(Value::as_str) {
            Some(n) => n,
            None => continue,
        };
        if name == source_node {
            if requested_node == Some(name) {
                return Err(MigratorError::Validation(format!(
                    "destination node '{name}' cannot equal source node"
                )));
            }
            continue;
        }
        if let Some(req) = requested_node
            && name != req
        {
            continue;
        }
        if !node_is_ready_and_schedulable(node) {
            if requested_node.is_some() {
                return Err(MigratorError::Validation(format!(
                    "destination node '{name}' is not Ready, schedulable, or labeled '{LABEL_RUNTIME}=true'"
                )));
            }
            continue;
        }
        if let Some(pod) = source_pod {
            if !pod_tolerates_node_taints(pod, node) {
                if requested_node.is_some() {
                    return Err(MigratorError::Validation(format!(
                        "source pod does not tolerate taints on destination node '{name}'"
                    )));
                }
                continue;
            }
            if !node_has_capacity_for_pod(node, pod, all_pods) {
                if requested_node.is_some() {
                    return Err(MigratorError::Validation(format!(
                        "destination node '{name}' lacks allocatable CPU or memory capacity for pod"
                    )));
                }
                continue;
            }
        }
        let worker_name = match node_virtax_worker(node) {
            Ok(w) => w,
            Err(e) => {
                if requested_node.is_some() {
                    return Err(e);
                }
                continue;
            }
        };
        let Some(w) = workers.iter().find(|w| w.name == worker_name) else {
            if requested_node.is_some() {
                return Err(MigratorError::Validation(format!(
                    "Virtax worker '{worker_name}' for node '{name}' not found"
                )));
            }
            continue;
        };
        let eligible = w.membership == WorkerMembership::Serving
            && w.placement == WorkerPlacement::Included
            && w.health == WorkerHealth::Alive
            && w.architecture == src_w.architecture;
        if !eligible {
            if requested_node.is_some() {
                return Err(MigratorError::Validation(format!(
                    "Virtax worker '{worker_name}' is not eligible ({:?}/{:?}/{:?}, arch {:?} vs {:?})",
                    w.membership, w.placement, w.health, w.architecture, src_w.architecture
                )));
            }
            continue;
        }
        return Ok(DestinationNode {
            node_name: name.to_string(),
            worker_name,
            node_json: node.clone(),
        });
    }

    if let Some(req) = requested_node {
        Err(MigratorError::Validation(format!(
            "requested destination node '{req}' not found"
        )))
    } else {
        Err(MigratorError::Validation(
            "no eligible destination Vessi node found".to_string(),
        ))
    }
}

pub fn node_ownership_endpoint(
    node: &Value,
    default_port: u16,
    use_tls: bool,
) -> Result<String, MigratorError> {
    let name = node
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or("<unknown>");
    if let Some(ep) = node
        .pointer(&format!(
            "/metadata/annotations/{}",
            escape_json_pointer(ANNOTATION_OWNERSHIP_ENDPOINT)
        ))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return Ok(ep.to_string());
    }
    let ip = node
        .pointer("/status/addresses")
        .and_then(Value::as_array)
        .and_then(|addrs| {
            addrs.iter().find_map(|a| {
                (a.get("type").and_then(Value::as_str) == Some("InternalIP"))
                    .then(|| a.get("address").and_then(Value::as_str))
                    .flatten()
            })
        })
        .ok_or_else(|| {
            MigratorError::Validation(format!(
                "node '{name}' has neither '{ANNOTATION_OWNERSHIP_ENDPOINT}' annotation nor InternalIP"
            ))
        })?;
    let scheme = if use_tls { "https" } else { "http" };
    Ok(format!("{scheme}://{ip}:{default_port}"))
}

pub fn make_destination_pod_name(source_name: &str) -> String {
    let suffix = format!("-mig-{}", &Uuid::new_v4().simple().to_string()[..6]);
    let max_prefix = 63usize.saturating_sub(suffix.len());
    let mut prefix: String = source_name.chars().take(max_prefix).collect();
    while prefix.ends_with('-') || prefix.ends_with('.') {
        prefix.pop();
    }
    if prefix.is_empty() {
        prefix = "pod".to_string();
    }
    format!("{prefix}{suffix}")
}

/// Generates a deterministic DNS-safe `VessiMigration` name for node-drain triggers (`<= 63` chars).
pub fn make_drain_migration_name(pod_name: &str, pod_uid: &str) -> String {
    let clean_uid: String = pod_uid
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect::<String>()
        .to_ascii_lowercase();
    let suffix = if clean_uid.is_empty() {
        String::new()
    } else {
        format!("-{clean_uid}")
    };
    let head = "drain-";
    let max_pod = 63usize.saturating_sub(head.len() + suffix.len());
    let mut pod_part: String = pod_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(max_pod)
        .collect();
    while pod_part.ends_with('-') {
        pod_part.pop();
    }
    if pod_part.is_empty() {
        pod_part = "pod".to_string();
    }
    format!("{head}{pod_part}{suffix}")
}

/// Computes merged adoption annotations and host-pinning `nodeAffinity` (replacing any existing
/// `kubernetes.io/hostname` matchExpressions) shared by both standalone Pods and the webhook patch.
pub fn merge_adoption_annotations_and_affinity(
    existing_annotations: Option<&Map<String, Value>>,
    existing_affinity: Option<&Value>,
    dest_node: &str,
    machine_id: &str,
    token: &str,
    expected_epoch: u64,
    migrated_from: &str,
) -> (Value, Value) {
    let mut annotations = existing_annotations.cloned().unwrap_or_default();
    annotations.remove(RESTORE_ANNOTATION);
    annotations.remove("kubectl.kubernetes.io/last-applied-configuration");
    annotations.insert(
        ADOPT_MACHINE_ANNOTATION.to_string(),
        Value::String(machine_id.to_string()),
    );
    annotations.insert(
        MIGRATION_TOKEN_ANNOTATION.to_string(),
        Value::String(token.to_string()),
    );
    annotations.insert(
        EXPECTED_EPOCH_ANNOTATION.to_string(),
        Value::String(expected_epoch.to_string()),
    );
    annotations.insert(
        ANNOTATION_MIGRATED_FROM.to_string(),
        Value::String(migrated_from.to_string()),
    );

    let mut affinity = existing_affinity
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut node_affinity = affinity
        .get("nodeAffinity")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut required = node_affinity
        .get("requiredDuringSchedulingIgnoredDuringExecution")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut terms = required
        .get("nodeSelectorTerms")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let pin_expr = json!({
        "key": "kubernetes.io/hostname",
        "operator": "In",
        "values": [dest_node]
    });
    if terms.is_empty() {
        terms.push(json!({ "matchExpressions": [pin_expr] }));
    } else {
        for term in &mut terms {
            if let Some(obj) = term.as_object_mut() {
                let exprs = obj
                    .entry("matchExpressions")
                    .or_insert_with(|| Value::Array(Vec::new()));
                if let Some(arr) = exprs.as_array_mut() {
                    arr.retain(|e| {
                        e.get("key").and_then(Value::as_str) != Some("kubernetes.io/hostname")
                    });
                    arr.push(pin_expr.clone());
                }
            }
        }
    }
    required.insert("nodeSelectorTerms".to_string(), Value::Array(terms));
    node_affinity.insert(
        "requiredDuringSchedulingIgnoredDuringExecution".to_string(),
        Value::Object(required),
    );
    affinity.insert("nodeAffinity".to_string(), Value::Object(node_affinity));

    (Value::Object(annotations), Value::Object(affinity))
}

/// Builds a destination Pod manifest that uses `nodeAffinity` (never `spec.nodeName`)
/// so kube-scheduler performs normal scheduling/fit checks while pinning placement to `dest_node`.
pub fn build_destination_pod(
    source_pod: &Value,
    dest_node: &str,
    machine_id: &str,
    token: &str,
    expected_epoch: u64,
) -> Result<Value, MigratorError> {
    let info = validate_source_pod(source_pod)?;
    let dest_name = make_destination_pod_name(&info.name);
    let src_spec = source_pod
        .get("spec")
        .and_then(Value::as_object)
        .ok_or_else(|| MigratorError::Validation("source pod missing spec".to_string()))?;

    let (annotations, affinity) = merge_adoption_annotations_and_affinity(
        source_pod
            .pointer("/metadata/annotations")
            .and_then(Value::as_object),
        src_spec.get("affinity"),
        dest_node,
        machine_id,
        token,
        expected_epoch,
        &format!("{}/{}", info.namespace, info.name),
    );

    let labels = source_pod
        .pointer("/metadata/labels")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let mut dst_spec = Map::new();
    dst_spec.insert(
        "runtimeClassName".to_string(),
        Value::String(RUNTIME_NAME.to_string()),
    );
    dst_spec.insert("containers".to_string(), src_spec["containers"].clone());

    for key in [
        "restartPolicy",
        "tolerations",
        "dnsPolicy",
        "terminationGracePeriodSeconds",
        "automountServiceAccountToken",
    ] {
        if let Some(val) = src_spec.get(key) {
            dst_spec.insert(key.to_string(), val.clone());
        }
    }
    if !dst_spec.contains_key("automountServiceAccountToken") {
        dst_spec.insert(
            "automountServiceAccountToken".to_string(),
            Value::Bool(false),
        );
    }
    dst_spec.insert("affinity".to_string(), affinity);

    Ok(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": dest_name,
            "namespace": info.namespace,
            "labels": labels,
            "annotations": annotations,
        },
        "spec": dst_spec,
    }))
}

pub fn pod_is_ready(pod: &Value) -> bool {
    if pod.pointer("/status/phase").and_then(Value::as_str) != Some("Running") {
        return false;
    }
    pod.pointer("/status/conditions")
        .and_then(Value::as_array)
        .is_some_and(|conds| {
            conds.iter().any(|c| {
                c.get("type").and_then(Value::as_str) == Some("Ready")
                    && c.get("status").and_then(Value::as_str) == Some("True")
            })
        })
}

pub fn pod_container_id(pod: &Value) -> Option<String> {
    pod.pointer("/status/containerStatuses/0/containerID")
        .and_then(Value::as_str)
        .and_then(|raw| raw.strip_prefix("vessi://"))
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn escape_json_pointer(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

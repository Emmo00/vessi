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
pub struct SourcePodInfo {
    pub namespace: String,
    pub name: String,
    pub node_name: String,
    pub container_name: String,
    pub container_id: String,
    pub pod_ip: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DestinationNode {
    pub node_name: String,
    pub worker_name: String,
    pub node_json: Value,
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

    if meta
        .get("ownerReferences")
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty())
    {
        return Err(MigratorError::Validation(format!(
            "pod '{namespace}/{name}' has ownerReferences; Phase 3 supports standalone Pods only (Deployment/ReplicaSet handoff is Phase 4)"
        )));
    }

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
        pod_ip,
    })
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
    node.pointer("/status/conditions")
        .and_then(Value::as_array)
        .is_some_and(|conds| {
            conds.iter().any(|c| {
                c.get("type").and_then(Value::as_str) == Some("Ready")
                    && c.get("status").and_then(Value::as_str) == Some("True")
            })
        })
}

pub fn select_destination_node(
    nodes: &[Value],
    workers: &[WorkerInfo],
    source_node: &str,
    source_worker: &str,
    requested_node: Option<&str>,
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

    let mut annotations: Map<String, Value> = source_pod
        .pointer("/metadata/annotations")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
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
        Value::String(format!("{}/{}", info.namespace, info.name)),
    );

    let labels = source_pod
        .pointer("/metadata/labels")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let src_spec = source_pod
        .get("spec")
        .and_then(Value::as_object)
        .ok_or_else(|| MigratorError::Validation("source pod missing spec".to_string()))?;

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

    // Merge host-pinning nodeAffinity without bypassing kube-scheduler (no spec.nodeName!).
    let mut affinity = src_spec
        .get("affinity")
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
    dst_spec.insert("affinity".to_string(), Value::Object(affinity));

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

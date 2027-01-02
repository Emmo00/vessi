use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tonic::Request;
use vessi_backend::{FakeVirtaxBackend, MachinePhase, VirtaxBackend};
use vessi_core::state::{OwnershipState, StateStore};
use vessi_cri::ownership::v1::vessi_ownership_service_server::VessiOwnershipService;
use vessi_cri::ownership::v1::*;
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;
use vessi_daemon::service::VessiService;
use vessi_migrator::controller::{ControllerConfig, MigrationController};
use vessi_migrator::crd::{
    CRD_RESOURCE, MigrationPhase, VessiMigration, VessiMigrationSpec, build_vessimigration_object,
};
use vessi_migrator::error::MigratorError;
use vessi_migrator::kube::KubeClient;
use vessi_migrator::lease::LeaseManager;
use vessi_migrator::ownership_client::OwnershipClient;
use vessi_migrator::planner::{ANNOTATION_OWNERSHIP_ENDPOINT, LABEL_RUNTIME, LABEL_VIRTAX_WORKER};
use vessi_migrator::webhook::{AdoptionRegistry, AdoptionTicket};

const TEST_IMAGE: &str = "docker.io/library/python:3.13-alpine";

struct LocalOwnershipClient {
    endpoints: HashMap<String, VessiService>,
}

impl LocalOwnershipClient {
    fn svc(&self, ep: &str) -> Result<&VessiService, MigratorError> {
        self.endpoints
            .get(ep)
            .ok_or_else(|| MigratorError::Ownership(format!("unknown endpoint '{ep}'")))
    }
}

#[async_trait]
impl OwnershipClient for LocalOwnershipClient {
    async fn get_container_ownership(
        &self,
        endpoint: &str,
        req: GetContainerOwnershipRequest,
    ) -> Result<GetContainerOwnershipResponse, MigratorError> {
        self.svc(endpoint)?
            .get_container_ownership(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(e.to_string()))
    }

    async fn freeze_for_move(
        &self,
        endpoint: &str,
        req: FreezeForMoveRequest,
    ) -> Result<FreezeForMoveResponse, MigratorError> {
        self.svc(endpoint)?
            .freeze_for_move(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(e.to_string()))
    }

    async fn unfreeze_move(
        &self,
        endpoint: &str,
        req: UnfreezeMoveRequest,
    ) -> Result<UnfreezeMoveResponse, MigratorError> {
        self.svc(endpoint)?
            .unfreeze_move(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(e.to_string()))
    }

    async fn relinquish_ownership(
        &self,
        endpoint: &str,
        req: RelinquishOwnershipRequest,
    ) -> Result<RelinquishOwnershipResponse, MigratorError> {
        self.svc(endpoint)?
            .relinquish_ownership(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(e.to_string()))
    }
}

struct FakeKubeState {
    pods: BTreeMap<String, Value>,
    replicasets: BTreeMap<String, Value>,
    objects: BTreeMap<String, Value>,
    rv: u64,
    rs_replaced: bool,
}

struct FakeKube {
    state: Arc<Mutex<FakeKubeState>>,
    nodes: BTreeMap<String, Value>,
    node_services: HashMap<String, VessiService>,
    log_dirs: HashMap<String, String>,
    registry: Arc<Mutex<AdoptionRegistry>>,
}

impl FakeKube {
    fn next_rv(st: &mut FakeKubeState) -> String {
        st.rv += 1;
        st.rv.to_string()
    }

    fn obj_key(resource: &str, ns: &str, name: &str) -> String {
        format!("{resource}/{ns}/{name}")
    }

    async fn try_reap_terminating_pods(&self) {
        let candidates: Vec<(String, String, String)> = {
            let st = self.state.lock().await;
            st.pods
                .iter()
                .filter_map(|(k, p)| {
                    p.pointer("/metadata/deletionTimestamp")?;
                    let node = p.pointer("/spec/nodeName").and_then(Value::as_str)?;
                    let raw_cid = p
                        .pointer("/status/containerStatuses/0/containerID")
                        .and_then(Value::as_str)?;
                    let cid = raw_cid.strip_prefix("vessi://")?;
                    Some((k.clone(), node.to_string(), cid.to_string()))
                })
                .collect()
        };

        for (key, node, cid) in candidates {
            let Some(svc) = self.node_services.get(&node) else {
                continue;
            };
            // Simulate source kubelet calling StopContainer + RemoveContainer on retry.
            if svc
                .stop_container(Request::new(StopContainerRequest {
                    container_id: cid.clone(),
                    timeout: 0,
                }))
                .await
                .is_ok()
                && svc
                    .remove_container(Request::new(RemoveContainerRequest { container_id: cid }))
                    .await
                    .is_ok()
            {
                self.state.lock().await.pods.remove(&key);
            }
        }
    }

    async fn simulate_rs_replacement(&self, rs_key: &str, new_name: &str) {
        let rs = {
            let mut st = self.state.lock().await;
            if st.rs_replaced {
                return;
            }
            st.rs_replaced = true;
            st.replicasets[rs_key].clone()
        };
        let ns = rs["metadata"]["namespace"].as_str().unwrap_or("default");
        let rs_name = rs["metadata"]["name"].as_str().unwrap_or_default();
        let rs_uid = rs["metadata"]["uid"].as_str().unwrap_or_default();

        let mut candidate = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": new_name,
                "namespace": ns,
                "labels": rs["spec"]["template"]["metadata"]["labels"].clone(),
                "ownerReferences": [{
                    "apiVersion": "apps/v1",
                    "kind": "ReplicaSet",
                    "name": rs_name,
                    "uid": rs_uid,
                    "controller": true,
                    "blockOwnerDeletion": true
                }]
            },
            "spec": rs["spec"]["template"]["spec"].clone(),
        });

        // Pass replacement Pod through the MutatingAdmissionWebhook registry.
        let reg = self.registry.lock().await.clone();
        let review = json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "request": {
                "uid": "adm-1",
                "operation": "CREATE",
                "namespace": ns,
                "object": candidate,
            }
        });
        let resp = reg.mutate_admission_review(review);
        if let Some(patch_b64) = resp.pointer("/response/patch").and_then(Value::as_str) {
            let raw = BASE64.decode(patch_b64).expect("decode patch");
            let ops: Vec<Value> = serde_json::from_slice(&raw).expect("parse patch");
            for op in ops {
                let path = op["path"].as_str().unwrap_or_default();
                if path == "/metadata/annotations" {
                    candidate["metadata"]["annotations"] = op["value"].clone();
                } else if path == "/spec/affinity" {
                    candidate["spec"]["affinity"] = op["value"].clone();
                }
            }
        }

        // Simulate kube-scheduler reading nodeAffinity host pin and destination kubelet adopting via CRI.
        let target_node = candidate
            .pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/0/values/0")
            .and_then(Value::as_str)
            .expect("nodeAffinity host pin")
            .to_string();
        let svc = &self.node_services[&target_node];
        let log_dir = self.log_dirs[&target_node].clone();
        let annos: HashMap<String, String> = candidate
            .pointer("/metadata/annotations")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default();

        let sbx_id = svc
            .run_pod_sandbox(Request::new(RunPodSandboxRequest {
                config: Some(PodSandboxConfig {
                    metadata: Some(PodSandboxMetadata {
                        name: new_name.to_string(),
                        namespace: ns.to_string(),
                        uid: format!("uid-{new_name}"),
                        attempt: 0,
                    }),
                    log_directory: log_dir,
                    annotations: annos,
                    ..Default::default()
                }),
                runtime_handler: "vessi".to_string(),
            }))
            .await
            .expect("run_pod_sandbox rs-new")
            .into_inner()
            .pod_sandbox_id;

        let image = candidate["spec"]["containers"][0]["image"]
            .as_str()
            .unwrap_or(TEST_IMAGE);
        let ctr_id = svc
            .create_container(Request::new(CreateContainerRequest {
                pod_sandbox_id: sbx_id.clone(),
                config: Some(ContainerConfig {
                    metadata: Some(ContainerMetadata {
                        name: "app".to_string(),
                        attempt: 0,
                    }),
                    image: Some(ImageSpec {
                        image: image.to_string(),
                        ..Default::default()
                    }),
                    log_path: format!("{new_name}.log"),
                    ..Default::default()
                }),
                sandbox_config: None,
            }))
            .await
            .expect("create_container rs-new")
            .into_inner()
            .container_id;

        svc.start_container(Request::new(StartContainerRequest {
            container_id: ctr_id.clone(),
        }))
        .await
        .expect("start_container rs-new");

        let ip = svc
            .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
                pod_sandbox_id: sbx_id,
                verbose: false,
            }))
            .await
            .expect("status rs-new")
            .into_inner()
            .status
            .and_then(|s| s.network)
            .map(|n| n.ip)
            .unwrap_or_default();

        candidate["spec"]["nodeName"] = Value::String(target_node);
        candidate["status"] = json!({
            "phase": "Running",
            "podIP": ip,
            "conditions": [{ "type": "Ready", "status": "True" }],
            "containerStatuses": [{
                "name": "app",
                "ready": true,
                "restartCount": 0,
                "containerID": format!("vessi://{ctr_id}")
            }]
        });
        self.state
            .lock()
            .await
            .pods
            .insert(format!("{ns}/{new_name}"), candidate);
    }
}

#[async_trait]
impl KubeClient for FakeKube {
    async fn get_pod(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        let key = format!("{namespace}/{name}");
        self.state
            .lock()
            .await
            .pods
            .get(&key)
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("pod {key} not found")))
    }

    async fn list_pods(&self, namespace: Option<&str>) -> Result<Vec<Value>, MigratorError> {
        let st = self.state.lock().await;
        Ok(st
            .pods
            .values()
            .filter(|p| {
                namespace.is_none_or(|ns| {
                    p.pointer("/metadata/namespace").and_then(Value::as_str) == Some(ns)
                })
            })
            .cloned()
            .collect())
    }

    async fn get_node(&self, name: &str) -> Result<Value, MigratorError> {
        self.nodes
            .get(name)
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("node {name} not found")))
    }

    async fn list_nodes(&self) -> Result<Vec<Value>, MigratorError> {
        Ok(self.nodes.values().cloned().collect())
    }

    async fn create_pod(&self, namespace: &str, pod: &Value) -> Result<Value, MigratorError> {
        let name = pod["metadata"]["name"].as_str().unwrap_or_default();
        self.state
            .lock()
            .await
            .pods
            .insert(format!("{namespace}/{name}"), pod.clone());
        Ok(pod.clone())
    }

    async fn delete_pod(&self, namespace: &str, name: &str) -> Result<(), MigratorError> {
        self.state
            .lock()
            .await
            .pods
            .remove(&format!("{namespace}/{name}"));
        Ok(())
    }

    async fn delete_pod_nowait(&self, namespace: &str, name: &str) -> Result<(), MigratorError> {
        let key = format!("{namespace}/{name}");
        let rs_key = {
            let mut st = self.state.lock().await;
            let Some(pod) = st.pods.get_mut(&key) else {
                return Ok(());
            };
            pod["metadata"]["deletionTimestamp"] =
                Value::String(Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true));
            pod.pointer("/metadata/ownerReferences/0/name")
                .and_then(Value::as_str)
                .map(|rs| format!("{namespace}/{rs}"))
        };

        // First delete attempt while source vessid is FrozenForMove MUST fail (fencing proof).
        self.try_reap_terminating_pods().await;
        if let Some(rk) = rs_key {
            self.simulate_rs_replacement(&rk, "web-rs-new").await;
        }
        Ok(())
    }

    async fn get_replicaset(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        let key = format!("{namespace}/{name}");
        self.state
            .lock()
            .await
            .replicasets
            .get(&key)
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("rs {key} not found")))
    }

    async fn get_optional_object(
        &self,
        resource: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<Value>, MigratorError> {
        if resource == "pod" {
            self.try_reap_terminating_pods().await;
            return Ok(self
                .state
                .lock()
                .await
                .pods
                .get(&format!("{namespace}/{name}"))
                .cloned());
        }
        let key = Self::obj_key(resource, namespace, name);
        Ok(self.state.lock().await.objects.get(&key).cloned())
    }

    async fn list_objects(
        &self,
        resource: &str,
        namespace: Option<&str>,
    ) -> Result<Vec<Value>, MigratorError> {
        let prefix = match namespace {
            Some(ns) => format!("{resource}/{ns}/"),
            None => format!("{resource}/"),
        };
        Ok(self
            .state
            .lock()
            .await
            .objects
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(_, v)| v.clone())
            .collect())
    }

    async fn create_object(&self, namespace: &str, obj: &Value) -> Result<Value, MigratorError> {
        let kind = obj["kind"].as_str().unwrap_or_default();
        let resource = match kind {
            "Lease" => "lease",
            "VessiMigration" => CRD_RESOURCE,
            other => return Err(MigratorError::Kube(format!("unknown kind {other}"))),
        };
        let name = obj["metadata"]["name"].as_str().unwrap_or_default();
        let key = Self::obj_key(resource, namespace, name);
        let mut st = self.state.lock().await;
        if st.objects.contains_key(&key) {
            return Err(MigratorError::Kube(format!("{key} already exists")));
        }
        let mut saved = obj.clone();
        saved["metadata"]["resourceVersion"] = Value::String(Self::next_rv(&mut st));
        st.objects.insert(key, saved.clone());
        Ok(saved)
    }

    async fn replace_object(&self, namespace: &str, obj: &Value) -> Result<Value, MigratorError> {
        let kind = obj["kind"].as_str().unwrap_or_default();
        let resource = match kind {
            "Lease" => "lease",
            "VessiMigration" => CRD_RESOURCE,
            other => return Err(MigratorError::Kube(format!("unknown kind {other}"))),
        };
        let name = obj["metadata"]["name"].as_str().unwrap_or_default();
        let incoming_rv = obj
            .pointer("/metadata/resourceVersion")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let key = Self::obj_key(resource, namespace, name);
        let mut st = self.state.lock().await;
        let existing_rv = st
            .objects
            .get(&key)
            .and_then(|v| v.pointer("/metadata/resourceVersion"))
            .and_then(Value::as_str)
            .ok_or_else(|| MigratorError::Kube(format!("{key} not found")))?;
        if existing_rv != incoming_rv {
            return Err(MigratorError::Kube(format!(
                "resourceVersion conflict on {key}: got {incoming_rv}, current {existing_rv}"
            )));
        }
        let mut saved = obj.clone();
        saved["metadata"]["resourceVersion"] = Value::String(Self::next_rv(&mut st));
        st.objects.insert(key, saved.clone());
        Ok(saved)
    }
}

fn make_node(name: &str, worker: &str, ep: &str, mem_alloc: &str, taints: Value) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": name,
            "labels": {
                LABEL_RUNTIME: "true",
                LABEL_VIRTAX_WORKER: worker,
            },
            "annotations": {
                ANNOTATION_OWNERSHIP_ENDPOINT: ep,
            }
        },
        "spec": { "taints": taints },
        "status": {
            "conditions": [{ "type": "Ready", "status": "True" }],
            "addresses": [{ "type": "InternalIP", "address": "127.0.0.1" }],
            "allocatable": { "cpu": "2", "memory": mem_alloc }
        }
    })
}

async fn setup_deployment_fixture(
    node_b_mem: &str,
    node_b_taints: Value,
    owner_kind: &str,
    pod_mem_req: Option<&str>,
) -> (
    tempfile::TempDir,
    tempfile::TempDir,
    FakeVirtaxBackend,
    Arc<StateStore>,
    Arc<StateStore>,
    VessiService,
    VessiService,
    Arc<FakeKube>,
    Arc<LocalOwnershipClient>,
    Arc<Mutex<AdoptionRegistry>>,
) {
    let fake = FakeVirtaxBackend::new();
    let backend: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());
    let dir_a = tempfile::tempdir().expect("dir a");
    let dir_b = tempfile::tempdir().expect("dir b");
    let store_a = Arc::new(StateStore::new(dir_a.path()));
    let store_b = Arc::new(StateStore::new(dir_b.path()));

    let svc_a = VessiService::new(
        backend.clone(),
        store_a.clone(),
        store_a.load().expect("load a"),
        "node-a",
        "vessi-test-net",
    )
    .with_virtax_worker(Some("fake-worker-1".to_string()));
    let svc_b = VessiService::new(
        backend,
        store_b.clone(),
        store_b.load().expect("load b"),
        "node-b",
        "vessi-test-net",
    )
    .with_virtax_worker(Some("fake-worker-2".to_string()));

    svc_a
        .pull_image(Request::new(PullImageRequest {
            image: Some(ImageSpec {
                image: TEST_IMAGE.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .expect("pull");

    let sbx_a = svc_a
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(PodSandboxConfig {
                metadata: Some(PodSandboxMetadata {
                    name: "web-rs-old".to_string(),
                    namespace: "default".to_string(),
                    uid: "uid-web-rs-old".to_string(),
                    attempt: 0,
                }),
                log_directory: dir_a.path().display().to_string(),
                ..Default::default()
            }),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("sbx_a")
        .into_inner()
        .pod_sandbox_id;
    let ctr_a = svc_a
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_a.clone(),
            config: Some(ContainerConfig {
                metadata: Some(ContainerMetadata {
                    name: "app".to_string(),
                    attempt: 0,
                }),
                image: Some(ImageSpec {
                    image: TEST_IMAGE.to_string(),
                    ..Default::default()
                }),
                log_path: "app.log".to_string(),
                ..Default::default()
            }),
            sandbox_config: None,
        }))
        .await
        .expect("ctr_a")
        .into_inner()
        .container_id;
    svc_a
        .start_container(Request::new(StartContainerRequest {
            container_id: ctr_a.clone(),
        }))
        .await
        .expect("start_a");
    let ip_a = svc_a
        .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
            pod_sandbox_id: sbx_a,
            verbose: false,
        }))
        .await
        .expect("status_a")
        .into_inner()
        .status
        .and_then(|s| s.network)
        .map(|n| n.ip)
        .unwrap_or_default();

    let mut ctr_spec = json!({
        "name": "app",
        "image": TEST_IMAGE,
    });
    if let Some(mem) = pod_mem_req {
        ctr_spec["resources"] = json!({ "requests": { "memory": mem } });
    }

    let pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "web-rs-old",
            "namespace": "default",
            "labels": { "app": "web" },
            "ownerReferences": [{
                "apiVersion": "apps/v1",
                "kind": owner_kind,
                "name": "web-rs",
                "uid": "rs-uid-123",
                "controller": true
            }]
        },
        "spec": {
            "runtimeClassName": "vessi",
            "nodeName": "node-a",
            "automountServiceAccountToken": false,
            "containers": [ctr_spec]
        },
        "status": {
            "phase": "Running",
            "podIP": ip_a,
            "conditions": [{ "type": "Ready", "status": "True" }],
            "containerStatuses": [{
                "name": "app",
                "ready": true,
                "containerID": format!("vessi://{ctr_a}")
            }]
        }
    });

    let rs = json!({
        "apiVersion": "apps/v1",
        "kind": "ReplicaSet",
        "metadata": {
            "name": "web-rs",
            "namespace": "default",
            "uid": "rs-uid-123"
        },
        "spec": {
            "replicas": 1,
            "selector": { "matchLabels": { "app": "web" } },
            "template": {
                "metadata": { "labels": { "app": "web" } },
                "spec": {
                    "runtimeClassName": "vessi",
                    "automountServiceAccountToken": false,
                    "containers": [ctr_spec]
                }
            }
        }
    });

    let registry = Arc::new(Mutex::new(AdoptionRegistry::new()));
    let kube = Arc::new(FakeKube {
        state: Arc::new(Mutex::new(FakeKubeState {
            pods: BTreeMap::from([("default/web-rs-old".to_string(), pod)]),
            replicasets: BTreeMap::from([("default/web-rs".to_string(), rs)]),
            objects: BTreeMap::new(),
            rv: 0,
            rs_replaced: false,
        })),
        nodes: BTreeMap::from([
            (
                "node-a".to_string(),
                make_node("node-a", "fake-worker-1", "http://node-a", "8Gi", json!([])),
            ),
            (
                "node-b".to_string(),
                make_node(
                    "node-b",
                    "fake-worker-2",
                    "http://node-b",
                    node_b_mem,
                    node_b_taints,
                ),
            ),
        ]),
        node_services: HashMap::from([
            ("node-a".to_string(), svc_a.clone()),
            ("node-b".to_string(), svc_b.clone()),
        ]),
        log_dirs: HashMap::from([
            ("node-a".to_string(), dir_a.path().display().to_string()),
            ("node-b".to_string(), dir_b.path().display().to_string()),
        ]),
        registry: registry.clone(),
    });

    let ownership = Arc::new(LocalOwnershipClient {
        endpoints: HashMap::from([
            ("http://node-a".to_string(), svc_a.clone()),
            ("http://node-b".to_string(), svc_b.clone()),
        ]),
    });

    (
        dir_a, dir_b, fake, store_a, store_b, svc_a, svc_b, kube, ownership, registry,
    )
}

#[tokio::test]
async fn test_deployment_replicaset_pod_migration_end_to_end() {
    let (_da, _db, fake, _sa, store_b, svc_a, _sb, kube, own, reg_slot) =
        setup_deployment_fixture("8Gi", json!([]), "ReplicaSet", None).await;
    fake.clear_call_history().await;

    let registry = reg_slot.lock().await.clone();
    let kube_dyn: Arc<dyn KubeClient> = kube.clone();
    let own_dyn: Arc<dyn OwnershipClient> = own.clone();
    let backend_dyn: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());

    let cr = build_vessimigration_object(
        "default",
        "mig-web-1",
        &VessiMigrationSpec {
            pod_name: "web-rs-old".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime_ms: Some(100),
            delete_source: true,
        },
    )
    .expect("build cr");
    kube_dyn
        .create_object("default", &cr)
        .await
        .expect("create cr");

    let ctrl = MigrationController {
        kube: kube_dyn.clone(),
        ownership: own_dyn,
        backend: backend_dyn,
        registry,
        lease: LeaseManager::new("default", "vessi-leader", "ctrl-1", Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: None,
        },
    };

    for _ in 0..8 {
        ctrl.reconcile_once().await.expect("reconcile");
        let cur = VessiMigration::from_value(
            kube_dyn
                .get_optional_object(CRD_RESOURCE, "default", "mig-web-1")
                .await
                .expect("get cr")
                .expect("cr exists"),
        )
        .expect("parse cr");
        if cur.status.phase == MigrationPhase::Succeeded {
            break;
        }
    }

    let final_cr = VessiMigration::from_value(
        kube_dyn
            .get_optional_object(CRD_RESOURCE, "default", "mig-web-1")
            .await
            .expect("get cr")
            .expect("cr exists"),
    )
    .expect("parse cr");
    assert_eq!(final_cr.status.phase, MigrationPhase::Succeeded);
    assert_eq!(final_cr.status.dest_pod.as_deref(), Some("web-rs-new"));
    assert_eq!(final_cr.status.source_ip, final_cr.status.dest_ip);
    assert_eq!(final_cr.status.new_epoch, Some(2));

    let mid = final_cr.status.machine_id.expect("mid");
    let m = fake.get_machine(&mid).await.expect("machine");
    assert_eq!(m.phase, MachinePhase::Running);
    assert_eq!(m.on_worker.as_deref(), Some("fake-worker-2"));
    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());

    // Old Pod A was deleted locally; new Pod B has authentic ReplicaSet ownerReference and unchanged labels.
    assert!(
        !kube
            .state
            .lock()
            .await
            .pods
            .contains_key("default/web-rs-old")
    );
    let new_pod = kube.state.lock().await.pods["default/web-rs-new"].clone();
    assert_eq!(
        new_pod
            .pointer("/metadata/ownerReferences/0/kind")
            .and_then(Value::as_str),
        Some("ReplicaSet")
    );
    assert_eq!(
        new_pod
            .pointer("/metadata/ownerReferences/0/uid")
            .and_then(Value::as_str),
        Some("rs-uid-123")
    );
    assert_eq!(
        new_pod
            .pointer("/metadata/labels/app")
            .and_then(Value::as_str),
        Some("web")
    );
    assert_eq!(
        kube.state.lock().await.replicasets["default/web-rs"]["spec"]["replicas"],
        json!(1)
    );

    let dst_cid = final_cr.status.dest_container_id.expect("dst_cid");
    assert_eq!(
        store_b.load().expect("store b").containers[&dst_cid].ownership,
        OwnershipState::Owned { epoch: 2 }
    );
    // Double-check source StopContainer on an already-removed relinquished pod is a no-op.
    assert_eq!(
        svc_a
            .stop_container(Request::new(StopContainerRequest {
                container_id: final_cr.status.source_container_id.expect("src_cid"),
                timeout: 0,
            }))
            .await
            .expect("idempotent stop")
            .into_inner(),
        StopContainerResponse {}
    );
}

#[test]
fn test_webhook_atomic_single_claim_allows_concurrent_scale_up_to_cold_boot() {
    let reg = AdoptionRegistry::new();
    reg.upsert_ticket(AdoptionTicket {
        migration_key: "default/mig-1".to_string(),
        namespace: "default".to_string(),
        replicaset_uid: "rs-uid-1".to_string(),
        image: TEST_IMAGE.to_string(),
        machine_id: "mch_1".to_string(),
        token: "tok-1".to_string(),
        expected_epoch: 2,
        dest_node: "node-b".to_string(),
        migrated_from: "default/web-old".to_string(),
        claimed: false,
        claimed_by_pod: None,
    });

    let make_review = |uid: &str, name: &str| {
        json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "request": {
                "uid": uid,
                "operation": "CREATE",
                "namespace": "default",
                "object": {
                    "metadata": {
                        "name": name,
                        "namespace": "default",
                        "ownerReferences": [{ "kind": "ReplicaSet", "name": "web-rs", "uid": "rs-uid-1", "controller": true }]
                    },
                    "spec": {
                        "runtimeClassName": "vessi",
                        "containers": [{ "name": "app", "image": TEST_IMAGE }]
                    }
                }
            }
        })
    };

    let r1 = reg.mutate_admission_review(make_review("u1", "web-rep-1"));
    assert_eq!(r1["response"]["allowed"], json!(true));
    assert_eq!(r1["response"]["patchType"], json!("JSONPatch"));
    assert!(r1["response"]["patch"].as_str().is_some());

    let r2 = reg.mutate_admission_review(make_review("u2", "web-scale-2"));
    assert_eq!(r2["response"]["allowed"], json!(true));
    assert!(r2.pointer("/response/patch").is_none());
}

#[tokio::test]
async fn test_controller_crash_recovery_from_vessimigration_status() {
    let (_da, _db, fake, _sa, _sb, _svc_a, _svc_b, kube, own, reg_slot) =
        setup_deployment_fixture("8Gi", json!([]), "ReplicaSet", None).await;

    let reg1 = AdoptionRegistry::new();
    let reg2 = AdoptionRegistry::new();
    *reg_slot.lock().await = reg2.clone();

    let kube_dyn: Arc<dyn KubeClient> = kube.clone();
    let own_dyn: Arc<dyn OwnershipClient> = own.clone();
    let backend_dyn: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());

    let cr = build_vessimigration_object(
        "default",
        "mig-crash",
        &VessiMigrationSpec {
            pod_name: "web-rs-old".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime_ms: Some(100),
            delete_source: true,
        },
    )
    .expect("build cr");
    kube_dyn
        .create_object("default", &cr)
        .await
        .expect("create cr");

    // Controller 1 advances Pending -> Frozen -> Moved, then crashes before triggering replacement.
    let ctrl1 = MigrationController {
        kube: kube_dyn.clone(),
        ownership: own_dyn.clone(),
        backend: backend_dyn.clone(),
        registry: reg1,
        lease: LeaseManager::new("default", "vessi-leader", "ctrl-1", Duration::from_secs(1)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: None,
        },
    };
    ctrl1.reconcile_once().await.expect("ctrl1 pass 1");
    ctrl1.reconcile_once().await.expect("ctrl1 pass 2");
    let mid_cr = VessiMigration::from_value(
        kube_dyn
            .get_optional_object(CRD_RESOURCE, "default", "mig-crash")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(mid_cr.status.phase, MigrationPhase::Moved);

    // Wait for ctrl-1's 1s lease to expire, then ctrl-2 takes over with an empty AdoptionRegistry.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let ctrl2 = MigrationController {
        kube: kube_dyn.clone(),
        ownership: own_dyn,
        backend: backend_dyn,
        registry: reg2,
        lease: LeaseManager::new("default", "vessi-leader", "ctrl-2", Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: None,
        },
    };
    for _ in 0..8 {
        ctrl2.reconcile_once().await.expect("ctrl2 reconcile");
        let cur = VessiMigration::from_value(
            kube_dyn
                .get_optional_object(CRD_RESOURCE, "default", "mig-crash")
                .await
                .expect("get")
                .expect("exists"),
        )
        .expect("parse");
        if cur.status.phase == MigrationPhase::Succeeded {
            return;
        }
    }
    panic!("controller 2 failed to recover and complete migration");
}

#[tokio::test]
async fn test_single_writer_lease_blocks_second_controller_until_expiry() {
    let (_da, _db, _fake, _sa, _sb, _svc_a, _svc_b, kube, _own, _reg) =
        setup_deployment_fixture("8Gi", json!([]), "ReplicaSet", None).await;
    let kube_dyn: Arc<dyn KubeClient> = kube;

    let l1 = LeaseManager::new(
        "default",
        "vessi-leader",
        "holder-a",
        Duration::from_secs(1),
    );
    let l2 = LeaseManager::new(
        "default",
        "vessi-leader",
        "holder-b",
        Duration::from_secs(1),
    );

    assert!(
        l1.try_acquire_or_renew(&kube_dyn)
            .await
            .expect("l1 acquire")
    );
    assert!(
        !l2.try_acquire_or_renew(&kube_dyn)
            .await
            .expect("l2 blocked")
    );

    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        l2.try_acquire_or_renew(&kube_dyn)
            .await
            .expect("l2 takeover")
    );
}

#[tokio::test]
async fn test_preflight_rejects_statefulset_untolerated_taint_and_insufficient_capacity() {
    // 1. StatefulSet owner rejected before freeze.
    let (_da, _db, fake1, store_a1, _sb1, _sa1, _sb_s1, kube1, own1, reg1) =
        setup_deployment_fixture("8Gi", json!([]), "StatefulSet", None).await;
    let c1 = MigrationController {
        kube: kube1.clone(),
        ownership: own1,
        backend: Arc::new(fake1),
        registry: reg1.lock().await.clone(),
        lease: LeaseManager::new("default", "l", "h", Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: None,
        },
    };
    let cr = build_vessimigration_object(
        "default",
        "mig-sts",
        &VessiMigrationSpec {
            pod_name: "web-rs-old".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime_ms: None,
            delete_source: true,
        },
    )
    .expect("cr");
    kube1.create_object("default", &cr).await.expect("create");
    c1.reconcile_once().await.expect("reconcile");
    let m1 = VessiMigration::from_value(
        kube1
            .get_optional_object(CRD_RESOURCE, "default", "mig-sts")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(m1.status.phase, MigrationPhase::Failed);
    assert!(
        store_a1
            .load()
            .expect("sa1")
            .containers
            .values()
            .all(|c| matches!(c.ownership, OwnershipState::Owned { epoch: 1 }))
    );

    // 2. Untolerated NoSchedule taint rejected.
    let (_da2, _db2, fake2, _sa2, _sb2, _svca2, _svcb2, kube2, own2, reg2) =
        setup_deployment_fixture(
            "8Gi",
            json!([{ "key": "dedicated", "value": "gpu", "effect": "NoSchedule" }]),
            "ReplicaSet",
            None,
        )
        .await;
    let c2 = MigrationController {
        kube: kube2.clone(),
        ownership: own2,
        backend: Arc::new(fake2),
        registry: reg2.lock().await.clone(),
        lease: LeaseManager::new("default", "l", "h", Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: None,
        },
    };
    kube2.create_object("default", &cr).await.expect("create");
    c2.reconcile_once().await.expect("reconcile");
    let m2 = VessiMigration::from_value(
        kube2
            .get_optional_object(CRD_RESOURCE, "default", "mig-sts")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(m2.status.phase, MigrationPhase::Failed);
    assert_eq!(m2.status.reason.as_deref(), Some("NoDestinationNode"));

    // 3. Insufficient allocatable memory rejected.
    let (_da3, _db3, fake3, _sa3, _sb3, _svca3, _svcb3, kube3, own3, reg3) =
        setup_deployment_fixture("512Mi", json!([]), "ReplicaSet", Some("1Gi")).await;
    let c3 = MigrationController {
        kube: kube3.clone(),
        ownership: own3,
        backend: Arc::new(fake3),
        registry: reg3.lock().await.clone(),
        lease: LeaseManager::new("default", "l", "h", Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: None,
        },
    };
    kube3.create_object("default", &cr).await.expect("create");
    c3.reconcile_once().await.expect("reconcile");
    let m3 = VessiMigration::from_value(
        kube3
            .get_optional_object(CRD_RESOURCE, "default", "mig-sts")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(m3.status.phase, MigrationPhase::Failed);
    assert_eq!(m3.status.reason.as_deref(), Some("NoDestinationNode"));
}

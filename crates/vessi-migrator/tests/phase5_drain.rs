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
use vessi_core::LIVE_MIGRATE_ANNOTATION;
use vessi_core::state::{OwnershipState, StateStore};
use vessi_cri::ownership::v1::vessi_ownership_service_server::VessiOwnershipService;
use vessi_cri::ownership::v1::*;
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;
use vessi_daemon::service::VessiService;
use vessi_migrator::controller::{ControllerConfig, MigrationController};
use vessi_migrator::crd::{
    ANNOTATION_EVICT_ON_FAILURE, CRD_RESOURCE, MigrationPhase, VessiMigration,
};
use vessi_migrator::error::MigratorError;
use vessi_migrator::kube::KubeClient;
use vessi_migrator::lease::LeaseManager;
use vessi_migrator::ownership_client::OwnershipClient;
use vessi_migrator::planner::{ANNOTATION_OWNERSHIP_ENDPOINT, LABEL_RUNTIME, LABEL_VIRTAX_WORKER};
use vessi_migrator::webhook::{AdoptionRegistry, validate_eviction_review};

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

struct DrainKubeState {
    pods: BTreeMap<String, Value>,
    nodes: BTreeMap<String, Value>,
    replicasets: BTreeMap<String, Value>,
    objects: BTreeMap<String, Value>,
    rv: u64,
    rs_replaced: bool,
}

struct DrainKube {
    state: Arc<Mutex<DrainKubeState>>,
    node_services: HashMap<String, VessiService>,
    log_dirs: HashMap<String, String>,
    registry: AdoptionRegistry,
}

impl DrainKube {
    fn next_rv(st: &mut DrainKubeState) -> String {
        st.rv += 1;
        st.rv.to_string()
    }

    fn obj_key(resource: &str, ns: &str, name: &str) -> String {
        format!("{resource}/{ns}/{name}")
    }

    async fn adopt_via_kubelet(&self, pod_name: &str, ns: &str, mut pod: Value) -> Value {
        let target_node = pod
            .pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/0/values/0")
            .and_then(Value::as_str)
            .expect("nodeAffinity host pin")
            .to_string();
        let svc = &self.node_services[&target_node];
        let log_dir = self.log_dirs[&target_node].clone();
        let annos: HashMap<String, String> = pod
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
                        name: pod_name.to_string(),
                        namespace: ns.to_string(),
                        uid: format!("uid-{pod_name}"),
                        attempt: 0,
                    }),
                    log_directory: log_dir,
                    annotations: annos,
                    ..Default::default()
                }),
                runtime_handler: "vessi".to_string(),
            }))
            .await
            .expect("run_pod_sandbox")
            .into_inner()
            .pod_sandbox_id;

        let image = pod["spec"]["containers"][0]["image"]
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
                    log_path: format!("{pod_name}.log"),
                    ..Default::default()
                }),
                sandbox_config: None,
            }))
            .await
            .expect("create_container")
            .into_inner()
            .container_id;

        svc.start_container(Request::new(StartContainerRequest {
            container_id: ctr_id.clone(),
        }))
        .await
        .expect("start_container");

        let ip = svc
            .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
                pod_sandbox_id: sbx_id,
                verbose: false,
            }))
            .await
            .expect("status")
            .into_inner()
            .status
            .and_then(|s| s.network)
            .map(|n| n.ip)
            .unwrap_or_default();

        pod["spec"]["nodeName"] = Value::String(target_node);
        pod["status"] = json!({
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
        pod
    }

    async fn try_reap_terminating(&self) {
        let candidates: Vec<(String, String, String)> = {
            let st = self.state.lock().await;
            st.pods
                .iter()
                .filter_map(|(k, p)| {
                    p.pointer("/metadata/deletionTimestamp")?;
                    let node = p.pointer("/spec/nodeName").and_then(Value::as_str)?;
                    let cid = p
                        .pointer("/status/containerStatuses/0/containerID")
                        .and_then(Value::as_str)?
                        .strip_prefix("vessi://")?;
                    Some((k.clone(), node.to_string(), cid.to_string()))
                })
                .collect()
        };
        for (key, node, cid) in candidates {
            let svc = &self.node_services[&node];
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
                "uid": format!("uid-{new_name}"),
                "labels": rs["spec"]["template"]["metadata"]["labels"].clone(),
                "ownerReferences": [{
                    "apiVersion": "apps/v1",
                    "kind": "ReplicaSet",
                    "name": rs_name,
                    "uid": rs_uid,
                    "controller": true
                }]
            },
            "spec": rs["spec"]["template"]["spec"].clone(),
        });
        let review = json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "request": {
                "uid": "adm-rs",
                "operation": "CREATE",
                "namespace": ns,
                "object": candidate,
            }
        });
        let resp = self.registry.mutate_admission_review(review);
        if let Some(patch_b64) = resp.pointer("/response/patch").and_then(Value::as_str) {
            let raw = BASE64.decode(patch_b64).expect("b64");
            let ops: Vec<Value> = serde_json::from_slice(&raw).expect("patch json");
            for op in ops {
                match op["path"].as_str() {
                    Some("/metadata/annotations") => {
                        candidate["metadata"]["annotations"] = op["value"].clone();
                    }
                    Some("/spec/affinity") => {
                        candidate["spec"]["affinity"] = op["value"].clone();
                    }
                    _ => {}
                }
            }
        }
        let running = self.adopt_via_kubelet(new_name, ns, candidate).await;
        self.state
            .lock()
            .await
            .pods
            .insert(format!("{ns}/{new_name}"), running);
    }
}

#[async_trait]
impl KubeClient for DrainKube {
    async fn get_pod(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        self.state
            .lock()
            .await
            .pods
            .get(&format!("{namespace}/{name}"))
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("pod {namespace}/{name} not found")))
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
        self.state
            .lock()
            .await
            .nodes
            .get(name)
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("node {name} not found")))
    }

    async fn list_nodes(&self) -> Result<Vec<Value>, MigratorError> {
        Ok(self.state.lock().await.nodes.values().cloned().collect())
    }

    async fn create_pod(&self, namespace: &str, pod: &Value) -> Result<Value, MigratorError> {
        let name = pod["metadata"]["name"].as_str().unwrap_or_default();
        let running = self.adopt_via_kubelet(name, namespace, pod.clone()).await;
        self.state
            .lock()
            .await
            .pods
            .insert(format!("{namespace}/{name}"), running.clone());
        Ok(running)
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
        self.try_reap_terminating().await;
        if let Some(rk) = rs_key {
            self.simulate_rs_replacement(&rk, "web-rs-new").await;
        }
        Ok(())
    }

    async fn get_replicaset(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        self.state
            .lock()
            .await
            .replicasets
            .get(&format!("{namespace}/{name}"))
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("rs {namespace}/{name} not found")))
    }

    async fn get_optional_object(
        &self,
        resource: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<Value>, MigratorError> {
        if resource == "pod" {
            self.try_reap_terminating().await;
            return Ok(self
                .state
                .lock()
                .await
                .pods
                .get(&format!("{namespace}/{name}"))
                .cloned());
        }
        Ok(self
            .state
            .lock()
            .await
            .objects
            .get(&Self::obj_key(resource, namespace, name))
            .cloned())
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
        let key = Self::obj_key(resource, namespace, name);
        let mut st = self.state.lock().await;
        let mut saved = obj.clone();
        saved["metadata"]["resourceVersion"] = Value::String(Self::next_rv(&mut st));
        st.objects.insert(key, saved.clone());
        Ok(saved)
    }
}

fn make_node(name: &str, worker: &str, ep: &str, unschedulable: bool) -> Value {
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
        "spec": { "unschedulable": unschedulable },
        "status": {
            "conditions": [{ "type": "Ready", "status": "True" }],
            "addresses": [{ "type": "InternalIP", "address": "127.0.0.1" }],
            "allocatable": { "cpu": "2", "memory": "8Gi" }
        }
    })
}

async fn start_pod_on_svc(svc: &VessiService, dir: &str, name: &str) -> (String, String) {
    let _ = svc
        .pull_image(Request::new(PullImageRequest {
            image: Some(ImageSpec {
                image: TEST_IMAGE.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await;
    let sbx = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(PodSandboxConfig {
                metadata: Some(PodSandboxMetadata {
                    name: name.to_string(),
                    namespace: "default".to_string(),
                    uid: format!("uid-{name}"),
                    attempt: 0,
                }),
                log_directory: dir.to_string(),
                ..Default::default()
            }),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("sbx")
        .into_inner()
        .pod_sandbox_id;
    let ctr = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx.clone(),
            config: Some(ContainerConfig {
                metadata: Some(ContainerMetadata {
                    name: "app".to_string(),
                    attempt: 0,
                }),
                image: Some(ImageSpec {
                    image: TEST_IMAGE.to_string(),
                    ..Default::default()
                }),
                log_path: format!("{name}.log"),
                ..Default::default()
            }),
            sandbox_config: None,
        }))
        .await
        .expect("ctr")
        .into_inner()
        .container_id;
    svc.start_container(Request::new(StartContainerRequest {
        container_id: ctr.clone(),
    }))
    .await
    .expect("start");
    let ip = svc
        .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
            pod_sandbox_id: sbx,
            verbose: false,
        }))
        .await
        .expect("status")
        .into_inner()
        .status
        .and_then(|s| s.network)
        .map(|n| n.ip)
        .unwrap_or_default();
    (ctr, ip)
}

fn eviction_review(ns: &str, name: &str) -> Value {
    json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "request": {
            "uid": format!("ev-{name}"),
            "operation": "CREATE",
            "namespace": ns,
            "name": name,
            "subResource": "eviction",
            "object": {
                "apiVersion": "policy/v1",
                "kind": "Eviction",
                "metadata": { "name": name, "namespace": ns }
            }
        }
    })
}

async fn setup_drain_cluster(
    cordon_node_a: bool,
) -> (
    tempfile::TempDir,
    tempfile::TempDir,
    FakeVirtaxBackend,
    Arc<StateStore>,
    Arc<StateStore>,
    Arc<DrainKube>,
    MigrationController,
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
        backend.clone(),
        store_b.clone(),
        store_b.load().expect("load b"),
        "node-b",
        "vessi-test-net",
    )
    .with_virtax_worker(Some("fake-worker-2".to_string()));

    let (ctr_solo, ip_solo) =
        start_pod_on_svc(&svc_a, &dir_a.path().display().to_string(), "solo-app").await;
    let (ctr_rs, ip_rs) =
        start_pod_on_svc(&svc_a, &dir_a.path().display().to_string(), "web-rs-old").await;

    let solo_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": "solo-app", "namespace": "default", "uid": "11111111-aaaa-bbbb-cccc-000000000001" },
        "spec": {
            "runtimeClassName": "vessi",
            "nodeName": "node-a",
            "containers": [{ "name": "app", "image": TEST_IMAGE }]
        },
        "status": {
            "phase": "Running",
            "podIP": ip_solo,
            "conditions": [{ "type": "Ready", "status": "True" }],
            "containerStatuses": [{ "name": "app", "ready": true, "containerID": format!("vessi://{ctr_solo}") }]
        }
    });
    let rs_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "web-rs-old",
            "namespace": "default",
            "uid": "22222222-aaaa-bbbb-cccc-000000000002",
            "labels": { "app": "web" },
            "ownerReferences": [{ "apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web-rs", "uid": "rs-uid-1", "controller": true }]
        },
        "spec": {
            "runtimeClassName": "vessi",
            "nodeName": "node-a",
            "containers": [{ "name": "app", "image": TEST_IMAGE }]
        },
        "status": {
            "phase": "Running",
            "podIP": ip_rs,
            "conditions": [{ "type": "Ready", "status": "True" }],
            "containerStatuses": [{ "name": "app", "ready": true, "containerID": format!("vessi://{ctr_rs}") }]
        }
    });
    let rs = json!({
        "apiVersion": "apps/v1",
        "kind": "ReplicaSet",
        "metadata": { "name": "web-rs", "namespace": "default", "uid": "rs-uid-1" },
        "spec": {
            "replicas": 1,
            "selector": { "matchLabels": { "app": "web" } },
            "template": {
                "metadata": { "labels": { "app": "web" } },
                "spec": {
                    "runtimeClassName": "vessi",
                    "automountServiceAccountToken": false,
                    "containers": [{ "name": "app", "image": TEST_IMAGE }]
                }
            }
        }
    });

    let registry = AdoptionRegistry::new();
    let kube = Arc::new(DrainKube {
        state: Arc::new(Mutex::new(DrainKubeState {
            pods: BTreeMap::from([
                ("default/solo-app".to_string(), solo_pod),
                ("default/web-rs-old".to_string(), rs_pod),
            ]),
            nodes: BTreeMap::from([
                (
                    "node-a".to_string(),
                    make_node("node-a", "fake-worker-1", "http://node-a", cordon_node_a),
                ),
                (
                    "node-b".to_string(),
                    make_node("node-b", "fake-worker-2", "http://node-b", false),
                ),
            ]),
            replicasets: BTreeMap::from([("default/web-rs".to_string(), rs)]),
            objects: BTreeMap::new(),
            rv: 0,
            rs_replaced: false,
        })),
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
    let ownership: Arc<dyn OwnershipClient> = Arc::new(LocalOwnershipClient {
        endpoints: HashMap::from([
            ("http://node-a".to_string(), svc_a),
            ("http://node-b".to_string(), svc_b),
        ]),
    });
    let ctrl = MigrationController {
        kube: kube.clone(),
        ownership,
        backend,
        registry,
        lease: LeaseManager::new("default", "vessi-leader", "ctrl-1", Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(50),
            default_max_downtime_ms: Some(100),
        },
    };
    (dir_a, dir_b, fake, store_a, store_b, kube, ctrl)
}

#[tokio::test]
async fn test_cordon_and_eviction_webhook_drain_standalone_and_deployment_pods() {
    let (_da, _db, fake, _sa, store_b, kube, ctrl) = setup_drain_cluster(true).await;
    fake.clear_call_history().await;
    let kube_dyn: Arc<dyn KubeClient> = kube.clone();

    // Before the controller runs, the stateless webhook returns 429 and creates ZERO CRs.
    let r_solo_pre =
        validate_eviction_review(&kube_dyn, eviction_review("default", "solo-app")).await;
    let r_rs_pre =
        validate_eviction_review(&kube_dyn, eviction_review("default", "web-rs-old")).await;
    assert_eq!(r_solo_pre["response"]["allowed"], json!(false));
    assert_eq!(r_solo_pre["response"]["status"]["code"], json!(429));
    assert_eq!(r_rs_pre["response"]["allowed"], json!(false));
    assert_eq!(r_rs_pre["response"]["status"]["code"], json!(429));
    assert!(
        kube_dyn
            .list_objects(CRD_RESOURCE, Some("default"))
            .await
            .expect("list")
            .is_empty()
    );

    // Run controller ticks until both auto-created drain-* CRs succeed.
    for _ in 0..20 {
        ctrl.reconcile_once().await.expect("reconcile");
        // Simulate kubectl drain retrying eviction on solo-app once adopted.
        let solo_ev =
            validate_eviction_review(&kube_dyn, eviction_review("default", "solo-app")).await;
        if solo_ev["response"]["allowed"] == json!(true)
            && kube
                .state
                .lock()
                .await
                .pods
                .contains_key("default/solo-app")
        {
            kube_dyn
                .delete_pod_nowait("default", "solo-app")
                .await
                .expect("evict solo");
            kube.try_reap_terminating().await;
        }
        let migs: Vec<VessiMigration> = kube_dyn
            .list_objects(CRD_RESOURCE, Some("default"))
            .await
            .expect("list")
            .into_iter()
            .map(|v| VessiMigration::from_value(v).expect("parse"))
            .collect();
        if migs.len() == 2
            && migs
                .iter()
                .all(|m| m.status.phase == MigrationPhase::Succeeded)
        {
            break;
        }
    }

    let migs: Vec<VessiMigration> = kube_dyn
        .list_objects(CRD_RESOURCE, Some("default"))
        .await
        .expect("list")
        .into_iter()
        .map(|v| VessiMigration::from_value(v).expect("parse"))
        .collect();
    assert_eq!(migs.len(), 2);
    assert!(migs.iter().all(|m| m.name.starts_with("drain-")));
    assert!(
        migs.iter()
            .all(|m| m.status.phase == MigrationPhase::Succeeded)
    );

    // Zero pods remain on node-a; both adopted pods run on node-b at epoch 2.
    let pods = kube.state.lock().await.pods.clone();
    assert_eq!(pods.len(), 2);
    assert!(
        pods.values()
            .all(|p| p["spec"]["nodeName"] == json!("node-b"))
    );
    assert!(
        store_b
            .load()
            .expect("store b")
            .containers
            .values()
            .all(|c| c.ownership == OwnershipState::Owned { epoch: 2 })
    );
    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());
    for m in &migs {
        let mid = m.status.machine_id.as_deref().expect("mid");
        let vm = fake.get_machine(mid).await.expect("vm");
        assert_eq!(vm.phase, MachinePhase::Running);
        assert_eq!(vm.on_worker.as_deref(), Some("fake-worker-2"));
    }
}

#[tokio::test]
async fn test_uncordon_cancels_pending_drain_migration() {
    let (_da, _db, _fake, _sa, _sb, kube, ctrl) = setup_drain_cluster(true).await;
    let kube_dyn: Arc<dyn KubeClient> = kube.clone();

    // First tick creates both drain-* CRs and freezes/advances only the first (serialized per source node).
    ctrl.reconcile_once().await.expect("tick 1");
    let migs_after_1: Vec<VessiMigration> = kube_dyn
        .list_objects(CRD_RESOURCE, Some("default"))
        .await
        .expect("list")
        .into_iter()
        .map(|v| VessiMigration::from_value(v).expect("parse"))
        .collect();
    assert_eq!(migs_after_1.len(), 2);
    assert_eq!(
        migs_after_1
            .iter()
            .filter(|m| m.status.phase == MigrationPhase::Pending)
            .count(),
        1
    );

    // Uncordon node-a; next tick must cancel the still-Pending drain CR.
    kube.state
        .lock()
        .await
        .nodes
        .get_mut("node-a")
        .expect("node-a")["spec"]["unschedulable"] = json!(false);
    ctrl.reconcile_once().await.expect("tick 2");

    let migs_after_2: Vec<VessiMigration> = kube_dyn
        .list_objects(CRD_RESOURCE, Some("default"))
        .await
        .expect("list")
        .into_iter()
        .map(|v| VessiMigration::from_value(v).expect("parse"))
        .collect();
    assert!(
        migs_after_2
            .iter()
            .any(|m| m.status.phase == MigrationPhase::Failed
                && m.status.reason.as_deref() == Some("DrainCancelled"))
    );
}

#[tokio::test]
async fn test_eviction_webhook_opt_out_non_vessi_and_failed_migration_policy() {
    let (_da, _db, _fake, _sa, _sb, kube, _ctrl) = setup_drain_cluster(true).await;
    let kube_dyn: Arc<dyn KubeClient> = kube.clone();

    // Non-vessi pod allowed.
    kube.state.lock().await.pods.insert(
        "default/runc-pod".to_string(),
        json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": { "name": "runc-pod", "namespace": "default" },
            "spec": { "runtimeClassName": "runc", "nodeName": "node-a", "containers": [{ "name": "app", "image": TEST_IMAGE }] },
            "status": { "phase": "Running" }
        }),
    );
    assert_eq!(
        validate_eviction_review(&kube_dyn, eviction_review("default", "runc-pod")).await["response"]
            ["allowed"],
        json!(true)
    );

    // Opt-out live-migrate=false allowed.
    kube.state.lock().await.pods.insert(
        "default/optout-pod".to_string(),
        json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {
                "name": "optout-pod", "namespace": "default",
                "annotations": { LIVE_MIGRATE_ANNOTATION: "false" }
            },
            "spec": { "runtimeClassName": "vessi", "nodeName": "node-a", "containers": [{ "name": "app", "image": TEST_IMAGE }] },
            "status": { "phase": "Running" }
        }),
    );
    assert_eq!(
        validate_eviction_review(&kube_dyn, eviction_review("default", "optout-pod")).await["response"]
            ["allowed"],
        json!(true)
    );

    // Failed VessiMigration denies with 403 unless evict-on-migration-failure=true.
    kube_dyn
        .create_object(
            "default",
            &json!({
                "apiVersion": "vessi.dev/v1alpha1",
                "kind": "VessiMigration",
                "metadata": { "name": "mig-fail", "namespace": "default" },
                "spec": { "podName": "solo-app", "deleteSource": false },
                "status": { "phase": "Failed", "reason": "MoveFailed", "message": "dirty rate" }
            }),
        )
        .await
        .expect("create failed cr");
    let deny = validate_eviction_review(&kube_dyn, eviction_review("default", "solo-app")).await;
    assert_eq!(deny["response"]["allowed"], json!(false));
    assert_eq!(deny["response"]["status"]["code"], json!(403));

    kube.state
        .lock()
        .await
        .pods
        .get_mut("default/solo-app")
        .expect("solo")["metadata"]["annotations"] = json!({
        ANNOTATION_EVICT_ON_FAILURE: "true"
    });
    let allow = validate_eviction_review(&kube_dyn, eviction_review("default", "solo-app")).await;
    assert_eq!(allow["response"]["allowed"], json!(true));
}

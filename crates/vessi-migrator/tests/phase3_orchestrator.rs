use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tonic::Request;
use vessi_backend::fake::FaultConfig;
use vessi_backend::{FakeVirtaxBackend, MachinePhase, VirtaxBackend};
use vessi_core::state::{OwnershipState, StateStore};
use vessi_cri::ownership::v1::vessi_ownership_service_server::VessiOwnershipService;
use vessi_cri::ownership::v1::*;
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;
use vessi_daemon::service::VessiService;
use vessi_migrator::error::MigratorError;
use vessi_migrator::kube::KubeClient;
use vessi_migrator::orchestrator::{MigrationSpec, migrate_pod};
use vessi_migrator::ownership_client::OwnershipClient;
use vessi_migrator::planner::{
    ANNOTATION_OWNERSHIP_ENDPOINT, LABEL_RUNTIME, LABEL_VIRTAX_WORKER, build_destination_pod,
    validate_source_pod,
};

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

struct FakeKubeClient {
    pods: Arc<Mutex<BTreeMap<String, Value>>>,
    nodes: BTreeMap<String, Value>,
    node_services: HashMap<String, VessiService>,
    log_dirs: HashMap<String, String>,
    simulate_dest_hang: bool,
    deleted_pods: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl KubeClient for FakeKubeClient {
    async fn get_pod(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        let key = format!("{namespace}/{name}");
        self.pods
            .lock()
            .await
            .get(&key)
            .cloned()
            .ok_or_else(|| MigratorError::Kube(format!("pod {key} not found")))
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
        let name = pod["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let key = format!("{namespace}/{name}");
        let mut bound = pod.clone();

        if self.simulate_dest_hang {
            bound["status"] = json!({
                "phase": "Pending",
                "conditions": [{ "type": "Ready", "status": "False", "reason": "Unschedulable" }]
            });
            self.pods.lock().await.insert(key, bound.clone());
            return Ok(bound);
        }

        // Simulate kube-scheduler reading nodeAffinity host pin and destination kubelet adopting via CRI.
        let target_node = pod
            .pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/0/values/0")
            .and_then(Value::as_str)
            .unwrap_or("node-b")
            .to_string();
        let svc = self.node_services.get(&target_node).ok_or_else(|| {
            MigratorError::Kube(format!("no simulated kubelet for {target_node}"))
        })?;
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
                        name: name.clone(),
                        namespace: namespace.to_string(),
                        uid: format!("uid-{name}"),
                        attempt: 0,
                    }),
                    log_directory: log_dir,
                    annotations: annos,
                    ..Default::default()
                }),
                runtime_handler: "vessi".to_string(),
            }))
            .await
            .map_err(|e| MigratorError::Kube(format!("RunPodSandbox failed: {e}")))?
            .into_inner()
            .pod_sandbox_id;

        let image = pod["spec"]["containers"][0]["image"]
            .as_str()
            .unwrap_or(TEST_IMAGE);
        let ctr_name = pod["spec"]["containers"][0]["name"]
            .as_str()
            .unwrap_or("app");
        let ctr_id = svc
            .create_container(Request::new(CreateContainerRequest {
                pod_sandbox_id: sbx_id.clone(),
                config: Some(ContainerConfig {
                    metadata: Some(ContainerMetadata {
                        name: ctr_name.to_string(),
                        attempt: 0,
                    }),
                    image: Some(ImageSpec {
                        image: image.to_string(),
                        ..Default::default()
                    }),
                    log_path: format!("{name}.log"),
                    ..Default::default()
                }),
                sandbox_config: None,
            }))
            .await
            .map_err(|e| MigratorError::Kube(format!("CreateContainer failed: {e}")))?
            .into_inner()
            .container_id;

        svc.start_container(Request::new(StartContainerRequest {
            container_id: ctr_id.clone(),
        }))
        .await
        .map_err(|e| MigratorError::Kube(format!("StartContainer failed: {e}")))?;

        let ip = svc
            .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
                pod_sandbox_id: sbx_id,
                verbose: false,
            }))
            .await
            .map_err(|e| MigratorError::Kube(format!("PodSandboxStatus failed: {e}")))?
            .into_inner()
            .status
            .and_then(|s| s.network)
            .map(|n| n.ip)
            .unwrap_or_default();

        bound["spec"]["nodeName"] = Value::String(target_node);
        bound["status"] = json!({
            "phase": "Running",
            "podIP": ip,
            "conditions": [{ "type": "Ready", "status": "True" }],
            "containerStatuses": [{
                "name": ctr_name,
                "ready": true,
                "restartCount": 0,
                "containerID": format!("vessi://{ctr_id}")
            }]
        });
        self.pods.lock().await.insert(key, bound.clone());
        Ok(bound)
    }

    async fn delete_pod(&self, namespace: &str, name: &str) -> Result<(), MigratorError> {
        let key = format!("{namespace}/{name}");
        self.deleted_pods.lock().await.push(key.clone());
        if let Some(pod) = self.pods.lock().await.remove(&key)
            && let Some(node) = pod.pointer("/spec/nodeName").and_then(Value::as_str)
            && let Some(svc) = self.node_services.get(node)
            && let Some(raw_cid) = pod
                .pointer("/status/containerStatuses/0/containerID")
                .and_then(Value::as_str)
            && let Some(cid) = raw_cid.strip_prefix("vessi://")
        {
            svc.stop_container(Request::new(StopContainerRequest {
                container_id: cid.to_string(),
                timeout: 0,
            }))
            .await
            .map_err(|e| MigratorError::Kube(format!("delete stop_container: {e}")))?;
            svc.remove_container(Request::new(RemoveContainerRequest {
                container_id: cid.to_string(),
            }))
            .await
            .map_err(|e| MigratorError::Kube(format!("delete remove_container: {e}")))?;
        }
        Ok(())
    }

    async fn list_pods(&self, _namespace: Option<&str>) -> Result<Vec<Value>, MigratorError> {
        Ok(self.pods.lock().await.values().cloned().collect())
    }

    async fn delete_pod_nowait(&self, namespace: &str, name: &str) -> Result<(), MigratorError> {
        self.delete_pod(namespace, name).await
    }

    async fn get_replicaset(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        Err(MigratorError::Kube(format!(
            "rs {namespace}/{name} not found"
        )))
    }

    async fn get_optional_object(
        &self,
        _resource: &str,
        _namespace: &str,
        _name: &str,
    ) -> Result<Option<Value>, MigratorError> {
        Ok(None)
    }

    async fn list_objects(
        &self,
        _resource: &str,
        _namespace: Option<&str>,
    ) -> Result<Vec<Value>, MigratorError> {
        Ok(Vec::new())
    }

    async fn create_object(&self, _namespace: &str, obj: &Value) -> Result<Value, MigratorError> {
        Ok(obj.clone())
    }

    async fn replace_object(&self, _namespace: &str, obj: &Value) -> Result<Value, MigratorError> {
        Ok(obj.clone())
    }
}

fn make_node(name: &str, worker: &str, ep: &str) -> Value {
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
        "spec": {},
        "status": {
            "conditions": [{ "type": "Ready", "status": "True" }],
            "addresses": [{ "type": "InternalIP", "address": "127.0.0.1" }]
        }
    })
}

async fn setup_cluster(
    simulate_dest_hang: bool,
) -> (
    tempfile::TempDir,
    tempfile::TempDir,
    FakeVirtaxBackend,
    Arc<StateStore>,
    Arc<StateStore>,
    VessiService,
    VessiService,
    Arc<FakeKubeClient>,
    Arc<LocalOwnershipClient>,
    String,
) {
    let fake = FakeVirtaxBackend::new();
    let backend: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let dir_b = tempfile::tempdir().expect("tempdir b");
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
                    name: "mig-demo".to_string(),
                    namespace: "default".to_string(),
                    uid: "uid-mig-demo".to_string(),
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
        .expect("s")
        .network
        .expect("n")
        .ip;

    let src_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "mig-demo",
            "namespace": "default",
            "labels": { "app": "mig-demo" },
            "annotations": { "vessi.dev/restore-from": "old-ckpt" }
        },
        "spec": {
            "runtimeClassName": "vessi",
            "nodeName": "node-a",
            "restartPolicy": "Never",
            "containers": [{
                "name": "app",
                "image": TEST_IMAGE,
                "command": ["python3", "-c", "pass"]
            }]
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

    let kube = Arc::new(FakeKubeClient {
        pods: Arc::new(Mutex::new(BTreeMap::from([(
            "default/mig-demo".to_string(),
            src_pod,
        )]))),
        nodes: BTreeMap::from([
            (
                "node-a".to_string(),
                make_node("node-a", "fake-worker-1", "http://node-a"),
            ),
            (
                "node-b".to_string(),
                make_node("node-b", "fake-worker-2", "http://node-b"),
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
        simulate_dest_hang,
        deleted_pods: Arc::new(Mutex::new(Vec::new())),
    });

    let ownership = Arc::new(LocalOwnershipClient {
        endpoints: HashMap::from([
            ("http://node-a".to_string(), svc_a.clone()),
            ("http://node-b".to_string(), svc_b.clone()),
        ]),
    });

    (
        dir_a, dir_b, fake, store_a, store_b, svc_a, svc_b, kube, ownership, ctr_a,
    )
}

#[tokio::test]
async fn test_happy_path_migration_with_source_deletion() {
    let (_dir_a, _dir_b, fake, _store_a, store_b, _svc_a, _svc_b, kube, ownership, _ctr_a) =
        setup_cluster(false).await;
    fake.clear_call_history().await;

    let kube_dyn: Arc<dyn KubeClient> = kube.clone();
    let own_dyn: Arc<dyn OwnershipClient> = ownership.clone();
    let backend_dyn: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());

    let report = migrate_pod(
        &kube_dyn,
        &own_dyn,
        &backend_dyn,
        MigrationSpec {
            namespace: "default".to_string(),
            pod_name: "mig-demo".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime: Some(Duration::from_millis(50)),
            delete_source: true,
            ready_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            ownership_port: 9443,
            use_tls: false,
        },
    )
    .await
    .expect("migrate_pod");

    assert_eq!(report.source_node, "node-a");
    assert_eq!(report.dest_node, "node-b");
    assert_eq!(report.source_worker, "fake-worker-1");
    assert_eq!(report.dest_worker, "fake-worker-2");
    assert_eq!(report.source_ip, report.dest_ip);
    assert_eq!(report.new_epoch, 2);
    assert!(report.source_deleted);

    let m = fake
        .get_machine(&report.machine_id)
        .await
        .expect("machine exists");
    assert_eq!(m.phase, MachinePhase::Running);
    assert_eq!(m.on_worker.as_deref(), Some("fake-worker-2"));
    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());

    let state_b = store_b.load().expect("state b");
    assert_eq!(
        state_b.containers[&report.dest_container_id].ownership,
        OwnershipState::Owned { epoch: 2 }
    );
    assert!(
        kube.pods
            .lock()
            .await
            .contains_key(&format!("default/{}", report.dest_pod))
    );
    assert!(!kube.pods.lock().await.contains_key("default/mig-demo"));
}

#[tokio::test]
async fn test_move_called_off_unfreezes_source_without_creating_dest_pod() {
    let (_dir_a, _dir_b, fake, store_a, _store_b, _svc_a, _svc_b, kube, ownership, ctr_a) =
        setup_cluster(false).await;
    fake.set_faults(FaultConfig {
        fail_move_called_off: Some("dirty rate too high".to_string()),
        ..Default::default()
    })
    .await;

    let kube_dyn: Arc<dyn KubeClient> = kube.clone();
    let own_dyn: Arc<dyn OwnershipClient> = ownership.clone();
    let backend_dyn: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());

    let err = migrate_pod(
        &kube_dyn,
        &own_dyn,
        &backend_dyn,
        MigrationSpec {
            namespace: "default".to_string(),
            pod_name: "mig-demo".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime: Some(Duration::from_millis(10)),
            delete_source: true,
            ready_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            ownership_port: 9443,
            use_tls: false,
        },
    )
    .await
    .expect_err("expected rollback");
    assert!(matches!(err, MigratorError::RolledBack(_)));

    let state_a = store_a.load().expect("state a");
    assert_eq!(
        state_a.containers[&ctr_a].ownership,
        OwnershipState::Owned { epoch: 1 }
    );
    assert_eq!(kube.pods.lock().await.len(), 1);
}

#[tokio::test]
async fn test_dest_ready_timeout_rolls_back_vm_and_unfreezes_source() {
    let (_dir_a, _dir_b, fake, store_a, _store_b, _svc_a, _svc_b, kube, ownership, ctr_a) =
        setup_cluster(true).await;
    let mid = store_a.load().expect("state a").containers[&ctr_a]
        .machine_id
        .clone()
        .expect("mid");

    let kube_dyn: Arc<dyn KubeClient> = kube.clone();
    let own_dyn: Arc<dyn OwnershipClient> = ownership.clone();
    let backend_dyn: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());

    let err = migrate_pod(
        &kube_dyn,
        &own_dyn,
        &backend_dyn,
        MigrationSpec {
            namespace: "default".to_string(),
            pod_name: "mig-demo".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime: Some(Duration::from_millis(50)),
            delete_source: true,
            ready_timeout: Duration::from_millis(150),
            poll_interval: Duration::from_millis(25),
            ownership_port: 9443,
            use_tls: false,
        },
    )
    .await
    .expect_err("expected rollback");
    assert!(matches!(err, MigratorError::RolledBack(_)));

    let m = fake.get_machine(&mid).await.expect("machine");
    assert_eq!(m.on_worker.as_deref(), Some("fake-worker-1"));
    assert_eq!(
        store_a.load().expect("state a").containers[&ctr_a].ownership,
        OwnershipState::Owned { epoch: 1 }
    );
    assert_eq!(kube.deleted_pods.lock().await.len(), 1);
}

#[test]
fn test_planner_rejects_owner_references_and_uses_node_affinity() {
    let owned_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "deploy-pod-abc",
            "namespace": "default",
            "ownerReferences": [{ "kind": "ReplicaSet", "name": "rs-1" }]
        },
        "spec": {
            "runtimeClassName": "vessi",
            "nodeName": "node-a",
            "containers": [{ "name": "app", "image": TEST_IMAGE }]
        },
        "status": {
            "phase": "Running",
            "containerStatuses": [{ "containerID": "vessi://ctr-1" }]
        }
    });
    assert!(validate_source_pod(&owned_pod).is_err());

    let long_name = "a".repeat(80);
    let standalone = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": long_name,
            "namespace": "default",
            "annotations": { "vessi.dev/restore-from": "stale" }
        },
        "spec": {
            "runtimeClassName": "vessi",
            "nodeName": "node-a",
            "affinity": {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [{
                            "matchExpressions": [{
                                "key": "kubernetes.io/hostname",
                                "operator": "In",
                                "values": ["node-a"]
                            }, {
                                "key": "vessi.dev/runtime",
                                "operator": "In",
                                "values": ["true"]
                            }]
                        }]
                    }
                }
            },
            "containers": [{ "name": "app", "image": TEST_IMAGE }]
        },
        "status": {
            "phase": "Running",
            "containerStatuses": [{ "containerID": "vessi://ctr-1" }]
        }
    });
    let dst = build_destination_pod(&standalone, "node-b", "mch_1", "tok-1", 2).expect("build");
    let dst_name = dst["metadata"]["name"].as_str().expect("name");
    assert!(dst_name.len() <= 63);
    assert!(dst_name.contains("-mig-"));
    assert!(dst.pointer("/spec/nodeName").is_none());
    assert!(
        dst.pointer("/metadata/annotations/vessi.dev~1restore-from")
            .is_none()
    );
    let exprs = dst
        .pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions")
        .and_then(Value::as_array)
        .expect("matchExpressions");
    assert_eq!(exprs.len(), 2);
    assert!(
        exprs
            .iter()
            .any(|e| e["key"] == "vessi.dev/runtime" && e["values"] == json!(["true"]))
    );
    let hostname_exprs: Vec<_> = exprs
        .iter()
        .filter(|e| e["key"] == "kubernetes.io/hostname")
        .collect();
    assert_eq!(hostname_exprs.len(), 1);
    assert_eq!(hostname_exprs[0]["values"], json!(["node-b"]));
}

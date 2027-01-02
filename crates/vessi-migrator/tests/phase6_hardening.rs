use std::collections::{BTreeMap, HashMap};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error as RustlsError, SignatureScheme};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, watch};
use tokio_rustls::TlsConnector;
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
use vessi_migrator::controller::{ControllerConfig, MigrationController};
use vessi_migrator::crd::{
    CRD_RESOURCE, MigrationPhase, VessiMigration, VessiMigrationSpec, build_vessimigration_object,
};
use vessi_migrator::error::MigratorError;
use vessi_migrator::kube::KubeClient;
use vessi_migrator::lease::LeaseManager;
use vessi_migrator::ownership_client::OwnershipClient;
use vessi_migrator::planner::{ANNOTATION_OWNERSHIP_ENDPOINT, LABEL_RUNTIME, LABEL_VIRTAX_WORKER};
use vessi_migrator::webhook::{AdoptionRegistry, serve_https_webhook};

const TEST_IMAGE: &str = "docker.io/library/python:3.13-alpine";

struct ChaosOwnershipClient {
    endpoints: HashMap<String, VessiService>,
    fail_endpoint: Arc<Mutex<Option<String>>>,
}

impl ChaosOwnershipClient {
    async fn svc(&self, ep: &str) -> Result<&VessiService, MigratorError> {
        if self.fail_endpoint.lock().await.as_deref() == Some(ep) {
            return Err(MigratorError::Ownership(format!(
                "unavailable: simulated outage on '{ep}'"
            )));
        }
        self.endpoints
            .get(ep)
            .ok_or_else(|| MigratorError::Ownership(format!("unknown endpoint '{ep}'")))
    }
}

#[async_trait]
impl OwnershipClient for ChaosOwnershipClient {
    async fn get_container_ownership(
        &self,
        endpoint: &str,
        req: GetContainerOwnershipRequest,
    ) -> Result<GetContainerOwnershipResponse, MigratorError> {
        self.svc(endpoint)
            .await?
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
        self.svc(endpoint)
            .await?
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
        self.svc(endpoint)
            .await?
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
        self.svc(endpoint)
            .await?
            .relinquish_ownership(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(e.to_string()))
    }
}

struct ChaosKubeState {
    pods: BTreeMap<String, Value>,
    nodes: BTreeMap<String, Value>,
    objects: BTreeMap<String, Value>,
    rv: u64,
}

struct ChaosKube {
    state: Arc<Mutex<ChaosKubeState>>,
    node_services: HashMap<String, VessiService>,
    log_dirs: HashMap<String, String>,
    dest_stays_pending: Arc<AtomicBool>,
}

impl ChaosKube {
    fn next_rv(st: &mut ChaosKubeState) -> String {
        st.rv += 1;
        st.rv.to_string()
    }

    fn obj_key(resource: &str, ns: &str, name: &str) -> String {
        format!("{resource}/{ns}/{name}")
    }

    async fn adopt_via_kubelet(&self, pod_name: &str, ns: &str, mut pod: Value) -> Value {
        if self.dest_stays_pending.load(Ordering::SeqCst) {
            pod["status"] = json!({
                "phase": "Pending",
                "conditions": [{ "type": "Ready", "status": "False" }]
            });
            return pod;
        }
        let target_node = pod
            .pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/0/values/0")
            .and_then(Value::as_str)
            .expect("host pin")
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

        let ctr_id = svc
            .create_container(Request::new(CreateContainerRequest {
                pod_sandbox_id: sbx_id.clone(),
                config: Some(ContainerConfig {
                    metadata: Some(ContainerMetadata {
                        name: "app".to_string(),
                        attempt: 0,
                    }),
                    image: Some(ImageSpec {
                        image: TEST_IMAGE.to_string(),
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
}

#[async_trait]
impl KubeClient for ChaosKube {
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
        self.delete_pod(namespace, name).await
    }

    async fn get_replicaset(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        Err(MigratorError::Kube(format!(
            "rs {namespace}/{name} not found"
        )))
    }

    async fn get_optional_object(
        &self,
        resource: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<Value>, MigratorError> {
        if resource == "pod" {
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

fn make_node(name: &str, worker: &str, ep: &str, unschedulable: bool, ready: bool) -> Value {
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
            "conditions": [{ "type": "Ready", "status": if ready { "True" } else { "False" } }],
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

struct ChaosFixture {
    _dir_a: tempfile::TempDir,
    _dir_b: tempfile::TempDir,
    fake: FakeVirtaxBackend,
    store_a: Arc<StateStore>,
    svc_a: VessiService,
    kube: Arc<ChaosKube>,
    ownership: Arc<ChaosOwnershipClient>,
    dest_stays_pending: Arc<AtomicBool>,
    pod_cids: Vec<(String, String)>,
}

async fn setup_chaos(cordon_a: bool, pod_names: &[&str]) -> ChaosFixture {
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

    let mut pods = BTreeMap::new();
    let mut pod_cids = Vec::new();
    for (idx, name) in pod_names.iter().enumerate() {
        let (cid, ip) = start_pod_on_svc(&svc_a, &dir_a.path().display().to_string(), name).await;
        pod_cids.push((name.to_string(), cid.clone()));
        pods.insert(
            format!("default/{name}"),
            json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": name,
                    "namespace": "default",
                    "uid": format!("0000000{idx}-aaaa-bbbb-cccc-00000000000{idx}")
                },
                "spec": {
                    "runtimeClassName": "vessi",
                    "nodeName": "node-a",
                    "containers": [{ "name": "app", "image": TEST_IMAGE }]
                },
                "status": {
                    "phase": "Running",
                    "podIP": ip,
                    "conditions": [{ "type": "Ready", "status": "True" }],
                    "containerStatuses": [{
                        "name": "app",
                        "ready": true,
                        "containerID": format!("vessi://{cid}")
                    }]
                }
            }),
        );
    }

    let dest_stays_pending = Arc::new(AtomicBool::new(false));
    let kube = Arc::new(ChaosKube {
        state: Arc::new(Mutex::new(ChaosKubeState {
            pods,
            nodes: BTreeMap::from([
                (
                    "node-a".to_string(),
                    make_node("node-a", "fake-worker-1", "http://node-a", cordon_a, true),
                ),
                (
                    "node-b".to_string(),
                    make_node("node-b", "fake-worker-2", "http://node-b", false, true),
                ),
            ]),
            objects: BTreeMap::new(),
            rv: 0,
        })),
        node_services: HashMap::from([
            ("node-a".to_string(), svc_a.clone()),
            ("node-b".to_string(), svc_b.clone()),
        ]),
        log_dirs: HashMap::from([
            ("node-a".to_string(), dir_a.path().display().to_string()),
            ("node-b".to_string(), dir_b.path().display().to_string()),
        ]),
        dest_stays_pending: dest_stays_pending.clone(),
    });

    let ownership = Arc::new(ChaosOwnershipClient {
        endpoints: HashMap::from([
            ("http://node-a".to_string(), svc_a.clone()),
            ("http://node-b".to_string(), svc_b),
        ]),
        fail_endpoint: Arc::new(Mutex::new(None)),
    });

    ChaosFixture {
        _dir_a: dir_a,
        _dir_b: dir_b,
        fake,
        store_a,
        svc_a,
        kube,
        ownership,
        dest_stays_pending,
        pod_cids,
    }
}

fn make_ctrl(fx: &ChaosFixture, holder: &str, ready_timeout: Duration) -> MigrationController {
    MigrationController {
        kube: fx.kube.clone(),
        ownership: fx.ownership.clone(),
        backend: Arc::new(fx.fake.clone()),
        registry: AdoptionRegistry::new(),
        lease: LeaseManager::new("default", "vessi-leader", holder, Duration::from_secs(15)),
        config: ControllerConfig {
            namespace: Some("default".to_string()),
            ownership_port: 9443,
            use_tls: false,
            ready_timeout,
            poll_interval: Duration::from_millis(20),
            default_max_downtime_ms: Some(100),
        },
    }
}

#[tokio::test]
async fn test_concurrent_controllers_with_cas_lease_never_double_advance() {
    let fx = setup_chaos(true, &["pod-1", "pod-2"]).await;
    fx.fake.clear_call_history().await;

    let ctrl_a = make_ctrl(&fx, "ctrl-a", Duration::from_secs(10));
    let ctrl_b = make_ctrl(&fx, "ctrl-b", Duration::from_secs(10));

    for _ in 0..20 {
        let (ra, rb) = tokio::join!(ctrl_a.reconcile_once(), ctrl_b.reconcile_once());
        assert!(ra.is_ok());
        assert!(rb.is_ok());
    }

    let migs: Vec<VessiMigration> = fx
        .kube
        .list_objects(CRD_RESOURCE, Some("default"))
        .await
        .expect("list")
        .into_iter()
        .map(|v| VessiMigration::from_value(v).expect("parse"))
        .collect();
    assert_eq!(migs.len(), 2);
    assert!(
        migs.iter()
            .all(|m| m.status.phase == MigrationPhase::Succeeded)
    );
    assert!(migs.iter().all(|m| m.status.new_epoch == Some(2)));
    assert!(fx.fake.stop_calls().await.is_empty());
    assert!(fx.fake.remove_machine_calls().await.is_empty());
}

#[tokio::test]
async fn test_source_host_crash_after_adoption_completes_migration_and_self_heals_on_reboot() {
    let fx = setup_chaos(false, &["solo"]).await;
    fx.fake.clear_call_history().await;
    let ctrl = make_ctrl(&fx, "ctrl-1", Duration::from_secs(10));
    let cr = build_vessimigration_object(
        "default",
        "mig-src-crash",
        &VessiMigrationSpec {
            pod_name: "solo".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime_ms: Some(100),
            delete_source: true,
        },
    )
    .expect("cr");
    fx.kube.create_object("default", &cr).await.expect("create");

    // Advance until Adopted (destination owns epoch 2, source still FrozenForMove(1)).
    for _ in 0..8 {
        ctrl.reconcile_once().await.expect("tick");
        let cur = VessiMigration::from_value(
            fx.kube
                .get_optional_object(CRD_RESOURCE, "default", "mig-src-crash")
                .await
                .expect("get")
                .expect("exists"),
        )
        .expect("parse");
        if cur.status.phase == MigrationPhase::Adopted {
            break;
        }
    }

    // Simulate source node-a crashing (NotReady + ownership endpoint unreachable).
    fx.kube
        .state
        .lock()
        .await
        .nodes
        .get_mut("node-a")
        .expect("node-a")["status"]["conditions"][0]["status"] = json!("False");
    *fx.ownership.fail_endpoint.lock().await = Some("http://node-a".to_string());

    ctrl.reconcile_once()
        .await
        .expect("finalize with dead source");
    let finished = VessiMigration::from_value(
        fx.kube
            .get_optional_object(CRD_RESOURCE, "default", "mig-src-crash")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(finished.status.phase, MigrationPhase::Succeeded);
    assert!(
        finished
            .status
            .message
            .as_deref()
            .is_some_and(|s| s.contains("fenced by epoch"))
    );

    // Reboot source vessid: reconcile must self-heal FrozenForMove(1) -> Relinquished(2).
    let src_cid = fx.pod_cids[0].1.clone();
    fx.svc_a.reconcile().await.expect("source reboot reconcile");
    assert!(matches!(
        fx.store_a.load().expect("load a").containers[&src_cid].ownership,
        OwnershipState::Relinquished { epoch: 2, .. }
    ));

    // Deleting old Pod on rebooted source must NOT touch the migrated VM.
    fx.svc_a
        .stop_container(Request::new(StopContainerRequest {
            container_id: src_cid.clone(),
            timeout: 0,
        }))
        .await
        .expect("stop relinquished");
    fx.svc_a
        .remove_container(Request::new(RemoveContainerRequest {
            container_id: src_cid,
        }))
        .await
        .expect("remove relinquished");
    assert!(fx.fake.stop_calls().await.is_empty());
    assert!(fx.fake.remove_machine_calls().await.is_empty());
    let mid = finished.status.machine_id.expect("mid");
    assert_eq!(
        fx.fake.get_machine(&mid).await.expect("vm").phase,
        MachinePhase::Running
    );
}

#[tokio::test]
async fn test_destination_node_becomes_not_ready_mid_adoption_rolls_back_immediately() {
    let fx = setup_chaos(false, &["solo"]).await;
    fx.dest_stays_pending.store(true, Ordering::SeqCst);
    let ctrl = make_ctrl(&fx, "ctrl-1", Duration::from_secs(300));
    let cr = build_vessimigration_object(
        "default",
        "mig-dst-down",
        &VessiMigrationSpec {
            pod_name: "solo".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime_ms: Some(100),
            delete_source: true,
        },
    )
    .expect("cr");
    fx.kube.create_object("default", &cr).await.expect("create");

    // Advance Pending -> Frozen -> Moved -> AwaitingReplacement (dest Pod Pending).
    for _ in 0..3 {
        ctrl.reconcile_once().await.expect("tick");
    }

    // Flip node-b NotReady; next tick must roll back immediately despite 300s ready_timeout.
    fx.kube
        .state
        .lock()
        .await
        .nodes
        .get_mut("node-b")
        .expect("node-b")["status"]["conditions"][0]["status"] = json!("False");
    ctrl.reconcile_once().await.expect("rollback tick");

    let cur = VessiMigration::from_value(
        fx.kube
            .get_optional_object(CRD_RESOURCE, "default", "mig-dst-down")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(cur.status.phase, MigrationPhase::Failed);
    assert_eq!(
        cur.status.reason.as_deref(),
        Some("DestinationNodeNotReady")
    );
    let mid = cur.status.machine_id.expect("mid");
    assert_eq!(
        fx.fake
            .get_machine(&mid)
            .await
            .expect("vm")
            .on_worker
            .as_deref(),
        Some("fake-worker-1")
    );
    let src_cid = fx.pod_cids[0].1.clone();
    assert_eq!(
        fx.store_a.load().expect("store a").containers[&src_cid].ownership,
        OwnershipState::Owned { epoch: 1 }
    );
}

#[tokio::test]
async fn test_stuck_arriving_machine_rolls_back_via_bring_machine_back() {
    let fx = setup_chaos(false, &["solo"]).await;
    let ctrl = make_ctrl(&fx, "ctrl-1", Duration::from_secs(10));
    let cr = build_vessimigration_object(
        "default",
        "mig-arriving",
        &VessiMigrationSpec {
            pod_name: "solo".to_string(),
            to_node: Some("node-b".to_string()),
            max_downtime_ms: Some(100),
            delete_source: true,
        },
    )
    .expect("cr");
    fx.kube.create_object("default", &cr).await.expect("create");

    // Advance Pending -> Frozen.
    ctrl.reconcile_once().await.expect("freeze tick");
    let mid = VessiMigration::from_value(
        fx.kube
            .get_optional_object(CRD_RESOURCE, "default", "mig-arriving")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse")
    .status
    .machine_id
    .expect("mid");

    // Simulate VM stuck in arriving state with silent destination worker.
    fx.fake
        .leave_machine_arriving(&mid, "fake-worker-1", "fake-worker-2")
        .await
        .expect("leave arriving");
    fx.fake
        .set_faults(FaultConfig {
            fail_move_unavailable: Some("worker-2 silent".to_string()),
            ..Default::default()
        })
        .await;

    ctrl.reconcile_once().await.expect("step_move rollback");
    let cur = VessiMigration::from_value(
        fx.kube
            .get_optional_object(CRD_RESOURCE, "default", "mig-arriving")
            .await
            .expect("get")
            .expect("exists"),
    )
    .expect("parse");
    assert_eq!(cur.status.phase, MigrationPhase::Failed);
    assert_eq!(cur.status.reason.as_deref(), Some("ArrivingRolledBack"));
    let m = fx.fake.get_machine(&mid).await.expect("vm");
    assert_eq!(m.on_worker.as_deref(), Some("fake-worker-1"));
    assert!(m.arriving_from.is_none());
    let src_cid = fx.pod_cids[0].1.clone();
    assert_eq!(
        fx.store_a.load().expect("store a").containers[&src_cid].ownership,
        OwnershipState::Owned { epoch: 1 }
    );
}

#[derive(Debug)]
struct AcceptAnyCert;

impl ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::ECDSA_NISTP256_SHA256,
        ]
    }
}

fn generate_self_signed_cert(cert: &std::path::Path, key: &std::path::Path, cn: &str) -> bool {
    Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            &key.display().to_string(),
            "-out",
            &cert.display().to_string(),
            "-subj",
            &format!("/CN={cn}"),
        ])
        .status()
        .is_ok_and(|s| s.success())
}

#[tokio::test]
async fn test_webhook_tls_hot_reload_on_cert_file_rotation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cert_path = dir.path().join("webhook.crt");
    let key_path = dir.path().join("webhook.key");
    if !generate_self_signed_cert(&cert_path, &key_path, "cert-v1") {
        eprintln!("skipping TLS hot-reload test: openssl unavailable");
        return;
    }

    // Bind an ephemeral loopback port, then hand it to serve_https_webhook.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = probe.local_addr().expect("local_addr");
    drop(probe);

    let fx = setup_chaos(false, &[]).await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let cert_srv = cert_path.clone();
    let key_srv = key_path.clone();
    let kube_srv = fx.kube.clone();
    let server = tokio::spawn(async move {
        serve_https_webhook(
            addr,
            &cert_srv,
            &key_srv,
            AdoptionRegistry::new(),
            kube_srv,
            shutdown_rx,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;

    #[allow(deprecated)]
    let client_cfg =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("versions")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyCert))
            .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(client_cfg));

    let fetch_cert_der = || async {
        let tcp = TcpStream::connect(addr).await.expect("connect");
        let name = ServerName::try_from("localhost").expect("server name");
        let tls = connector.connect(name, tcp).await.expect("tls connect");
        tls.get_ref().1.peer_certificates().expect("certs")[0].to_vec()
    };

    let der1 = fetch_cert_der().await;

    // Sleep slightly so filesystem mtime advances distinctly across ext4/9p timestamps.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(generate_self_signed_cert(&cert_path, &key_path, "cert-v2"));
    let der2 = fetch_cert_der().await;

    assert_ne!(
        der1, der2,
        "expected hot-reloaded TLS certificate DER to change"
    );
    let _ = shutdown_tx.send(true);
    let _ = server.await;
}

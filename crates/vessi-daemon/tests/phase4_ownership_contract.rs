use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tonic::{Code, Request};
use vessi_backend::fake::FaultConfig;
use vessi_backend::{ExecResult, FakeVirtaxBackend, MachinePhase, MoveMachineSpec, VirtaxBackend};
use vessi_core::state::{ContainerPhase, OwnershipState, StateStore};
use vessi_core::{
    ADOPT_MACHINE_ANNOTATION, EXPECTED_EPOCH_ANNOTATION, LABEL_CONTAINER_ID, LABEL_IMAGE_REF,
    LABEL_MIGRATION_TOKEN, LABEL_NODE, LABEL_OWNER_EPOCH, MIGRATION_TOKEN_ANNOTATION,
    RESTORE_ANNOTATION,
};
use vessi_cri::ownership::v1::vessi_ownership_service_server::VessiOwnershipService;
use vessi_cri::ownership::v1::*;
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;
use vessi_daemon::service::VessiService;

const TEST_IMAGE: &str = "docker.io/library/busybox:1.37";

fn make_service(
    fake: &FakeVirtaxBackend,
    dir: &tempfile::TempDir,
    node_name: &str,
    worker_name: &str,
) -> (Arc<StateStore>, VessiService) {
    let backend: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());
    let store = Arc::new(StateStore::new(dir.path()));
    let svc = VessiService::new(
        backend,
        store.clone(),
        store.load().expect("load initial state"),
        node_name,
        "vessi-test-net",
    )
    .with_virtax_worker(Some(worker_name.to_string()));
    (store, svc)
}

async fn restart_service(
    fake: &FakeVirtaxBackend,
    dir: &tempfile::TempDir,
    node_name: &str,
    worker_name: &str,
) -> (Arc<StateStore>, VessiService) {
    let (store, svc) = make_service(fake, dir, node_name, worker_name);
    svc.reconcile().await.expect("reconcile on restart");
    svc.resume_running_tasks().await;
    (store, svc)
}

fn sbx_config(name: &str, log_dir: &str, annotations: HashMap<String, String>) -> PodSandboxConfig {
    PodSandboxConfig {
        metadata: Some(PodSandboxMetadata {
            name: name.to_string(),
            namespace: "default".to_string(),
            uid: format!("uid-{name}"),
            attempt: 0,
        }),
        log_directory: log_dir.to_string(),
        annotations,
        ..Default::default()
    }
}

fn ctr_config(name: &str, image: &str, log_path: &str) -> ContainerConfig {
    ContainerConfig {
        metadata: Some(ContainerMetadata {
            name: name.to_string(),
            attempt: 0,
        }),
        image: Some(ImageSpec {
            image: image.to_string(),
            ..Default::default()
        }),
        log_path: log_path.to_string(),
        ..Default::default()
    }
}

fn adopt_annotations(
    machine_id: &str,
    token: &str,
    expected_epoch: u64,
) -> HashMap<String, String> {
    HashMap::from([
        (ADOPT_MACHINE_ANNOTATION.to_string(), machine_id.to_string()),
        (MIGRATION_TOKEN_ANNOTATION.to_string(), token.to_string()),
        (
            EXPECTED_EPOCH_ANNOTATION.to_string(),
            expected_epoch.to_string(),
        ),
    ])
}

async fn pull_and_start_pod(
    svc: &VessiService,
    log_dir: &str,
    pod_name: &str,
    image: &str,
) -> (String, String) {
    svc.pull_image(Request::new(PullImageRequest {
        image: Some(ImageSpec {
            image: image.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }))
    .await
    .expect("pull_image");

    let sbx_id = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config(pod_name, log_dir, HashMap::new())),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox")
        .into_inner()
        .pod_sandbox_id;

    let ctr_id = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id.clone(),
            config: Some(ctr_config("app", image, &format!("{pod_name}.log"))),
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

    (sbx_id, ctr_id)
}

async fn create_adopt_pod(
    svc: &VessiService,
    log_dir: &str,
    pod_name: &str,
    image: &str,
    machine_id: &str,
    token: &str,
    expected_epoch: u64,
) -> (String, String) {
    let sbx_id = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config(
                pod_name,
                log_dir,
                adopt_annotations(machine_id, token, expected_epoch),
            )),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox adopt")
        .into_inner()
        .pod_sandbox_id;

    let ctr_id = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id.clone(),
            config: Some(ctr_config("app", image, &format!("{pod_name}.log"))),
            sandbox_config: None,
        }))
        .await
        .expect("create_container adopt")
        .into_inner()
        .container_id;

    (sbx_id, ctr_id)
}

#[tokio::test]
async fn test_two_daemon_live_move_adopt_relinquish_and_old_pod_deletion() {
    let fake = FakeVirtaxBackend::new();
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let dir_b = tempfile::tempdir().expect("tempdir b");
    let (_store_a, svc_a) = make_service(&fake, &dir_a, "node-a", "fake-worker-1");
    let (_store_b, svc_b) = make_service(&fake, &dir_b, "node-b", "fake-worker-2");

    let (sbx_a, ctr_a) = pull_and_start_pod(
        &svc_a,
        &dir_a.path().display().to_string(),
        "pod-a",
        TEST_IMAGE,
    )
    .await;
    let src_ip = svc_a
        .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
            pod_sandbox_id: sbx_a.clone(),
            verbose: false,
        }))
        .await
        .expect("pod_sandbox_status a")
        .into_inner()
        .status
        .expect("status a")
        .network
        .expect("net a")
        .ip;
    let disks_before_adopt = fake.disk_count().await;

    // Step 1: Freeze source at epoch 1.
    let freeze = svc_a
        .freeze_for_move(Request::new(FreezeForMoveRequest {
            container_id: ctr_a.clone(),
            expected_epoch: 1,
            token: "mig-tok-1".to_string(),
            to_worker: "fake-worker-2".to_string(),
        }))
        .await
        .expect("freeze_for_move")
        .into_inner();
    let mid = freeze.machine_id;
    assert_eq!(freeze.epoch, 1);

    // Step 2: Move machine in Virtax to worker-2.
    fake.move_machine(MoveMachineSpec {
        machine_id: mid.clone(),
        to_worker: Some("fake-worker-2".to_string()),
        max_downtime: Some(Duration::from_millis(50)),
    })
    .await
    .expect("move_machine");

    // Step 3: Create and start adoption Pod B on node-b (no extra disk created).
    let (sbx_b, ctr_b) = create_adopt_pod(
        &svc_b,
        &dir_b.path().display().to_string(),
        "pod-b",
        TEST_IMAGE,
        &mid,
        "mig-tok-1",
        2,
    )
    .await;
    assert_eq!(fake.disk_count().await, disks_before_adopt);

    svc_b
        .start_container(Request::new(StartContainerRequest {
            container_id: ctr_b.clone(),
        }))
        .await
        .expect("start_container adopt");

    // Verify destination owns epoch 2 with same machine ID and IP.
    let own_b = svc_b
        .get_container_ownership(Request::new(GetContainerOwnershipRequest {
            container_id: ctr_b.clone(),
        }))
        .await
        .expect("get_container_ownership b")
        .into_inner();
    assert_eq!(own_b.kind, OwnershipKind::Owned as i32);
    assert_eq!(own_b.epoch, 2);
    assert_eq!(own_b.machine_id, mid);
    assert_eq!(own_b.node_name, "node-b");

    let dst_ip = svc_b
        .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
            pod_sandbox_id: sbx_b.clone(),
            verbose: false,
        }))
        .await
        .expect("pod_sandbox_status b")
        .into_inner()
        .status
        .expect("status b")
        .network
        .expect("net b")
        .ip;
    assert_eq!(dst_ip, src_ip);

    fake.set_exec_result(
        &mid,
        ExecResult {
            stdout: b"alive-on-b\n".to_vec(),
            stderr: Vec::new(),
            exit_code: 0,
        },
    )
    .await;
    let exec = svc_b
        .exec_sync(Request::new(ExecSyncRequest {
            container_id: ctr_b.clone(),
            cmd: vec!["echo".to_string(), "ok".to_string()],
            timeout: 5,
        }))
        .await
        .expect("exec_sync b")
        .into_inner();
    assert_eq!(exec.stdout, b"alive-on-b\n");

    let m = fake.get_machine(&mid).await.expect("get_machine");
    assert_eq!(m.labels.get(LABEL_NODE).map(String::as_str), Some("node-b"));
    assert_eq!(
        m.labels.get(LABEL_OWNER_EPOCH).map(String::as_str),
        Some("2")
    );
    assert_eq!(
        m.labels.get(LABEL_CONTAINER_ID).map(String::as_str),
        Some(ctr_b.as_str())
    );
    assert!(!m.labels.contains_key(LABEL_MIGRATION_TOKEN));

    // Step 4: Relinquish ownership on source node-a.
    let rel = svc_a
        .relinquish_ownership(Request::new(RelinquishOwnershipRequest {
            container_id: ctr_a.clone(),
            new_epoch: 2,
            token: "mig-tok-1".to_string(),
        }))
        .await
        .expect("relinquish_ownership")
        .into_inner();
    assert_eq!(rel.epoch, 2);

    // Step 5: Clear call history and delete Pod A completely; restart node-a and verify zero backend calls.
    fake.clear_call_history().await;

    svc_a
        .stop_container(Request::new(StopContainerRequest {
            container_id: ctr_a.clone(),
            timeout: 0,
        }))
        .await
        .expect("stop_container a");
    svc_a
        .remove_container(Request::new(RemoveContainerRequest {
            container_id: ctr_a,
        }))
        .await
        .expect("remove_container a");
    svc_a
        .stop_pod_sandbox(Request::new(StopPodSandboxRequest {
            pod_sandbox_id: sbx_a.clone(),
        }))
        .await
        .expect("stop_pod_sandbox a");
    svc_a
        .remove_pod_sandbox(Request::new(RemovePodSandboxRequest {
            pod_sandbox_id: sbx_a,
        }))
        .await
        .expect("remove_pod_sandbox a");

    let (_store_a2, _svc_a2) = restart_service(&fake, &dir_a, "node-a", "fake-worker-1").await;

    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());

    let after = fake.get_machine(&mid).await.expect("machine still exists");
    assert_eq!(after.phase, MachinePhase::Running);
    assert_eq!(after.on_worker.as_deref(), Some("fake-worker-2"));
    assert_eq!(fake.disk_count().await, disks_before_adopt);
}

#[tokio::test]
async fn test_fencing_blocks_all_destructive_ops_while_frozen_or_adopting() {
    let fake = FakeVirtaxBackend::new();
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let dir_b = tempfile::tempdir().expect("tempdir b");
    let ckpt_dir = tempfile::tempdir().expect("ckpt dir");
    let (_store_a, svc_a) = make_service(&fake, &dir_a, "node-a", "fake-worker-1");
    let (_store_b, svc_b) = make_service(&fake, &dir_b, "node-b", "fake-worker-2");

    let (sbx_a, ctr_a) = pull_and_start_pod(
        &svc_a,
        &dir_a.path().display().to_string(),
        "pod-a",
        TEST_IMAGE,
    )
    .await;

    let mid = svc_a
        .freeze_for_move(Request::new(FreezeForMoveRequest {
            container_id: ctr_a.clone(),
            expected_epoch: 1,
            token: "tok-fence".to_string(),
            to_worker: "fake-worker-2".to_string(),
        }))
        .await
        .expect("freeze")
        .into_inner()
        .machine_id;

    fake.clear_call_history().await;

    assert_eq!(
        svc_a
            .stop_container(Request::new(StopContainerRequest {
                container_id: ctr_a.clone(),
                timeout: 0,
            }))
            .await
            .expect_err("stop_container blocked")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_a
            .remove_container(Request::new(RemoveContainerRequest {
                container_id: ctr_a.clone(),
            }))
            .await
            .expect_err("remove_container blocked")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_a
            .stop_pod_sandbox(Request::new(StopPodSandboxRequest {
                pod_sandbox_id: sbx_a.clone(),
            }))
            .await
            .expect_err("stop_pod_sandbox blocked")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_a
            .remove_pod_sandbox(Request::new(RemovePodSandboxRequest {
                pod_sandbox_id: sbx_a.clone(),
            }))
            .await
            .expect_err("remove_pod_sandbox blocked")
            .code(),
        Code::FailedPrecondition
    );
    let mut ckpt_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_a.clone(),
        container_ids: vec![ctr_a.clone()],
        output_path: ckpt_dir.path().display().to_string(),
        options: HashMap::new(),
    });
    ckpt_req
        .metadata_mut()
        .insert("grpc-timeout", "5S".parse().expect("header"));
    assert_eq!(
        svc_a
            .checkpoint_pod(ckpt_req)
            .await
            .expect_err("checkpoint_pod blocked")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_a
            .exec_sync(Request::new(ExecSyncRequest {
                container_id: ctr_a.clone(),
                cmd: vec!["true".to_string()],
                timeout: 5,
            }))
            .await
            .expect_err("exec_sync blocked")
            .code(),
        Code::FailedPrecondition
    );

    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());

    // Now move and enter Adopting on destination; all destructive ops on Pod B must also fail.
    fake.move_machine(MoveMachineSpec {
        machine_id: mid.clone(),
        to_worker: Some("fake-worker-2".to_string()),
        max_downtime: Some(Duration::from_millis(50)),
    })
    .await
    .expect("move");

    let (sbx_b, ctr_b) = create_adopt_pod(
        &svc_b,
        &dir_b.path().display().to_string(),
        "pod-b",
        TEST_IMAGE,
        &mid,
        "tok-fence",
        2,
    )
    .await;

    assert_eq!(
        svc_b
            .stop_container(Request::new(StopContainerRequest {
                container_id: ctr_b.clone(),
                timeout: 0,
            }))
            .await
            .expect_err("stop_container blocked adopting")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_b
            .remove_container(Request::new(RemoveContainerRequest {
                container_id: ctr_b.clone(),
            }))
            .await
            .expect_err("remove_container blocked adopting")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_b
            .stop_pod_sandbox(Request::new(StopPodSandboxRequest {
                pod_sandbox_id: sbx_b.clone(),
            }))
            .await
            .expect_err("stop_pod_sandbox blocked adopting")
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        svc_b
            .remove_pod_sandbox(Request::new(RemovePodSandboxRequest {
                pod_sandbox_id: sbx_b.clone(),
            }))
            .await
            .expect_err("remove_pod_sandbox blocked adopting")
            .code(),
        Code::FailedPrecondition
    );
    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());
}

#[tokio::test]
async fn test_concurrent_stop_and_freeze_serialize_on_per_container_lock() {
    // Forward race: FreezeForMove holds the container lock while StopContainer/StopPodSandbox race.
    let fake_fwd = FakeVirtaxBackend::new();
    let dir_fwd = tempfile::tempdir().expect("tempdir fwd");
    let (_store_fwd, svc_fwd) = make_service(&fake_fwd, &dir_fwd, "node-a", "fake-worker-1");
    let (sbx_fwd, ctr_fwd) = pull_and_start_pod(
        &svc_fwd,
        &dir_fwd.path().display().to_string(),
        "pod-fwd",
        TEST_IMAGE,
    )
    .await;

    fake_fwd
        .set_faults(FaultConfig {
            update_labels_delay: Some(Duration::from_millis(120)),
            ..Default::default()
        })
        .await;
    fake_fwd.clear_call_history().await;

    let svc1 = svc_fwd.clone();
    let svc2 = svc_fwd.clone();
    let svc3 = svc_fwd.clone();
    let ctr_c1 = ctr_fwd.clone();
    let ctr_c2 = ctr_fwd.clone();
    let sbx_c = sbx_fwd.clone();

    let (freeze_res, stop_ctr_res, stop_sbx_res) = tokio::join!(
        async move {
            svc1.freeze_for_move(Request::new(FreezeForMoveRequest {
                container_id: ctr_c1,
                expected_epoch: 1,
                token: "tok-race".to_string(),
                to_worker: "fake-worker-2".to_string(),
            }))
            .await
        },
        async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            svc2.stop_container(Request::new(StopContainerRequest {
                container_id: ctr_c2,
                timeout: 0,
            }))
            .await
        },
        async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            svc3.stop_pod_sandbox(Request::new(StopPodSandboxRequest {
                pod_sandbox_id: sbx_c,
            }))
            .await
        }
    );

    assert!(freeze_res.is_ok());
    assert_eq!(
        stop_ctr_res.expect_err("stop ctr").code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        stop_sbx_res.expect_err("stop sbx").code(),
        Code::FailedPrecondition
    );
    assert!(fake_fwd.stop_calls().await.is_empty());

    // Reverse race: StopContainer holds the lock while FreezeForMove races against it.
    let fake_rev = FakeVirtaxBackend::new();
    let dir_rev = tempfile::tempdir().expect("tempdir rev");
    let (_store_rev, svc_rev) = make_service(&fake_rev, &dir_rev, "node-a", "fake-worker-1");
    let (_sbx_rev, ctr_rev) = pull_and_start_pod(
        &svc_rev,
        &dir_rev.path().display().to_string(),
        "pod-rev",
        TEST_IMAGE,
    )
    .await;

    fake_rev
        .set_faults(FaultConfig {
            stop_delay: Some(Duration::from_millis(120)),
            ..Default::default()
        })
        .await;

    let svc_r1 = svc_rev.clone();
    let svc_r2 = svc_rev.clone();
    let ctr_r1 = ctr_rev.clone();
    let ctr_r2 = ctr_rev.clone();

    let (stop_res, freeze_rev_res) = tokio::join!(
        async move {
            svc_r1
                .stop_container(Request::new(StopContainerRequest {
                    container_id: ctr_r1,
                    timeout: 0,
                }))
                .await
        },
        async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            svc_r2
                .freeze_for_move(Request::new(FreezeForMoveRequest {
                    container_id: ctr_r2,
                    expected_epoch: 1,
                    token: "tok-rev".to_string(),
                    to_worker: "fake-worker-2".to_string(),
                }))
                .await
        }
    );

    assert!(stop_res.is_ok());
    assert_eq!(
        freeze_rev_res.expect_err("freeze after stop").code(),
        Code::FailedPrecondition
    );
}

#[tokio::test]
async fn test_dual_daemon_crash_recovery_at_every_transition_boundary() {
    let fake = FakeVirtaxBackend::new();
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let dir_b = tempfile::tempdir().expect("tempdir b");
    let (_store_a, svc_a) = make_service(&fake, &dir_a, "node-a", "fake-worker-1");
    let (store_b, svc_b) = make_service(&fake, &dir_b, "node-b", "fake-worker-2");

    let (_sbx_a, ctr_a) = pull_and_start_pod(
        &svc_a,
        &dir_a.path().display().to_string(),
        "pod-a",
        TEST_IMAGE,
    )
    .await;
    let mid = svc_a
        .freeze_for_move(Request::new(FreezeForMoveRequest {
            container_id: ctr_a.clone(),
            expected_epoch: 1,
            token: "tok-crash".to_string(),
            to_worker: "fake-worker-2".to_string(),
        }))
        .await
        .expect("freeze")
        .into_inner()
        .machine_id;

    fake.move_machine(MoveMachineSpec {
        machine_id: mid.clone(),
        to_worker: Some("fake-worker-2".to_string()),
        max_downtime: Some(Duration::from_millis(50)),
    })
    .await
    .expect("move");

    // Boundary B: Destination crashes AFTER persisting Adopting(2, token) and BEFORE updating Virtax labels.
    let (_sbx_b, ctr_b) = create_adopt_pod(
        &svc_b,
        &dir_b.path().display().to_string(),
        "pod-b",
        TEST_IMAGE,
        &mid,
        "tok-crash",
        2,
    )
    .await;

    fake.set_faults(FaultConfig {
        fail_update_labels: Some("simulated crash before label update".to_string()),
        ..Default::default()
    })
    .await;
    assert!(
        svc_b
            .start_container(Request::new(StartContainerRequest {
                container_id: ctr_b.clone(),
            }))
            .await
            .is_err()
    );
    let persisted_b = store_b.load().expect("load b");
    assert!(matches!(
        persisted_b.containers[&ctr_b].ownership,
        OwnershipState::Adopting { epoch: 2, .. }
    ));

    fake.set_faults(FaultConfig::default()).await;
    let (store_b2, svc_b2) = restart_service(&fake, &dir_b, "node-b", "fake-worker-2").await;
    let recovered_b = store_b2.load().expect("load b2");
    assert_eq!(
        recovered_b.containers[&ctr_b].ownership,
        OwnershipState::Owned { epoch: 2 }
    );
    assert_eq!(
        recovered_b.containers[&ctr_b].phase,
        ContainerPhase::Running
    );
    let m_after_b = fake.get_machine(&mid).await.expect("machine");
    assert_eq!(
        m_after_b.labels.get(LABEL_NODE).map(String::as_str),
        Some("node-b")
    );
    assert_eq!(
        m_after_b.labels.get(LABEL_OWNER_EPOCH).map(String::as_str),
        Some("2")
    );
    assert!(!m_after_b.labels.contains_key(LABEL_MIGRATION_TOKEN));

    // Boundary C: Destination crashes AFTER Virtax labels updated to node-b/epoch=2, BEFORE persisting Owned(2).
    let mut state_c = store_b2.load().expect("load c");
    state_c.containers.get_mut(&ctr_b).expect("ctr_b").ownership = OwnershipState::Adopting {
        epoch: 2,
        token: "tok-crash".to_string(),
    };
    state_c.containers.get_mut(&ctr_b).expect("ctr_b").phase = ContainerPhase::Created;
    store_b2.save(&state_c).expect("save c");
    drop(svc_b2);

    let (store_b3, _svc_b3) = restart_service(&fake, &dir_b, "node-b", "fake-worker-2").await;
    let recovered_c = store_b3.load().expect("load c recovered");
    assert_eq!(
        recovered_c.containers[&ctr_b].ownership,
        OwnershipState::Owned { epoch: 2 }
    );
    assert_eq!(
        recovered_c.containers[&ctr_b].phase,
        ContainerPhase::Running
    );

    // Boundary A: Source restarts while FrozenForMove after VM moved and labels flipped to node-b/epoch=2.
    // Phase 6 hardening self-heals FrozenForMove(1) -> Relinquished(2) when destination already owns epoch 2.
    fake.clear_call_history().await;
    let (store_a2, svc_a2) = restart_service(&fake, &dir_a, "node-a", "fake-worker-1").await;
    let src_after_restart = store_a2.load().expect("load a2");
    assert_eq!(
        src_after_restart.containers[&ctr_a].phase,
        ContainerPhase::Running
    );
    assert!(matches!(
        src_after_restart.containers[&ctr_a].ownership,
        OwnershipState::Relinquished { epoch: 2, .. }
    ));
    assert!(fake.stop_calls().await.is_empty());
    assert!(fake.remove_machine_calls().await.is_empty());
    assert!(fake.remove_disk_calls().await.is_empty());

    // Idempotent RelinquishOwnership replay completes handoff.
    svc_a2
        .relinquish_ownership(Request::new(RelinquishOwnershipRequest {
            container_id: ctr_a.clone(),
            new_epoch: 2,
            token: "tok-crash".to_string(),
        }))
        .await
        .expect("relinquish first");
    svc_a2
        .relinquish_ownership(Request::new(RelinquishOwnershipRequest {
            container_id: ctr_a,
            new_epoch: 2,
            token: "tok-crash".to_string(),
        }))
        .await
        .expect("relinquish idempotent replay");

    // Boundary D: Move called off -> UnfreezeMove restores Owned(1) and allows normal teardown.
    let fake_d = FakeVirtaxBackend::new();
    let dir_d = tempfile::tempdir().expect("tempdir d");
    let (_store_d, svc_d) = make_service(&fake_d, &dir_d, "node-a", "fake-worker-1");
    let (_sbx_d, ctr_d) = pull_and_start_pod(
        &svc_d,
        &dir_d.path().display().to_string(),
        "pod-d",
        TEST_IMAGE,
    )
    .await;
    let mid_d = svc_d
        .freeze_for_move(Request::new(FreezeForMoveRequest {
            container_id: ctr_d.clone(),
            expected_epoch: 1,
            token: "tok-calloff".to_string(),
            to_worker: "fake-worker-2".to_string(),
        }))
        .await
        .expect("freeze d")
        .into_inner()
        .machine_id;

    fake_d
        .set_faults(FaultConfig {
            fail_move_called_off: Some("dirty rate too high".to_string()),
            ..Default::default()
        })
        .await;
    assert!(
        fake_d
            .move_machine(MoveMachineSpec {
                machine_id: mid_d.clone(),
                to_worker: Some("fake-worker-2".to_string()),
                max_downtime: Some(Duration::from_millis(10)),
            })
            .await
            .is_err()
    );

    svc_d
        .unfreeze_move(Request::new(UnfreezeMoveRequest {
            container_id: ctr_d.clone(),
            expected_epoch: 1,
            token: "tok-calloff".to_string(),
        }))
        .await
        .expect("unfreeze");
    let m_d = fake_d.get_machine(&mid_d).await.expect("machine d");
    assert!(!m_d.labels.contains_key(LABEL_MIGRATION_TOKEN));
    svc_d
        .stop_container(Request::new(StopContainerRequest {
            container_id: ctr_d,
            timeout: 0,
        }))
        .await
        .expect("normal stop after unfreeze");
}

#[tokio::test]
async fn test_adoption_rejects_wrong_token_stale_epoch_wrong_worker_and_image_mismatch() {
    let fake = FakeVirtaxBackend::new();
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let dir_b = tempfile::tempdir().expect("tempdir b");
    let dir_a2 = tempfile::tempdir().expect("tempdir a2");
    let (_store_a, svc_a) = make_service(&fake, &dir_a, "node-a", "fake-worker-1");
    let (_store_b, svc_b) = make_service(&fake, &dir_b, "node-b", "fake-worker-2");
    let (_store_a2, svc_wrong_worker) = make_service(&fake, &dir_a2, "node-c", "fake-worker-1");

    let (_sbx_a, ctr_a) = pull_and_start_pod(
        &svc_a,
        &dir_a.path().display().to_string(),
        "pod-a",
        TEST_IMAGE,
    )
    .await;
    let mid = svc_a
        .freeze_for_move(Request::new(FreezeForMoveRequest {
            container_id: ctr_a,
            expected_epoch: 1,
            token: "tok-good".to_string(),
            to_worker: "fake-worker-2".to_string(),
        }))
        .await
        .expect("freeze")
        .into_inner()
        .machine_id;
    fake.move_machine(MoveMachineSpec {
        machine_id: mid.clone(),
        to_worker: Some("fake-worker-2".to_string()),
        max_downtime: Some(Duration::from_millis(50)),
    })
    .await
    .expect("move");

    // Partial adoption annotations rejected.
    let partial = HashMap::from([(ADOPT_MACHINE_ANNOTATION.to_string(), mid.clone())]);
    assert_eq!(
        svc_b
            .run_pod_sandbox(Request::new(RunPodSandboxRequest {
                config: Some(sbx_config(
                    "pod-partial",
                    &dir_b.path().display().to_string(),
                    partial
                )),
                runtime_handler: "vessi".to_string(),
            }))
            .await
            .expect_err("partial adopt rejected")
            .code(),
        Code::InvalidArgument
    );

    // Combined restore + adopt annotations rejected.
    let mut combined = adopt_annotations(&mid, "tok-good", 2);
    combined.insert(RESTORE_ANNOTATION.to_string(), "some-ckpt".to_string());
    assert_eq!(
        svc_b
            .run_pod_sandbox(Request::new(RunPodSandboxRequest {
                config: Some(sbx_config(
                    "pod-combined",
                    &dir_b.path().display().to_string(),
                    combined
                )),
                runtime_handler: "vessi".to_string(),
            }))
            .await
            .expect_err("combined rejected")
            .code(),
        Code::InvalidArgument
    );

    // Image mismatch rejected in CreateContainer.
    let sbx_img = svc_b
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config(
                "pod-img",
                &dir_b.path().display().to_string(),
                adopt_annotations(&mid, "tok-good", 2),
            )),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("sbx_img")
        .into_inner()
        .pod_sandbox_id;
    assert_eq!(
        svc_b
            .create_container(Request::new(CreateContainerRequest {
                pod_sandbox_id: sbx_img,
                config: Some(ctr_config(
                    "app",
                    "docker.io/library/alpine:3.20",
                    "app.log"
                )),
                sandbox_config: None,
            }))
            .await
            .expect_err("image mismatch rejected")
            .code(),
        Code::FailedPrecondition
    );

    // Wrong worker rejected in StartContainer.
    let (_sbx_w, ctr_w) = create_adopt_pod(
        &svc_wrong_worker,
        &dir_a2.path().display().to_string(),
        "pod-wrong-worker",
        TEST_IMAGE,
        &mid,
        "tok-good",
        2,
    )
    .await;
    assert_eq!(
        svc_wrong_worker
            .start_container(Request::new(StartContainerRequest {
                container_id: ctr_w,
            }))
            .await
            .expect_err("wrong worker rejected")
            .code(),
        Code::FailedPrecondition
    );

    // Wrong token rejected in StartContainer (use a fresh daemon dir so machine isn't already reserved).
    let dir_b_tok = tempfile::tempdir().expect("tempdir b tok");
    let (_s, svc_tok) = make_service(&fake, &dir_b_tok, "node-b-tok", "fake-worker-2");
    let (_sbx_tok, ctr_tok) = create_adopt_pod(
        &svc_tok,
        &dir_b_tok.path().display().to_string(),
        "pod-bad-tok",
        TEST_IMAGE,
        &mid,
        "tok-wrong",
        2,
    )
    .await;
    assert_eq!(
        svc_tok
            .start_container(Request::new(StartContainerRequest {
                container_id: ctr_tok,
            }))
            .await
            .expect_err("wrong token rejected")
            .code(),
        Code::FailedPrecondition
    );

    // Stale epoch rejected in StartContainer.
    let dir_b_ep = tempfile::tempdir().expect("tempdir b ep");
    let (_s, svc_ep) = make_service(&fake, &dir_b_ep, "node-b-ep", "fake-worker-2");
    let (_sbx_ep, ctr_ep) = create_adopt_pod(
        &svc_ep,
        &dir_b_ep.path().display().to_string(),
        "pod-stale-ep",
        TEST_IMAGE,
        &mid,
        "tok-good",
        3,
    )
    .await;
    assert_eq!(
        svc_ep
            .start_container(Request::new(StartContainerRequest {
                container_id: ctr_ep,
            }))
            .await
            .expect_err("stale epoch rejected")
            .code(),
        Code::FailedPrecondition
    );

    // Successful adoption followed by double-adoption attempt rejected.
    let dir_b_ok = tempfile::tempdir().expect("tempdir b ok");
    let (_s, svc_ok) = make_service(&fake, &dir_b_ok, "node-b-ok", "fake-worker-2");
    let (_sbx_ok, ctr_ok) = create_adopt_pod(
        &svc_ok,
        &dir_b_ok.path().display().to_string(),
        "pod-ok",
        TEST_IMAGE,
        &mid,
        "tok-good",
        2,
    )
    .await;
    svc_ok
        .start_container(Request::new(StartContainerRequest {
            container_id: ctr_ok,
        }))
        .await
        .expect("valid adoption");

    let dir_b_dup = tempfile::tempdir().expect("tempdir b dup");
    let (_s, svc_dup) = make_service(&fake, &dir_b_dup, "node-b-dup", "fake-worker-2");
    let (_sbx_dup, ctr_dup) = create_adopt_pod(
        &svc_dup,
        &dir_b_dup.path().display().to_string(),
        "pod-dup",
        TEST_IMAGE,
        &mid,
        "tok-good",
        2,
    )
    .await;
    assert_eq!(
        svc_dup
            .start_container(Request::new(StartContainerRequest {
                container_id: ctr_dup,
            }))
            .await
            .expect_err("double adoption rejected")
            .code(),
        Code::FailedPrecondition
    );

    // Sanity check Virtax still has expected image label preserved.
    let m = fake.get_machine(&mid).await.expect("machine");
    assert_eq!(
        m.labels.get(LABEL_IMAGE_REF).map(String::as_str),
        Some(TEST_IMAGE)
    );
}

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tonic::Request;
use vessi_backend::{ExecResult, FakeVirtaxBackend, LogLine, LogStreamKind, MachineEnded};
use vessi_core::state::StateStore;
use vessi_core::{LABEL_CONTAINER_ID, LABEL_MANAGED, LABEL_NODE, RESTORE_ANNOTATION};
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;
use vessi_daemon::reconcile::reconcile_on_startup;
use vessi_daemon::service::VessiService;

fn setup(
    node_name: &str,
) -> (
    tempfile::TempDir,
    FakeVirtaxBackend,
    Arc<StateStore>,
    VessiService,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = FakeVirtaxBackend::new();
    let backend: Arc<dyn vessi_backend::VirtaxBackend> = Arc::new(fake.clone());
    let store = Arc::new(StateStore::new(dir.path()));
    let svc = VessiService::new(
        backend,
        store.clone(),
        store.load().expect("initial load"),
        node_name,
        "vessi-test-net",
    );
    (dir, fake, store, svc)
}

fn sbx_config(name: &str, log_dir: &str) -> PodSandboxConfig {
    PodSandboxConfig {
        metadata: Some(PodSandboxMetadata {
            name: name.to_string(),
            namespace: "default".to_string(),
            uid: format!("uid-{name}"),
            attempt: 0,
        }),
        log_directory: log_dir.to_string(),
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

async fn pull(svc: &VessiService, image: &str) -> String {
    svc.pull_image(Request::new(PullImageRequest {
        image: Some(ImageSpec {
            image: image.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }))
    .await
    .expect("pull_image")
    .into_inner()
    .image_ref
}

#[tokio::test]
async fn test_r2_r3_lifecycle_20_cycles_no_leaks() {
    let (dir, fake, _store, svc) = setup("node-1");
    let image_ref = "docker.io/library/busybox:1.37";
    let _img_id = pull(&svc, image_ref).await;

    for i in 0..20 {
        let sbx_id = svc
            .run_pod_sandbox(Request::new(RunPodSandboxRequest {
                config: Some(sbx_config(
                    &format!("pod-{i}"),
                    &dir.path().display().to_string(),
                )),
                runtime_handler: "vessi".to_string(),
            }))
            .await
            .expect("run_pod_sandbox")
            .into_inner()
            .pod_sandbox_id;

        let ctr_id = svc
            .create_container(Request::new(CreateContainerRequest {
                pod_sandbox_id: sbx_id.clone(),
                config: Some(ctr_config("app", image_ref, &format!("app-{i}.log"))),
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

        assert_eq!(fake.machine_count().await, 1);

        let sbx_status = svc
            .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
                pod_sandbox_id: sbx_id.clone(),
                verbose: false,
            }))
            .await
            .expect("pod_sandbox_status")
            .into_inner()
            .status
            .expect("status");
        assert!(
            sbx_status
                .network
                .as_ref()
                .is_some_and(|n| !n.ip.is_empty())
        );

        let ctr_status = svc
            .container_status(Request::new(ContainerStatusRequest {
                container_id: ctr_id.clone(),
                verbose: false,
            }))
            .await
            .expect("container_status")
            .into_inner()
            .status
            .expect("status");
        assert_eq!(ctr_status.state, ContainerState::ContainerRunning as i32);

        svc.stop_container(Request::new(StopContainerRequest {
            container_id: ctr_id.clone(),
            timeout: 0,
        }))
        .await
        .expect("stop_container");

        svc.remove_container(Request::new(RemoveContainerRequest {
            container_id: ctr_id,
        }))
        .await
        .expect("remove_container");

        svc.stop_pod_sandbox(Request::new(StopPodSandboxRequest {
            pod_sandbox_id: sbx_id.clone(),
        }))
        .await
        .expect("stop_pod_sandbox");

        svc.remove_pod_sandbox(Request::new(RemovePodSandboxRequest {
            pod_sandbox_id: sbx_id,
        }))
        .await
        .expect("remove_pod_sandbox");

        assert_eq!(fake.machine_count().await, 0);
        // Only the 1 shared base image disk remains after each cycle.
        assert_eq!(fake.disk_count().await, 1);
    }
}

#[tokio::test]
async fn test_r4_r5_logs_reopen_exec_sync_and_exit_codes() {
    let (dir, fake, store, svc) = setup("node-1");
    let image_ref = "docker.io/library/busybox:1.37";
    let _ = pull(&svc, image_ref).await;

    for expected_code in [0, 7] {
        let log_file = dir.path().join(format!("ctr-{expected_code}.log"));
        let sbx_id = svc
            .run_pod_sandbox(Request::new(RunPodSandboxRequest {
                config: Some(sbx_config(
                    &format!("pod-exit-{expected_code}"),
                    &dir.path().display().to_string(),
                )),
                runtime_handler: String::new(),
            }))
            .await
            .expect("run_pod_sandbox")
            .into_inner()
            .pod_sandbox_id;

        let ctr_id = svc
            .create_container(Request::new(CreateContainerRequest {
                pod_sandbox_id: sbx_id.clone(),
                config: Some(ctr_config(
                    "app",
                    image_ref,
                    &format!("ctr-{expected_code}.log"),
                )),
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

        let machine_id = store
            .load()
            .expect("load state")
            .containers
            .get(&ctr_id)
            .expect("ctr")
            .machine_id
            .clone()
            .expect("machine_id");

        fake.set_exec_result(
            &machine_id,
            ExecResult {
                stdout: b"probe-ok\n".to_vec(),
                stderr: b"warn\n".to_vec(),
                exit_code: 0,
            },
        )
        .await;
        fake.set_logs(
            &machine_id,
            vec![LogLine {
                at: Some(SystemTime::now()),
                stream: LogStreamKind::Stdout,
                line: format!("EXIT_LINE_{expected_code}"),
            }],
        )
        .await;

        let exec_res = svc
            .exec_sync(Request::new(ExecSyncRequest {
                container_id: ctr_id.clone(),
                cmd: vec!["true".to_string()],
                timeout: 5,
            }))
            .await
            .expect("exec_sync")
            .into_inner();
        assert_eq!(exec_res.stdout, b"probe-ok\n");
        assert_eq!(exec_res.stderr, b"warn\n");
        assert_eq!(exec_res.exit_code, 0);

        svc.reopen_container_log(Request::new(ReopenContainerLogRequest {
            container_id: ctr_id.clone(),
        }))
        .await
        .expect("reopen_container_log");

        // Wait briefly for log pump to flush the initial fake log line.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(log_file.exists());
        let content = fs::read_to_string(&log_file).expect("read log");
        assert!(content.contains(" stdout F "));

        fake.simulate_exit(&machine_id, MachineEnded::Code(expected_code))
            .await
            .expect("simulate_exit");

        // Wait for background exit watcher to persist Exited status.
        let mut got_code = None;
        for _ in 0..40 {
            let st = svc
                .container_status(Request::new(ContainerStatusRequest {
                    container_id: ctr_id.clone(),
                    verbose: false,
                }))
                .await
                .expect("container_status")
                .into_inner()
                .status
                .expect("status");
            if st.state == ContainerState::ContainerExited as i32 {
                got_code = Some(st.exit_code);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(got_code, Some(expected_code));

        svc.remove_pod_sandbox(Request::new(RemovePodSandboxRequest {
            pod_sandbox_id: sbx_id,
        }))
        .await
        .expect("remove_pod_sandbox");
    }
}

#[tokio::test]
async fn test_r6_restart_recovery_and_orphan_cleanup() {
    let (dir, fake, store, svc1) = setup("node-r6");
    let image_ref = "docker.io/library/busybox:1.37";
    let _ = pull(&svc1, image_ref).await;

    let sbx_id = svc1
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config("keep-me", &dir.path().display().to_string())),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox")
        .into_inner()
        .pod_sandbox_id;

    let ctr_id = svc1
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id.clone(),
            config: Some(ctr_config("app", image_ref, "app.log")),
            sandbox_config: None,
        }))
        .await
        .expect("create_container")
        .into_inner()
        .container_id;

    svc1.start_container(Request::new(StartContainerRequest {
        container_id: ctr_id.clone(),
    }))
    .await
    .expect("start_container");

    // Inject an orphan machine and orphan disk for the same node.
    let mut orphan_labels = BTreeMap::new();
    orphan_labels.insert(LABEL_MANAGED.to_string(), "true".to_string());
    orphan_labels.insert(LABEL_NODE.to_string(), "node-r6".to_string());
    orphan_labels.insert(LABEL_CONTAINER_ID.to_string(), "ctr-orphan".to_string());
    fake.insert_orphan_machine(
        "mch_orphan",
        "vessi-ctr-orphan",
        orphan_labels.clone(),
        None,
    )
    .await;
    fake.insert_orphan_disk("dsk_orphan", "vessi-ctr-orphan-disk", orphan_labels)
        .await;

    assert_eq!(fake.machine_count().await, 2);

    // Simulate daemon restart by loading state from disk and running reconcile.
    drop(svc1);
    let backend: Arc<dyn vessi_backend::VirtaxBackend> = Arc::new(fake.clone());
    let mut reloaded = store.load().expect("reload state");
    reconcile_on_startup(&backend, &store, &mut reloaded, "node-r6", "vessi-test-net")
        .await
        .expect("reconcile");

    let svc2 = VessiService::new(backend, store, reloaded, "node-r6", "vessi-test-net");
    assert_eq!(fake.machine_count().await, 1);
    // 1 base image disk + 1 active container boot disk; orphan disk cleaned up.
    assert_eq!(fake.disk_count().await, 2);

    let st = svc2
        .container_status(Request::new(ContainerStatusRequest {
            container_id: ctr_id,
            verbose: false,
        }))
        .await
        .expect("status after restart")
        .into_inner()
        .status
        .expect("status");
    assert_eq!(st.state, ContainerState::ContainerRunning as i32);
}

#[tokio::test]
async fn test_r12_bad_restore_annotation_rejected() {
    let (_dir, fake, _store, svc) = setup("node-1");
    let mut cfg = sbx_config("bad-restore", "");
    cfg.annotations = HashMap::from([(RESTORE_ANNOTATION.to_string(), "missing-ckpt".to_string())]);

    let err = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(cfg),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect_err("must fail on missing checkpoint");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(fake.machine_count().await, 0);

    let list = svc
        .list_pod_sandbox(Request::new(ListPodSandboxRequest { filter: None }))
        .await
        .expect("list")
        .into_inner();
    assert!(list.items.is_empty());
}

#[tokio::test]
async fn test_r14_out_of_scope_rejected_via_cri() {
    let (_dir, _fake, _store, svc) = setup("node-1");
    let image_ref = "docker.io/library/busybox:1.37";
    let _ = pull(&svc, image_ref).await;

    // Unknown runtime handler.
    assert_eq!(
        svc.run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config("bad-handler", "")),
            runtime_handler: "runc".to_string(),
        }))
        .await
        .expect_err("unknown handler")
        .code(),
        tonic::Code::InvalidArgument
    );

    // Host network.
    let mut host_net = sbx_config("host-net", "");
    host_net.linux = Some(LinuxPodSandboxConfig {
        security_context: Some(LinuxSandboxSecurityContext {
            namespace_options: Some(NamespaceOption {
                network: NamespaceMode::Node as i32,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(
        svc.run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(host_net),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect_err("host network")
        .code(),
        tonic::Code::InvalidArgument
    );

    // Host port.
    let mut host_port = sbx_config("host-port", "");
    host_port.port_mappings.push(PortMapping {
        host_port: 8080,
        container_port: 80,
        ..Default::default()
    });
    assert_eq!(
        svc.run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(host_port),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect_err("host port")
        .code(),
        tonic::Code::InvalidArgument
    );

    // Valid sandbox for mount & multi-container checks.
    let sbx_id = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config("single", "")),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("valid sandbox")
        .into_inner()
        .pod_sandbox_id;

    // Volume/mount rejected.
    let mut with_mount = ctr_config("c1", image_ref, "");
    with_mount.mounts.push(Mount {
        container_path: "/var/run/secrets".to_string(),
        ..Default::default()
    });
    assert_eq!(
        svc.create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id.clone(),
            config: Some(with_mount),
            sandbox_config: None,
        }))
        .await
        .expect_err("mount")
        .code(),
        tonic::Code::InvalidArgument
    );

    // First container allowed, second container rejected.
    svc.create_container(Request::new(CreateContainerRequest {
        pod_sandbox_id: sbx_id.clone(),
        config: Some(ctr_config("c1", image_ref, "")),
        sandbox_config: None,
    }))
    .await
    .expect("first container");

    assert_eq!(
        svc.create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id,
            config: Some(ctr_config("c2", image_ref, "")),
            sandbox_config: None,
        }))
        .await
        .expect_err("second container")
        .code(),
        tonic::Code::InvalidArgument
    );
}

#[tokio::test]
async fn test_r15_idempotency_repeated_calls() {
    let (_dir, fake, _store, svc) = setup("node-1");
    let image_ref = "docker.io/library/busybox:1.37";
    let img1 = pull(&svc, image_ref).await;
    let img2 = pull(&svc, image_ref).await;
    assert_eq!(img1, img2);

    let sbx_id = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config("idem", "")),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox")
        .into_inner()
        .pod_sandbox_id;

    let ctr_id = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id.clone(),
            config: Some(ctr_config("app", image_ref, "")),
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

    // Repeated StopContainer succeeds, including on an unknown container ID.
    for _ in 0..2 {
        svc.stop_container(Request::new(StopContainerRequest {
            container_id: ctr_id.clone(),
            timeout: 0,
        }))
        .await
        .expect("stop_container");
    }
    svc.stop_container(Request::new(StopContainerRequest {
        container_id: "ctr-does-not-exist".to_string(),
        timeout: 0,
    }))
    .await
    .expect("stop unknown container must be idempotent");

    // Duplicate PodSandbox metadata is rejected while sandbox exists.
    assert_eq!(
        svc.run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(sbx_config("idem", "")),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect_err("duplicate sandbox metadata must fail")
        .code(),
        tonic::Code::AlreadyExists
    );

    // Repeated RemoveContainer succeeds.
    for _ in 0..2 {
        svc.remove_container(Request::new(RemoveContainerRequest {
            container_id: ctr_id.clone(),
        }))
        .await
        .expect("remove_container");
    }

    // Repeated StopPodSandbox and RemovePodSandbox succeed.
    for _ in 0..2 {
        svc.stop_pod_sandbox(Request::new(StopPodSandboxRequest {
            pod_sandbox_id: sbx_id.clone(),
        }))
        .await
        .expect("stop_pod_sandbox");
    }
    for _ in 0..2 {
        svc.remove_pod_sandbox(Request::new(RemovePodSandboxRequest {
            pod_sandbox_id: sbx_id.clone(),
        }))
        .await
        .expect("remove_pod_sandbox");
    }

    // Repeated RemoveImage succeeds.
    for _ in 0..2 {
        svc.remove_image(Request::new(RemoveImageRequest {
            image: Some(ImageSpec {
                image: image_ref.to_string(),
                ..Default::default()
            }),
        }))
        .await
        .expect("remove_image");
    }

    assert_eq!(fake.machine_count().await, 0);
    assert_eq!(fake.disk_count().await, 0);
}

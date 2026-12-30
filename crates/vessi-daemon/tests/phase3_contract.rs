use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use tonic::{Code, Request};
use vessi_backend::fake::FaultConfig;
use vessi_backend::{FakeVirtaxBackend, VirtaxBackend};
use vessi_core::RESTORE_ANNOTATION;
use vessi_core::checkpoint::{MANIFEST_FILENAME, read_manifest};
use vessi_core::state::StateStore;
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;
use vessi_daemon::service::VessiService;

fn setup() -> (
    tempfile::TempDir,
    FakeVirtaxBackend,
    Arc<StateStore>,
    VessiService,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let fake = FakeVirtaxBackend::new();
    let backend: Arc<dyn VirtaxBackend> = Arc::new(fake.clone());
    let store = Arc::new(StateStore::new(dir.path()));
    let svc = VessiService::new(
        backend,
        store.clone(),
        store.load().expect("initial load"),
        "node-1",
        "vessi-test-net",
    );
    (dir, fake, store, svc)
}

fn sbx_config(name: &str) -> PodSandboxConfig {
    PodSandboxConfig {
        metadata: Some(PodSandboxMetadata {
            name: name.to_string(),
            namespace: "default".to_string(),
            uid: format!("uid-{name}"),
            attempt: 0,
        }),
        ..Default::default()
    }
}

fn base_ctr_config(name: &str, image: &str) -> ContainerConfig {
    ContainerConfig {
        metadata: Some(ContainerMetadata {
            name: name.to_string(),
            attempt: 0,
        }),
        image: Some(ImageSpec {
            image: image.to_string(),
            ..Default::default()
        }),
        command: vec!["/app".to_string()],
        args: vec!["--port=8080".to_string()],
        working_dir: "/srv".to_string(),
        envs: vec![KeyValue {
            key: "SECRET_TOKEN".to_string(),
            value: b"super-secret-value".to_vec(),
        }],
        linux: Some(LinuxContainerConfig {
            resources: Some(LinuxContainerResources {
                cpu_period: 100_000,
                cpu_quota: 100_000,
                memory_limit_in_bytes: 512 * 1024 * 1024,
                ..Default::default()
            }),
            security_context: Some(LinuxContainerSecurityContext {
                run_as_user: Some(Int64Value { value: 1000 }),
                ..Default::default()
            }),
        }),
        ..Default::default()
    }
}

async fn start_sample_pod(svc: &VessiService, name: &str, image: &str) -> (String, String) {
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
            config: Some(sbx_config(name)),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox")
        .into_inner()
        .pod_sandbox_id;

    let ctr_id = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_id.clone(),
            config: Some(base_ctr_config("app", image)),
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

#[tokio::test]
async fn test_r7_checkpoint_pod_writes_manifest_and_keeps_pod_running() {
    let (dir, fake, _store, svc) = setup();
    let (sbx_id, ctr_id) = start_sample_pod(&svc, "src-pod", "example.com/demo:1").await;

    let ckpt_dir = dir.path().join("ckpt-r7");
    fs::create_dir_all(&ckpt_dir).expect("mkdir ckpt");

    let mut req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_id,
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![ctr_id.clone()],
        options: HashMap::new(),
    });
    req.set_timeout(Duration::from_secs(10));
    svc.checkpoint_pod(req).await.expect("checkpoint_pod");

    let manifest_path = ckpt_dir.join(MANIFEST_FILENAME);
    assert!(manifest_path.exists());
    let raw = fs::read_to_string(&manifest_path).expect("read raw");
    assert!(!raw.contains("super-secret-value"));

    let manifest = read_manifest(&ckpt_dir).expect("parse manifest");
    assert!(manifest.point_id.starts_with("pnt_"));
    assert_eq!(manifest.container_name, "app");
    assert_eq!(manifest.image_ref, "example.com/demo:1");
    assert_eq!(manifest.command, vec!["/app"]);
    assert_eq!(manifest.args, vec!["--port=8080"]);
    assert_eq!(manifest.workdir, "/srv");
    assert_eq!(manifest.user, "1000");
    assert_eq!(manifest.cpus, 1);
    assert_eq!(manifest.memory_bytes, 512 * 1024 * 1024);
    assert!(manifest.env_hashes.contains_key("SECRET_TOKEN"));

    // Pod must still be running after checkpoint.
    let st = svc
        .container_status(Request::new(ContainerStatusRequest {
            container_id: ctr_id,
            verbose: false,
        }))
        .await
        .expect("status")
        .into_inner()
        .status
        .expect("status");
    assert_eq!(st.state, ContainerState::ContainerRunning as i32);
    assert_eq!(fake.machine_count().await, 1);
}

#[tokio::test]
async fn test_r8_checkpoint_failure_and_deadline_leave_pod_running() {
    let (dir, fake, _store, svc) = setup();
    let (sbx_id, ctr_id) = start_sample_pod(&svc, "src-r8", "example.com/demo:1").await;

    let ckpt_dir = dir.path().join("ckpt-r8");
    fs::create_dir_all(&ckpt_dir).expect("mkdir ckpt");

    // 1. Missing deadline rejected.
    let err = svc
        .checkpoint_pod(Request::new(CheckpointPodRequest {
            pod_sandbox_id: sbx_id.clone(),
            output_path: ckpt_dir.display().to_string(),
            container_ids: vec![ctr_id.clone()],
            options: HashMap::new(),
        }))
        .await
        .expect_err("must require deadline");
    assert_eq!(err.code(), Code::InvalidArgument);

    // 2. Unknown options rejected.
    let mut opt_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_id.clone(),
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![ctr_id.clone()],
        options: HashMap::from([("unknown".to_string(), "1".to_string())]),
    });
    opt_req.set_timeout(Duration::from_secs(5));
    assert_eq!(
        svc.checkpoint_pod(opt_req)
            .await
            .expect_err("must reject unknown option")
            .code(),
        Code::InvalidArgument
    );

    // 3. Injected capture failure leaves output_path empty and pod running.
    fake.set_faults(FaultConfig {
        fail_capture: Some("simulated capture failure".to_string()),
        ..Default::default()
    })
    .await;
    let mut fail_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_id.clone(),
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![ctr_id.clone()],
        options: HashMap::new(),
    });
    fail_req.set_timeout(Duration::from_secs(5));
    assert!(svc.checkpoint_pod(fail_req).await.is_err());
    assert!(ckpt_dir.exists());
    assert_eq!(fs::read_dir(&ckpt_dir).expect("read_dir").count(), 0);

    // 4. Slow capture exceeding caller deadline returns DeadlineExceeded and leaves pod running.
    fake.set_faults(FaultConfig {
        capture_delay: Some(Duration::from_millis(400)),
        ..Default::default()
    })
    .await;
    let mut slow_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_id,
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![ctr_id.clone()],
        options: HashMap::new(),
    });
    slow_req.set_timeout(Duration::from_millis(50));
    assert_eq!(
        svc.checkpoint_pod(slow_req)
            .await
            .expect_err("must timeout")
            .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(fs::read_dir(&ckpt_dir).expect("read_dir").count(), 0);

    let st = svc
        .container_status(Request::new(ContainerStatusRequest {
            container_id: ctr_id,
            verbose: false,
        }))
        .await
        .expect("status")
        .into_inner()
        .status
        .expect("status");
    assert_eq!(st.state, ContainerState::ContainerRunning as i32);
    assert_eq!(fake.machine_count().await, 1);
}

#[tokio::test]
async fn test_r10_restore_pod_contract_created_before_start() {
    let (dir, fake, store, svc) = setup();
    let (sbx_id, ctr_id) = start_sample_pod(&svc, "src-r10", "example.com/demo:1").await;

    let ckpt_dir = dir.path().join("ckpt-r10");
    fs::create_dir_all(&ckpt_dir).expect("mkdir ckpt");
    let mut ckpt_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_id,
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![ctr_id],
        options: HashMap::new(),
    });
    ckpt_req.set_timeout(Duration::from_secs(10));
    svc.checkpoint_pod(ckpt_req).await.expect("checkpoint");
    let before_bytes = fs::read(ckpt_dir.join(MANIFEST_FILENAME)).expect("manifest bytes");

    let mut restore_req = Request::new(RestorePodRequest {
        checkpoint_path: ckpt_dir.display().to_string(),
        config: Some(sbx_config("restored-r10")),
        runtime_handler: "vessi".to_string(),
        options: HashMap::new(),
        container_configs: vec![base_ctr_config("app", "example.com/demo:1")],
    });
    restore_req.set_timeout(Duration::from_secs(10));
    let resp = svc
        .restore_pod(restore_req)
        .await
        .expect("restore_pod")
        .into_inner();
    assert_eq!(resp.restored_containers.len(), 1);
    let restored_cid = resp.restored_containers[0].container_id.clone();

    // Must be CREATED and NO second machine may exist yet.
    assert_eq!(fake.machine_count().await, 1);
    let st = svc
        .container_status(Request::new(ContainerStatusRequest {
            container_id: restored_cid.clone(),
            verbose: false,
        }))
        .await
        .expect("status")
        .into_inner()
        .status
        .expect("status");
    assert_eq!(st.state, ContainerState::ContainerCreated as i32);

    // Checkpoint must not be modified.
    let after_bytes = fs::read(ckpt_dir.join(MANIFEST_FILENAME)).expect("manifest bytes");
    assert_eq!(before_bytes, after_bytes);

    // Starting the container launches the machine from the point.
    svc.start_container(Request::new(StartContainerRequest {
        container_id: restored_cid.clone(),
    }))
    .await
    .expect("start_container");
    assert_eq!(fake.machine_count().await, 2);

    let loaded = store.load().expect("load state");
    let restored_ctr = loaded.containers.get(&restored_cid).expect("ctr");
    let restored_mid = restored_ctr.machine_id.clone().expect("machine_id");
    let machine = fake.get_machine(&restored_mid).await.expect("get_machine");
    assert_eq!(machine.from_point, restored_ctr.from_point_id);
}

#[tokio::test]
async fn test_r11_failed_restore_cleans_up_every_mismatch() {
    let (dir, fake, _store, svc) = setup();
    let (sbx_id, ctr_id) = start_sample_pod(&svc, "src-r11", "example.com/demo:1").await;

    let ckpt_dir = dir.path().join("ckpt-r11");
    fs::create_dir_all(&ckpt_dir).expect("mkdir ckpt");
    let mut ckpt_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: sbx_id,
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![ctr_id],
        options: HashMap::new(),
    });
    ckpt_req.set_timeout(Duration::from_secs(10));
    svc.checkpoint_pod(ckpt_req).await.expect("checkpoint");

    let disks_before = fake.disk_count().await;
    let machines_before = fake.machine_count().await;

    // Missing deadline.
    assert_eq!(
        svc.restore_pod(Request::new(RestorePodRequest {
            checkpoint_path: ckpt_dir.display().to_string(),
            config: Some(sbx_config("bad")),
            runtime_handler: "vessi".to_string(),
            options: HashMap::new(),
            container_configs: vec![base_ctr_config("app", "example.com/demo:1")],
        }))
        .await
        .expect_err("missing deadline")
        .code(),
        Code::InvalidArgument
    );

    // Unknown handler & unknown option.
    for (handler, opts) in [
        ("runc".to_string(), HashMap::new()),
        (
            "vessi".to_string(),
            HashMap::from([("x".to_string(), "y".to_string())]),
        ),
    ] {
        let mut req = Request::new(RestorePodRequest {
            checkpoint_path: ckpt_dir.display().to_string(),
            config: Some(sbx_config("bad")),
            runtime_handler: handler,
            options: opts,
            container_configs: vec![base_ctr_config("app", "example.com/demo:1")],
        });
        req.set_timeout(Duration::from_secs(5));
        assert_eq!(
            svc.restore_pod(req).await.expect_err("must reject").code(),
            Code::InvalidArgument
        );
    }

    // Every spec mismatch.
    let mut cases: Vec<ContainerConfig> = Vec::new();
    let mut c = base_ctr_config("wrong-name", "example.com/demo:1");
    cases.push(c.clone());
    c = base_ctr_config("app", "example.com/demo:2");
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.command = vec!["/other".to_string()];
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.args = vec!["--port=9999".to_string()];
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.working_dir = "/tmp".to_string();
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.envs = vec![KeyValue {
        key: "SECRET_TOKEN".to_string(),
        value: b"different".to_vec(),
    }];
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.linux.as_mut().expect("linux").security_context = Some(LinuxContainerSecurityContext {
        run_as_user: Some(Int64Value { value: 0 }),
        ..Default::default()
    });
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.linux.as_mut().expect("linux").resources = Some(LinuxContainerResources {
        cpu_period: 100_000,
        cpu_quota: 200_000,
        memory_limit_in_bytes: 512 * 1024 * 1024,
        ..Default::default()
    });
    cases.push(c);
    c = base_ctr_config("app", "example.com/demo:1");
    c.linux.as_mut().expect("linux").resources = Some(LinuxContainerResources {
        cpu_period: 100_000,
        cpu_quota: 100_000,
        memory_limit_in_bytes: 1024 * 1024 * 1024,
        ..Default::default()
    });
    cases.push(c);

    for bad_cfg in cases {
        let mut req = Request::new(RestorePodRequest {
            checkpoint_path: ckpt_dir.display().to_string(),
            config: Some(sbx_config("bad")),
            runtime_handler: "vessi".to_string(),
            options: HashMap::new(),
            container_configs: vec![bad_cfg],
        });
        req.set_timeout(Duration::from_secs(5));
        assert_eq!(
            svc.restore_pod(req)
                .await
                .expect_err("mismatch must fail")
                .code(),
            Code::InvalidArgument
        );
    }

    // Disk copy failure leaves nothing behind.
    fake.set_faults(FaultConfig {
        fail_copy_disk: Some("copy boom".to_string()),
        ..Default::default()
    })
    .await;
    let mut copy_fail_req = Request::new(RestorePodRequest {
        checkpoint_path: ckpt_dir.display().to_string(),
        config: Some(sbx_config("bad")),
        runtime_handler: "vessi".to_string(),
        options: HashMap::new(),
        container_configs: vec![base_ctr_config("app", "example.com/demo:1")],
    });
    copy_fail_req.set_timeout(Duration::from_secs(5));
    assert!(svc.restore_pod(copy_fail_req).await.is_err());

    assert_eq!(fake.disk_count().await, disks_before);
    assert_eq!(fake.machine_count().await, machines_before);
    assert_eq!(
        svc.list_pod_sandbox(Request::new(ListPodSandboxRequest { filter: None }))
            .await
            .expect("list")
            .into_inner()
            .items
            .len(),
        1
    );
}

#[tokio::test]
async fn test_r12_r13_annotation_restore_distinct_identity_and_no_cold_boot() {
    let (_dir, fake, store, svc) = setup();
    let (src_sbx, src_ctr) = start_sample_pod(&svc, "src-r13", "example.com/demo:1").await;

    let ckpt_dir = store.checkpoints_dir().join("warm1");
    fs::create_dir_all(&ckpt_dir).expect("mkdir ckpt");
    let mut ckpt_req = Request::new(CheckpointPodRequest {
        pod_sandbox_id: src_sbx.clone(),
        output_path: ckpt_dir.display().to_string(),
        container_ids: vec![src_ctr.clone()],
        options: HashMap::new(),
    });
    ckpt_req.set_timeout(Duration::from_secs(10));
    svc.checkpoint_pod(ckpt_req).await.expect("checkpoint");

    // Annotation-based restore: valid spec succeeds with distinct machine ID & IP.
    let mut annotated_sbx = sbx_config("warm-pod-2");
    annotated_sbx.annotations =
        HashMap::from([(RESTORE_ANNOTATION.to_string(), "warm1".to_string())]);
    let sbx2 = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(annotated_sbx.clone()),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox")
        .into_inner()
        .pod_sandbox_id;

    let ctr2 = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx2.clone(),
            config: Some(base_ctr_config("app", "example.com/demo:1")),
            sandbox_config: None,
        }))
        .await
        .expect("create_container")
        .into_inner()
        .container_id;

    svc.start_container(Request::new(StartContainerRequest {
        container_id: ctr2.clone(),
    }))
    .await
    .expect("start_container");

    let st1 = svc
        .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
            pod_sandbox_id: src_sbx,
            verbose: false,
        }))
        .await
        .expect("st1")
        .into_inner()
        .status
        .expect("status");
    let st2 = svc
        .pod_sandbox_status(Request::new(PodSandboxStatusRequest {
            pod_sandbox_id: sbx2,
            verbose: false,
        }))
        .await
        .expect("st2")
        .into_inner()
        .status
        .expect("status");

    let ip1 = st1.network.expect("net1").ip;
    let ip2 = st2.network.expect("net2").ip;
    assert_ne!(ip1, ip2);

    let loaded = store.load().expect("load state");
    let m1 = loaded
        .containers
        .get(&src_ctr)
        .expect("c1")
        .machine_id
        .clone()
        .expect("m1");
    let c2 = loaded.containers.get(&ctr2).expect("c2");
    let m2 = c2.machine_id.clone().expect("m2");
    assert_ne!(m1, m2);
    assert!(c2.from_point_id.is_some());
    assert_eq!(fake.machine_count().await, 2);

    // Kubelet passes the pulled image_id (disk ID) rather than the tag in CreateContainer.
    let pulled_disk_id = loaded
        .images
        .keys()
        .next()
        .expect("pulled image id")
        .clone();
    let mut disk_sbx = annotated_sbx.clone();
    disk_sbx.metadata = Some(PodSandboxMetadata {
        name: "warm-pod-disk".to_string(),
        namespace: "default".to_string(),
        uid: "uid-warm-pod-disk".to_string(),
        attempt: 0,
    });
    let sbx_disk = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(disk_sbx),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox disk_id")
        .into_inner()
        .pod_sandbox_id;
    let ctr_disk = svc
        .create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx_disk,
            config: Some(base_ctr_config("app", &pulled_disk_id)),
            sandbox_config: None,
        }))
        .await
        .expect("create_container with pulled disk id must resolve image_ref")
        .into_inner()
        .container_id;
    svc.remove_container(Request::new(RemoveContainerRequest {
        container_id: ctr_disk,
    }))
    .await
    .expect("cleanup disk_id ctr");

    // Mismatched container config on annotated pod fails cleanly — NO cold boot.
    let mut bad_sbx = annotated_sbx;
    bad_sbx.metadata = Some(PodSandboxMetadata {
        name: "warm-pod-bad".to_string(),
        namespace: "default".to_string(),
        uid: "uid-warm-pod-bad".to_string(),
        attempt: 0,
    });
    let sbx3 = svc
        .run_pod_sandbox(Request::new(RunPodSandboxRequest {
            config: Some(bad_sbx),
            runtime_handler: "vessi".to_string(),
        }))
        .await
        .expect("run_pod_sandbox")
        .into_inner()
        .pod_sandbox_id;
    let mut bad_ctr = base_ctr_config("app", "example.com/demo:1");
    bad_ctr.args = vec!["--tampered".to_string()];
    assert_eq!(
        svc.create_container(Request::new(CreateContainerRequest {
            pod_sandbox_id: sbx3,
            config: Some(bad_ctr),
            sandbox_config: None,
        }))
        .await
        .expect_err("must reject mismatch without cold boot")
        .code(),
        Code::FailedPrecondition
    );
    assert_eq!(fake.machine_count().await, 2);
}

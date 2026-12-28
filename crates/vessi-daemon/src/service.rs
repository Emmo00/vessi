use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::Mutex;
use tokio_stream::Stream;
use tonic::{Request, Response, Status};
use vessi_backend::VirtaxBackend;
use vessi_core::state::{StateStore, VessiState};
use vessi_core::{CRI_API_VERSION, RUNTIME_NAME, RUNTIME_VERSION};
use vessi_cri::runtime::v1::image_service_server::ImageService;
use vessi_cri::runtime::v1::runtime_service_server::RuntimeService;
use vessi_cri::runtime::v1::*;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Minimal CRI v1.38.0 server suitable for Spike S5 (kubelet node registration).
/// Full lifecycle, CheckpointPod, and RestorePod RPCs land in Phases 2 and 3.
#[derive(Clone)]
pub struct VessiService {
    _backend: Arc<dyn VirtaxBackend>,
    _store: Arc<StateStore>,
    state: Arc<Mutex<VessiState>>,
}

impl VessiService {
    pub fn new(
        backend: Arc<dyn VirtaxBackend>,
        store: Arc<StateStore>,
        initial: VessiState,
    ) -> Self {
        Self {
            _backend: backend,
            _store: store,
            state: Arc::new(Mutex::new(initial)),
        }
    }
}

#[tonic::async_trait]
impl RuntimeService for VessiService {
    type StreamPodSandboxesStream = BoxStream<StreamPodSandboxesResponse>;
    type StreamContainersStream = BoxStream<StreamContainersResponse>;
    type StreamContainerStatsStream = BoxStream<StreamContainerStatsResponse>;
    type StreamPodSandboxStatsStream = BoxStream<StreamPodSandboxStatsResponse>;
    type GetContainerEventsStream = BoxStream<ContainerEventResponse>;
    type StreamPodSandboxMetricsStream = BoxStream<StreamPodSandboxMetricsResponse>;

    async fn version(
        &self,
        _request: Request<VersionRequest>,
    ) -> Result<Response<VersionResponse>, Status> {
        Ok(Response::new(VersionResponse {
            version: "0.1.0".to_string(),
            runtime_name: RUNTIME_NAME.to_string(),
            runtime_version: RUNTIME_VERSION.to_string(),
            runtime_api_version: CRI_API_VERSION.to_string(),
        }))
    }

    async fn status(
        &self,
        request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let info = if request.into_inner().verbose {
            HashMap::from([(
                "runtime".to_string(),
                serde_json::json!({ "name": RUNTIME_NAME, "version": RUNTIME_VERSION }).to_string(),
            )])
        } else {
            HashMap::new()
        };
        Ok(Response::new(StatusResponse {
            status: Some(RuntimeStatus {
                conditions: vec![
                    RuntimeCondition {
                        r#type: "RuntimeReady".to_string(),
                        status: true,
                        reason: String::new(),
                        message: String::new(),
                    },
                    RuntimeCondition {
                        r#type: "NetworkReady".to_string(),
                        status: true,
                        reason: String::new(),
                        message: String::new(),
                    },
                ],
            }),
            info,
            runtime_handlers: vec![RuntimeHandler {
                name: RUNTIME_NAME.to_string(),
                features: Some(RuntimeHandlerFeatures {
                    recursive_read_only_mounts: false,
                    user_namespaces: false,
                    cgroup_namespaces: false,
                }),
            }],
            features: None,
        }))
    }

    async fn runtime_config(
        &self,
        _request: Request<RuntimeConfigRequest>,
    ) -> Result<Response<RuntimeConfigResponse>, Status> {
        Ok(Response::new(RuntimeConfigResponse { linux: None }))
    }

    async fn update_runtime_config(
        &self,
        _request: Request<UpdateRuntimeConfigRequest>,
    ) -> Result<Response<UpdateRuntimeConfigResponse>, Status> {
        Ok(Response::new(UpdateRuntimeConfigResponse {}))
    }

    async fn list_pod_sandbox(
        &self,
        _request: Request<ListPodSandboxRequest>,
    ) -> Result<Response<ListPodSandboxResponse>, Status> {
        let state = self.state.lock().await;
        let items = state
            .sandboxes
            .values()
            .map(|s| PodSandbox {
                id: s.id.clone(),
                metadata: Some(PodSandboxMetadata {
                    name: s.name.clone(),
                    uid: s.uid.clone(),
                    namespace: s.namespace.clone(),
                    attempt: s.attempt,
                }),
                state: match s.phase {
                    vessi_core::state::SandboxPhase::Ready => PodSandboxState::SandboxReady as i32,
                    vessi_core::state::SandboxPhase::NotReady => {
                        PodSandboxState::SandboxNotready as i32
                    }
                },
                created_at: s.created_at_ns,
                labels: s.labels.clone().into_iter().collect(),
                annotations: s.annotations.clone().into_iter().collect(),
                runtime_handler: RUNTIME_NAME.to_string(),
            })
            .collect();
        Ok(Response::new(ListPodSandboxResponse { items }))
    }

    async fn list_containers(
        &self,
        _request: Request<ListContainersRequest>,
    ) -> Result<Response<ListContainersResponse>, Status> {
        let state = self.state.lock().await;
        let containers = state
            .containers
            .values()
            .map(|c| Container {
                id: c.id.clone(),
                pod_sandbox_id: c.sandbox_id.clone(),
                metadata: Some(ContainerMetadata {
                    name: c.name.clone(),
                    attempt: c.attempt,
                }),
                image: Some(ImageSpec {
                    image: c.image_ref.clone(),
                    ..Default::default()
                }),
                image_ref: c.image_ref.clone(),
                state: match c.phase {
                    vessi_core::state::ContainerPhase::Created => {
                        ContainerState::ContainerCreated as i32
                    }
                    vessi_core::state::ContainerPhase::Running => {
                        ContainerState::ContainerRunning as i32
                    }
                    vessi_core::state::ContainerPhase::Exited => {
                        ContainerState::ContainerExited as i32
                    }
                    vessi_core::state::ContainerPhase::Unknown => {
                        ContainerState::ContainerUnknown as i32
                    }
                },
                created_at: c.created_at_ns,
                labels: c.labels.clone().into_iter().collect(),
                annotations: c.annotations.clone().into_iter().collect(),
                image_id: String::new(),
            })
            .collect();
        Ok(Response::new(ListContainersResponse { containers }))
    }

    async fn run_pod_sandbox(
        &self,
        _request: Request<RunPodSandboxRequest>,
    ) -> Result<Response<RunPodSandboxResponse>, Status> {
        Err(Status::unimplemented("RunPodSandbox lands in Phase 2"))
    }

    async fn stop_pod_sandbox(
        &self,
        _request: Request<StopPodSandboxRequest>,
    ) -> Result<Response<StopPodSandboxResponse>, Status> {
        Err(Status::unimplemented("StopPodSandbox lands in Phase 2"))
    }

    async fn remove_pod_sandbox(
        &self,
        _request: Request<RemovePodSandboxRequest>,
    ) -> Result<Response<RemovePodSandboxResponse>, Status> {
        Err(Status::unimplemented("RemovePodSandbox lands in Phase 2"))
    }

    async fn pod_sandbox_status(
        &self,
        _request: Request<PodSandboxStatusRequest>,
    ) -> Result<Response<PodSandboxStatusResponse>, Status> {
        Err(Status::unimplemented("PodSandboxStatus lands in Phase 2"))
    }

    async fn stream_pod_sandboxes(
        &self,
        _request: Request<StreamPodSandboxesRequest>,
    ) -> Result<Response<Self::StreamPodSandboxesStream>, Status> {
        Err(Status::unimplemented("StreamPodSandboxes not implemented"))
    }

    async fn create_container(
        &self,
        _request: Request<CreateContainerRequest>,
    ) -> Result<Response<CreateContainerResponse>, Status> {
        Err(Status::unimplemented("CreateContainer lands in Phase 2"))
    }

    async fn start_container(
        &self,
        _request: Request<StartContainerRequest>,
    ) -> Result<Response<StartContainerResponse>, Status> {
        Err(Status::unimplemented("StartContainer lands in Phase 2"))
    }

    async fn stop_container(
        &self,
        _request: Request<StopContainerRequest>,
    ) -> Result<Response<StopContainerResponse>, Status> {
        Err(Status::unimplemented("StopContainer lands in Phase 2"))
    }

    async fn remove_container(
        &self,
        _request: Request<RemoveContainerRequest>,
    ) -> Result<Response<RemoveContainerResponse>, Status> {
        Err(Status::unimplemented("RemoveContainer lands in Phase 2"))
    }

    async fn stream_containers(
        &self,
        _request: Request<StreamContainersRequest>,
    ) -> Result<Response<Self::StreamContainersStream>, Status> {
        Err(Status::unimplemented("StreamContainers not implemented"))
    }

    async fn container_status(
        &self,
        _request: Request<ContainerStatusRequest>,
    ) -> Result<Response<ContainerStatusResponse>, Status> {
        Err(Status::unimplemented("ContainerStatus lands in Phase 2"))
    }

    async fn update_container_resources(
        &self,
        _request: Request<UpdateContainerResourcesRequest>,
    ) -> Result<Response<UpdateContainerResourcesResponse>, Status> {
        Err(Status::unimplemented(
            "UpdateContainerResources not implemented",
        ))
    }

    async fn reopen_container_log(
        &self,
        _request: Request<ReopenContainerLogRequest>,
    ) -> Result<Response<ReopenContainerLogResponse>, Status> {
        Err(Status::unimplemented("ReopenContainerLog lands in Phase 2"))
    }

    async fn exec_sync(
        &self,
        _request: Request<ExecSyncRequest>,
    ) -> Result<Response<ExecSyncResponse>, Status> {
        Err(Status::unimplemented("ExecSync lands in Phase 2"))
    }

    async fn exec(&self, _request: Request<ExecRequest>) -> Result<Response<ExecResponse>, Status> {
        Err(Status::unimplemented("streaming Exec is a stretch goal"))
    }

    async fn attach(
        &self,
        _request: Request<AttachRequest>,
    ) -> Result<Response<AttachResponse>, Status> {
        Err(Status::unimplemented("Attach not implemented"))
    }

    async fn port_forward(
        &self,
        _request: Request<PortForwardRequest>,
    ) -> Result<Response<PortForwardResponse>, Status> {
        Err(Status::unimplemented("PortForward not implemented"))
    }

    async fn container_stats(
        &self,
        _request: Request<ContainerStatsRequest>,
    ) -> Result<Response<ContainerStatsResponse>, Status> {
        Err(Status::unimplemented("ContainerStats not implemented"))
    }

    async fn list_container_stats(
        &self,
        _request: Request<ListContainerStatsRequest>,
    ) -> Result<Response<ListContainerStatsResponse>, Status> {
        Ok(Response::new(ListContainerStatsResponse { stats: vec![] }))
    }

    async fn stream_container_stats(
        &self,
        _request: Request<StreamContainerStatsRequest>,
    ) -> Result<Response<Self::StreamContainerStatsStream>, Status> {
        Err(Status::unimplemented(
            "StreamContainerStats not implemented",
        ))
    }

    async fn pod_sandbox_stats(
        &self,
        _request: Request<PodSandboxStatsRequest>,
    ) -> Result<Response<PodSandboxStatsResponse>, Status> {
        Err(Status::unimplemented("PodSandboxStats not implemented"))
    }

    async fn list_pod_sandbox_stats(
        &self,
        _request: Request<ListPodSandboxStatsRequest>,
    ) -> Result<Response<ListPodSandboxStatsResponse>, Status> {
        Ok(Response::new(ListPodSandboxStatsResponse { stats: vec![] }))
    }

    async fn stream_pod_sandbox_stats(
        &self,
        _request: Request<StreamPodSandboxStatsRequest>,
    ) -> Result<Response<Self::StreamPodSandboxStatsStream>, Status> {
        Err(Status::unimplemented(
            "StreamPodSandboxStats not implemented",
        ))
    }

    async fn checkpoint_container(
        &self,
        _request: Request<CheckpointContainerRequest>,
    ) -> Result<Response<CheckpointContainerResponse>, Status> {
        Err(Status::unimplemented(
            "CheckpointContainer not implemented (use CheckpointPod)",
        ))
    }

    async fn checkpoint_pod(
        &self,
        _request: Request<CheckpointPodRequest>,
    ) -> Result<Response<CheckpointPodResponse>, Status> {
        Err(Status::unimplemented("CheckpointPod lands in Phase 3"))
    }

    async fn restore_pod(
        &self,
        _request: Request<RestorePodRequest>,
    ) -> Result<Response<RestorePodResponse>, Status> {
        Err(Status::unimplemented("RestorePod lands in Phase 3"))
    }

    async fn get_container_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<Self::GetContainerEventsStream>, Status> {
        Err(Status::unimplemented("GetContainerEvents not implemented"))
    }

    async fn list_metric_descriptors(
        &self,
        _request: Request<ListMetricDescriptorsRequest>,
    ) -> Result<Response<ListMetricDescriptorsResponse>, Status> {
        Ok(Response::new(ListMetricDescriptorsResponse {
            descriptors: vec![],
        }))
    }

    async fn list_pod_sandbox_metrics(
        &self,
        _request: Request<ListPodSandboxMetricsRequest>,
    ) -> Result<Response<ListPodSandboxMetricsResponse>, Status> {
        Ok(Response::new(ListPodSandboxMetricsResponse {
            pod_metrics: vec![],
        }))
    }

    async fn stream_pod_sandbox_metrics(
        &self,
        _request: Request<StreamPodSandboxMetricsRequest>,
    ) -> Result<Response<Self::StreamPodSandboxMetricsStream>, Status> {
        Err(Status::unimplemented(
            "StreamPodSandboxMetrics not implemented",
        ))
    }

    async fn update_pod_sandbox_resources(
        &self,
        _request: Request<UpdatePodSandboxResourcesRequest>,
    ) -> Result<Response<UpdatePodSandboxResourcesResponse>, Status> {
        Err(Status::unimplemented(
            "UpdatePodSandboxResources not implemented",
        ))
    }
}

#[tonic::async_trait]
impl ImageService for VessiService {
    type StreamImagesStream = BoxStream<StreamImagesResponse>;

    async fn list_images(
        &self,
        _request: Request<ListImagesRequest>,
    ) -> Result<Response<ListImagesResponse>, Status> {
        Ok(Response::new(ListImagesResponse { images: vec![] }))
    }

    async fn stream_images(
        &self,
        _request: Request<StreamImagesRequest>,
    ) -> Result<Response<Self::StreamImagesStream>, Status> {
        Err(Status::unimplemented("StreamImages not implemented"))
    }

    async fn image_status(
        &self,
        _request: Request<ImageStatusRequest>,
    ) -> Result<Response<ImageStatusResponse>, Status> {
        Err(Status::unimplemented("ImageStatus lands in Phase 2"))
    }

    async fn pull_image(
        &self,
        _request: Request<PullImageRequest>,
    ) -> Result<Response<PullImageResponse>, Status> {
        Err(Status::unimplemented("PullImage lands in Phase 2"))
    }

    async fn pull_security_profile(
        &self,
        _request: Request<PullSecurityProfileRequest>,
    ) -> Result<Response<PullSecurityProfileResponse>, Status> {
        Err(Status::unimplemented(
            "SecurityProfileInvalid: PullSecurityProfile not implemented",
        ))
    }

    async fn list_security_profiles(
        &self,
        _request: Request<ListSecurityProfilesRequest>,
    ) -> Result<Response<ListSecurityProfilesResponse>, Status> {
        Err(Status::unimplemented(
            "SecurityProfileInvalid: ListSecurityProfiles not implemented",
        ))
    }

    async fn remove_security_profile(
        &self,
        _request: Request<RemoveSecurityProfileRequest>,
    ) -> Result<Response<RemoveSecurityProfileResponse>, Status> {
        Err(Status::unimplemented(
            "SecurityProfileInvalid: RemoveSecurityProfile not implemented",
        ))
    }

    async fn remove_image(
        &self,
        _request: Request<RemoveImageRequest>,
    ) -> Result<Response<RemoveImageResponse>, Status> {
        Err(Status::unimplemented("RemoveImage lands in Phase 2"))
    }

    async fn image_fs_info(
        &self,
        _request: Request<ImageFsInfoRequest>,
    ) -> Result<Response<ImageFsInfoResponse>, Status> {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default();
        Ok(Response::new(ImageFsInfoResponse {
            image_filesystems: vec![FilesystemUsage {
                timestamp: now,
                fs_id: Some(FilesystemIdentifier {
                    mountpoint: "/var/lib/vessi".to_string(),
                }),
                used_bytes: Some(UInt64Value { value: 0 }),
                inodes_used: Some(UInt64Value { value: 0 }),
            }],
            container_filesystems: vec![],
        }))
    }
}

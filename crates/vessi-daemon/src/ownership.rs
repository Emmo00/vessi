use tonic::{Request, Response, Status};
use tracing::info;
use vessi_backend::{BackendError, MachinePhase};
use vessi_core::state::{ContainerPhase, OwnershipState};
use vessi_core::{LABEL_MIGRATION_TOKEN, LABEL_NODE, LABEL_OWNER_EPOCH};
use vessi_cri::ownership::v1::vessi_ownership_service_server::VessiOwnershipService;
use vessi_cri::ownership::v1::*;

use crate::service::{VessiService, backend_to_status, resolve_log_path};

fn ownership_kind_to_proto(ownership: &OwnershipState) -> i32 {
    match ownership {
        OwnershipState::Owned { .. } => OwnershipKind::Owned as i32,
        OwnershipState::FrozenForMove { .. } => OwnershipKind::FrozenForMove as i32,
        OwnershipState::Adopting { .. } => OwnershipKind::Adopting as i32,
        OwnershipState::Relinquished { .. } => OwnershipKind::Relinquished as i32,
    }
}

#[tonic::async_trait]
impl VessiOwnershipService for VessiService {
    async fn freeze_for_move(
        &self,
        request: Request<FreezeForMoveRequest>,
    ) -> Result<Response<FreezeForMoveResponse>, Status> {
        let req = request.into_inner();
        if req.container_id.is_empty() {
            return Err(Status::invalid_argument("container_id must not be empty"));
        }
        if req.token.is_empty() {
            return Err(Status::invalid_argument("token must not be empty"));
        }
        if req.to_worker.is_empty() {
            return Err(Status::invalid_argument("to_worker must not be empty"));
        }
        if req.expected_epoch < 1 {
            return Err(Status::invalid_argument("expected_epoch must be >= 1"));
        }

        let lock = self.lock_container(&req.container_id).await;
        let _guard = lock.lock().await;

        let (machine_id, already_frozen) = {
            let state = self.state.lock().await;
            let ctr = state.containers.get(&req.container_id).ok_or_else(|| {
                Status::not_found(format!("container '{}' not found", req.container_id))
            })?;
            if ctr.phase != ContainerPhase::Running {
                return Err(Status::failed_precondition(format!(
                    "container '{}' must be Running to freeze (is {:?})",
                    req.container_id, ctr.phase
                )));
            }
            let mid = ctr.machine_id.clone().ok_or_else(|| {
                Status::failed_precondition(format!(
                    "container '{}' has no backing machine",
                    req.container_id
                ))
            })?;
            match &ctr.ownership {
                OwnershipState::FrozenForMove {
                    epoch,
                    token,
                    to_worker,
                } if *epoch == req.expected_epoch
                    && token == &req.token
                    && to_worker == &req.to_worker =>
                {
                    (mid, true)
                }
                OwnershipState::Owned { epoch } if *epoch == req.expected_epoch => (mid, false),
                other => {
                    return Err(Status::failed_precondition(format!(
                        "container '{}' cannot be frozen at epoch {} while ownership is {:?}",
                        req.container_id, req.expected_epoch, other
                    )));
                }
            }
        };

        let machine = self
            .backend
            .get_machine(&machine_id)
            .await
            .map_err(backend_to_status)?;
        if machine.phase != MachinePhase::Running {
            return Err(Status::failed_precondition(format!(
                "machine '{machine_id}' must be Running to freeze (is {:?})",
                machine.phase
            )));
        }
        if let Some(raw_epoch) = machine.labels.get(LABEL_OWNER_EPOCH) {
            let parsed = raw_epoch.parse::<u64>().map_err(|_| {
                Status::failed_precondition(format!(
                    "machine '{machine_id}' has invalid '{LABEL_OWNER_EPOCH}' label '{raw_epoch}'"
                ))
            })?;
            if parsed != req.expected_epoch {
                return Err(Status::failed_precondition(format!(
                    "machine '{machine_id}' owner epoch is {parsed}, expected {}",
                    req.expected_epoch
                )));
            }
        }

        // Persist FrozenForMove BEFORE updating Virtax labels so local destructive ops
        // are fenced even if the process restarts mid-call.
        if !already_frozen {
            let mut state = self.state.lock().await;
            if let Some(ctr) = state.containers.get_mut(&req.container_id) {
                ctr.ownership = OwnershipState::FrozenForMove {
                    epoch: req.expected_epoch,
                    token: req.token.clone(),
                    to_worker: req.to_worker.clone(),
                };
            }
            self.persist_locked(&state)?;
        }

        let mut updated_labels = machine.labels.clone();
        updated_labels.insert(
            LABEL_OWNER_EPOCH.to_string(),
            req.expected_epoch.to_string(),
        );
        updated_labels.insert(LABEL_MIGRATION_TOKEN.to_string(), req.token.clone());
        self.backend
            .update_machine_labels(&machine_id, updated_labels)
            .await
            .map_err(backend_to_status)?;

        info!(
            container_id = %req.container_id,
            machine_id = %machine_id,
            epoch = req.expected_epoch,
            to_worker = %req.to_worker,
            "FreezeForMove succeeded"
        );
        Ok(Response::new(FreezeForMoveResponse {
            machine_id,
            epoch: req.expected_epoch,
        }))
    }

    async fn unfreeze_move(
        &self,
        request: Request<UnfreezeMoveRequest>,
    ) -> Result<Response<UnfreezeMoveResponse>, Status> {
        let req = request.into_inner();
        if req.container_id.is_empty() {
            return Err(Status::invalid_argument("container_id must not be empty"));
        }
        if req.token.is_empty() {
            return Err(Status::invalid_argument("token must not be empty"));
        }
        if req.expected_epoch < 1 {
            return Err(Status::invalid_argument("expected_epoch must be >= 1"));
        }

        let lock = self.lock_container(&req.container_id).await;
        let _guard = lock.lock().await;

        let (machine_id, log_path, log_dir, already_owned) = {
            let state = self.state.lock().await;
            let ctr = state.containers.get(&req.container_id).ok_or_else(|| {
                Status::not_found(format!("container '{}' not found", req.container_id))
            })?;
            let mid = ctr.machine_id.clone().ok_or_else(|| {
                Status::failed_precondition(format!(
                    "container '{}' has no backing machine",
                    req.container_id
                ))
            })?;
            let log_dir = state
                .sandboxes
                .get(&ctr.sandbox_id)
                .map(|s| s.log_directory.clone())
                .unwrap_or_default();
            match &ctr.ownership {
                OwnershipState::Owned { epoch } if *epoch == req.expected_epoch => {
                    (mid, ctr.log_path.clone(), log_dir, true)
                }
                OwnershipState::FrozenForMove { epoch, token, .. }
                    if *epoch == req.expected_epoch && token == &req.token =>
                {
                    (mid, ctr.log_path.clone(), log_dir, false)
                }
                other => {
                    return Err(Status::failed_precondition(format!(
                        "container '{}' cannot be unfrozen at epoch {} while ownership is {:?}",
                        req.container_id, req.expected_epoch, other
                    )));
                }
            }
        };

        if already_owned {
            return Ok(Response::new(UnfreezeMoveResponse {
                epoch: req.expected_epoch,
            }));
        }

        let machine = self
            .backend
            .get_machine(&machine_id)
            .await
            .map_err(backend_to_status)?;
        if machine.moving_to.is_some() || machine.arriving_from.is_some() {
            return Err(Status::failed_precondition(format!(
                "machine '{machine_id}' still has an in-flight move"
            )));
        }
        if let Some(ref expected_worker) = self.virtax_worker
            && machine.on_worker.as_deref() != Some(expected_worker.as_str())
        {
            return Err(Status::failed_precondition(format!(
                "machine '{machine_id}' is on worker {:?}, expected '{}'",
                machine.on_worker, expected_worker
            )));
        }
        if let Some(raw_epoch) = machine.labels.get(LABEL_OWNER_EPOCH) {
            let parsed = raw_epoch.parse::<u64>().map_err(|_| {
                Status::failed_precondition(format!(
                    "machine '{machine_id}' has invalid '{LABEL_OWNER_EPOCH}' label '{raw_epoch}'"
                ))
            })?;
            if parsed != req.expected_epoch {
                return Err(Status::failed_precondition(format!(
                    "machine '{machine_id}' owner epoch is {parsed}, expected {}",
                    req.expected_epoch
                )));
            }
        }
        if machine.labels.get(LABEL_NODE).map(String::as_str) != Some(self.node_name.as_str()) {
            return Err(Status::failed_precondition(format!(
                "machine '{machine_id}' belongs to node {:?}, expected '{}'",
                machine.labels.get(LABEL_NODE),
                self.node_name
            )));
        }

        let mut updated_labels = machine.labels.clone();
        updated_labels.remove(LABEL_MIGRATION_TOKEN);
        self.backend
            .update_machine_labels(&machine_id, updated_labels)
            .await
            .map_err(backend_to_status)?;

        {
            let mut state = self.state.lock().await;
            if let Some(ctr) = state.containers.get_mut(&req.container_id) {
                ctr.ownership = OwnershipState::Owned {
                    epoch: req.expected_epoch,
                };
            }
            self.persist_locked(&state)?;
        }

        let full_log_path = resolve_log_path(&log_dir, &log_path);
        self.ensure_container_tasks_running(req.container_id.clone(), machine_id, full_log_path)
            .await;

        info!(
            container_id = %req.container_id,
            epoch = req.expected_epoch,
            "UnfreezeMove succeeded"
        );
        Ok(Response::new(UnfreezeMoveResponse {
            epoch: req.expected_epoch,
        }))
    }

    async fn relinquish_ownership(
        &self,
        request: Request<RelinquishOwnershipRequest>,
    ) -> Result<Response<RelinquishOwnershipResponse>, Status> {
        let req = request.into_inner();
        if req.container_id.is_empty() {
            return Err(Status::invalid_argument("container_id must not be empty"));
        }
        if req.token.is_empty() {
            return Err(Status::invalid_argument("token must not be empty"));
        }
        if req.new_epoch < 2 {
            return Err(Status::invalid_argument("new_epoch must be >= 2"));
        }

        let lock = self.lock_container(&req.container_id).await;
        let _guard = lock.lock().await;

        let machine_id = {
            let state = self.state.lock().await;
            let ctr = state.containers.get(&req.container_id).ok_or_else(|| {
                Status::not_found(format!("container '{}' not found", req.container_id))
            })?;
            match &ctr.ownership {
                OwnershipState::Relinquished { epoch, .. } if *epoch >= req.new_epoch => {
                    return Ok(Response::new(RelinquishOwnershipResponse { epoch: *epoch }));
                }
                OwnershipState::FrozenForMove { epoch, token, .. }
                    if token == &req.token && *epoch + 1 == req.new_epoch => {}
                other => {
                    return Err(Status::failed_precondition(format!(
                        "container '{}' cannot relinquish to epoch {} while ownership is {:?}",
                        req.container_id, req.new_epoch, other
                    )));
                }
            }
            ctr.machine_id.clone().ok_or_else(|| {
                Status::failed_precondition(format!(
                    "container '{}' has no backing machine",
                    req.container_id
                ))
            })?
        };

        // Confirm the destination has already taken ownership in Virtax before relinquishing.
        match self.backend.get_machine(&machine_id).await {
            Ok(machine) => {
                let v_epoch = machine
                    .labels
                    .get(LABEL_OWNER_EPOCH)
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                let owner_node = machine.labels.get(LABEL_NODE).map(String::as_str);
                if v_epoch < req.new_epoch || owner_node == Some(self.node_name.as_str()) {
                    return Err(Status::failed_precondition(format!(
                        "destination has not yet adopted machine '{machine_id}' in Virtax (epoch={v_epoch}, node={owner_node:?})"
                    )));
                }
            }
            Err(BackendError::NotFound(_)) => {
                // Machine was already adopted and subsequently removed.
            }
            Err(err) => return Err(backend_to_status(err)),
        }

        self.abort_container_tasks(&req.container_id).await;

        let mut state = self.state.lock().await;
        if let Some(ctr) = state.containers.get_mut(&req.container_id) {
            ctr.ownership = OwnershipState::Relinquished {
                epoch: req.new_epoch,
                token: req.token,
            };
        }
        self.persist_locked(&state)?;

        info!(
            container_id = %req.container_id,
            machine_id = %machine_id,
            new_epoch = req.new_epoch,
            "RelinquishOwnership succeeded"
        );
        Ok(Response::new(RelinquishOwnershipResponse {
            epoch: req.new_epoch,
        }))
    }

    async fn get_container_ownership(
        &self,
        request: Request<GetContainerOwnershipRequest>,
    ) -> Result<Response<GetContainerOwnershipResponse>, Status> {
        let cid = request.into_inner().container_id;
        let state = self.state.lock().await;
        let ctr = state
            .containers
            .get(&cid)
            .ok_or_else(|| Status::not_found(format!("container '{cid}' not found")))?;

        let (token, to_worker) = match &ctr.ownership {
            OwnershipState::Owned { .. } => (String::new(), String::new()),
            OwnershipState::FrozenForMove {
                token, to_worker, ..
            } => (token.clone(), to_worker.clone()),
            OwnershipState::Adopting { token, .. } | OwnershipState::Relinquished { token, .. } => {
                (token.clone(), String::new())
            }
        };

        Ok(Response::new(GetContainerOwnershipResponse {
            container_id: ctr.id.clone(),
            sandbox_id: ctr.sandbox_id.clone(),
            machine_id: ctr.machine_id.clone().unwrap_or_default(),
            kind: ownership_kind_to_proto(&ctr.ownership),
            epoch: ctr.ownership.epoch(),
            token,
            to_worker,
            image_ref: ctr.image_ref.clone(),
            image_digest: ctr.image_digest.clone(),
            node_name: self.node_name.clone(),
            virtax_worker: self.virtax_worker.clone().unwrap_or_default(),
        }))
    }
}

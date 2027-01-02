use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use tonic::Request;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Uri};
use vessi_cri::ownership::v1::vessi_ownership_service_client::VessiOwnershipServiceClient;
use vessi_cri::ownership::v1::*;

use crate::error::MigratorError;

#[async_trait]
pub trait OwnershipClient: Send + Sync {
    async fn get_container_ownership(
        &self,
        endpoint: &str,
        req: GetContainerOwnershipRequest,
    ) -> Result<GetContainerOwnershipResponse, MigratorError>;

    async fn freeze_for_move(
        &self,
        endpoint: &str,
        req: FreezeForMoveRequest,
    ) -> Result<FreezeForMoveResponse, MigratorError>;

    async fn unfreeze_move(
        &self,
        endpoint: &str,
        req: UnfreezeMoveRequest,
    ) -> Result<UnfreezeMoveResponse, MigratorError>;

    async fn relinquish_ownership(
        &self,
        endpoint: &str,
        req: RelinquishOwnershipRequest,
    ) -> Result<RelinquishOwnershipResponse, MigratorError>;
}

#[derive(Clone, Debug, Default)]
pub struct TlsFiles {
    pub ca_cert: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

#[derive(Clone, Debug)]
pub struct GrpcOwnershipClient {
    tls: Option<TlsFiles>,
    connect_timeout: Duration,
}

impl GrpcOwnershipClient {
    pub fn new(tls: Option<TlsFiles>) -> Self {
        Self {
            tls,
            connect_timeout: Duration::from_secs(10),
        }
    }

    async fn connect(
        &self,
        endpoint: &str,
    ) -> Result<VessiOwnershipServiceClient<Channel>, MigratorError> {
        let mut ep = Endpoint::from_shared(endpoint.to_string())
            .map_err(|e| MigratorError::Ownership(format!("invalid endpoint '{endpoint}': {e}")))?
            .connect_timeout(self.connect_timeout)
            .timeout(Duration::from_secs(30));

        if endpoint.starts_with("https://") {
            let tls_files = self.tls.as_ref().ok_or_else(|| {
                MigratorError::Ownership(format!(
                    "endpoint '{endpoint}' uses TLS but --tls-ca/--tls-cert/--tls-key were not provided"
                ))
            })?;
            let ca = tokio::fs::read(&tls_files.ca_cert)
                .await
                .map_err(|e| MigratorError::Ownership(format!("failed reading CA cert: {e}")))?;
            let cert = tokio::fs::read(&tls_files.client_cert).await.map_err(|e| {
                MigratorError::Ownership(format!("failed reading client cert: {e}"))
            })?;
            let key = tokio::fs::read(&tls_files.client_key)
                .await
                .map_err(|e| MigratorError::Ownership(format!("failed reading client key: {e}")))?;
            let uri: Uri = endpoint.parse().map_err(|e| {
                MigratorError::Ownership(format!("failed parsing uri '{endpoint}': {e}"))
            })?;
            let host = uri.host().ok_or_else(|| {
                MigratorError::Ownership(format!("endpoint '{endpoint}' missing host"))
            })?;
            let host_clean = host.trim_start_matches('[').trim_end_matches(']');
            let tls_cfg = ClientTlsConfig::new()
                .domain_name(host_clean)
                .ca_certificate(Certificate::from_pem(ca))
                .identity(Identity::from_pem(cert, key));
            ep = ep
                .tls_config(tls_cfg)
                .map_err(|e| MigratorError::Ownership(format!("invalid TLS config: {e}")))?;
        }

        let channel = ep.connect().await.map_err(|e| {
            MigratorError::Ownership(format!("connect to '{endpoint}' failed: {e}"))
        })?;
        Ok(VessiOwnershipServiceClient::new(channel))
    }
}

#[async_trait]
impl OwnershipClient for GrpcOwnershipClient {
    async fn get_container_ownership(
        &self,
        endpoint: &str,
        req: GetContainerOwnershipRequest,
    ) -> Result<GetContainerOwnershipResponse, MigratorError> {
        let mut client = self.connect(endpoint).await?;
        client
            .get_container_ownership(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(format!("GetContainerOwnership: {e}")))
    }

    async fn freeze_for_move(
        &self,
        endpoint: &str,
        req: FreezeForMoveRequest,
    ) -> Result<FreezeForMoveResponse, MigratorError> {
        let mut client = self.connect(endpoint).await?;
        client
            .freeze_for_move(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(format!("FreezeForMove: {e}")))
    }

    async fn unfreeze_move(
        &self,
        endpoint: &str,
        req: UnfreezeMoveRequest,
    ) -> Result<UnfreezeMoveResponse, MigratorError> {
        let mut client = self.connect(endpoint).await?;
        client
            .unfreeze_move(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(format!("UnfreezeMove: {e}")))
    }

    async fn relinquish_ownership(
        &self,
        endpoint: &str,
        req: RelinquishOwnershipRequest,
    ) -> Result<RelinquishOwnershipResponse, MigratorError> {
        let mut client = self.connect(endpoint).await?;
        client
            .relinquish_ownership(Request::new(req))
            .await
            .map(|r| r.into_inner())
            .map_err(|e| MigratorError::Ownership(format!("RelinquishOwnership: {e}")))
    }
}

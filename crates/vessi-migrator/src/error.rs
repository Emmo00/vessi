use thiserror::Error;

#[derive(Debug, Error)]
pub enum MigratorError {
    #[error("kubernetes error: {0}")]
    Kube(String),
    #[error("ownership RPC error: {0}")]
    Ownership(String),
    #[error("backend error: {0}")]
    Backend(#[from] vessi_backend::BackendError),
    #[error("validation error: {0}")]
    Validation(String),
    #[error("timeout: {0}")]
    Timeout(String),
    #[error("migration rolled back: {0}")]
    RolledBack(String),
    #[error("{0}")]
    Other(String),
}

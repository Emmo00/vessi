pub mod checkpoint;
pub mod state;
pub mod validation;

pub const RUNTIME_NAME: &str = "vessi";
pub const RUNTIME_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const CRI_API_VERSION: &str = "v1";
pub const RESTORE_ANNOTATION: &str = "vessi.dev/restore-from";
pub const LABEL_MANAGED: &str = "vessi.dev/managed";
pub const LABEL_NODE: &str = "vessi.dev/node";
pub const LABEL_SANDBOX_ID: &str = "vessi.dev/sandbox-id";
pub const LABEL_CONTAINER_ID: &str = "vessi.dev/container-id";
pub const LABEL_IMAGE_REF: &str = "vessi.dev/image-ref";

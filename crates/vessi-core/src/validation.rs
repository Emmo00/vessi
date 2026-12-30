use std::collections::HashMap;

use thiserror::Error;
use vessi_cri::runtime::v1::{ContainerConfig, NamespaceMode, PodSandboxConfig};

use crate::RUNTIME_NAME;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValidationError {
    #[error("unsupported runtime handler '{0}' (expected '' or '{RUNTIME_NAME}')")]
    UnknownRuntimeHandler(String),
    #[error("unsupported option key '{0}'")]
    UnknownOption(String),
    #[error("host network mode is out of scope for vessi")]
    HostNetworkUnsupported,
    #[error("host ports are out of scope for vessi (found host_port={0})")]
    HostPortUnsupported(i32),
    #[error("volumes and mounts are out of scope for vessi (found mount '{0}')")]
    MountUnsupported(String),
    #[error("multi-container pods are out of scope for vessi (sandbox already has a container)")]
    MultiContainerUnsupported,
    #[error("missing required field: {0}")]
    MissingField(&'static str),
}

pub fn validate_runtime_handler(handler: &str) -> Result<(), ValidationError> {
    if handler.is_empty() || handler == RUNTIME_NAME {
        Ok(())
    } else {
        Err(ValidationError::UnknownRuntimeHandler(handler.to_string()))
    }
}

pub fn validate_options_empty(options: &HashMap<String, String>) -> Result<(), ValidationError> {
    if let Some(key) = options.keys().next() {
        return Err(ValidationError::UnknownOption(key.clone()));
    }
    Ok(())
}

pub fn validate_sandbox_config(config: &PodSandboxConfig) -> Result<(), ValidationError> {
    let meta = config
        .metadata
        .as_ref()
        .ok_or(ValidationError::MissingField("sandbox.metadata"))?;
    if meta.name.is_empty() {
        return Err(ValidationError::MissingField("sandbox.metadata.name"));
    }

    if let Some(linux) = &config.linux
        && let Some(sc) = &linux.security_context
        && let Some(ns) = &sc.namespace_options
        && ns.network == NamespaceMode::Node as i32
    {
        return Err(ValidationError::HostNetworkUnsupported);
    }

    for pm in &config.port_mappings {
        if pm.host_port != 0 {
            return Err(ValidationError::HostPortUnsupported(pm.host_port));
        }
    }

    Ok(())
}

/// Returns `true` only for kubelet's own built-in runtime mounts that stock
/// kubelet v1.38.0 injects even on zero-volume pods. These are NOT bind-mounted
/// into virtax microVMs (virtax manages its own `/etc/resolv.conf` and `/etc/hostname`).
pub fn is_kubelet_system_mount(container_path: &str) -> bool {
    matches!(
        container_path,
        "/dev/termination-log" | "/etc/hosts" | "/etc/hostname" | "/etc/resolv.conf"
    )
}

pub fn validate_container_config(
    config: &ContainerConfig,
    existing_containers: usize,
) -> Result<(), ValidationError> {
    if existing_containers > 0 {
        return Err(ValidationError::MultiContainerUnsupported);
    }
    let meta = config
        .metadata
        .as_ref()
        .ok_or(ValidationError::MissingField("container.metadata"))?;
    if meta.name.is_empty() {
        return Err(ValidationError::MissingField("container.metadata.name"));
    }
    if config.image.as_ref().is_none_or(|i| i.image.is_empty()) {
        return Err(ValidationError::MissingField("container.image.image"));
    }
    if let Some(m) = config
        .mounts
        .iter()
        .find(|m| !is_kubelet_system_mount(&m.container_path))
    {
        return Err(ValidationError::MountUnsupported(m.container_path.clone()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vessi_cri::runtime::v1::{
        ContainerMetadata, ImageSpec, LinuxPodSandboxConfig, LinuxSandboxSecurityContext, Mount,
        NamespaceOption, PodSandboxMetadata, PortMapping,
    };

    fn minimal_sandbox() -> PodSandboxConfig {
        PodSandboxConfig {
            metadata: Some(PodSandboxMetadata {
                name: "demo".to_string(),
                namespace: "default".to_string(),
                uid: "uid-1".to_string(),
                attempt: 0,
            }),
            ..Default::default()
        }
    }

    fn minimal_container() -> ContainerConfig {
        ContainerConfig {
            metadata: Some(ContainerMetadata {
                name: "app".to_string(),
                attempt: 0,
            }),
            image: Some(ImageSpec {
                image: "docker.io/library/busybox:1.37".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn r14_rejects_unknown_handler_and_options() {
        assert!(validate_runtime_handler("").is_ok());
        assert!(validate_runtime_handler("vessi").is_ok());
        assert!(matches!(
            validate_runtime_handler("runc"),
            Err(ValidationError::UnknownRuntimeHandler(_))
        ));

        let mut opts = HashMap::new();
        assert!(validate_options_empty(&opts).is_ok());
        opts.insert("foo".to_string(), "bar".to_string());
        assert!(matches!(
            validate_options_empty(&opts),
            Err(ValidationError::UnknownOption(_))
        ));
    }

    #[test]
    fn r14_rejects_host_network_and_host_port() {
        let mut sbx = minimal_sandbox();
        assert!(validate_sandbox_config(&sbx).is_ok());

        sbx.linux = Some(LinuxPodSandboxConfig {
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
            validate_sandbox_config(&sbx),
            Err(ValidationError::HostNetworkUnsupported)
        );

        let mut sbx2 = minimal_sandbox();
        sbx2.port_mappings.push(PortMapping {
            host_port: 8080,
            container_port: 80,
            ..Default::default()
        });
        assert_eq!(
            validate_sandbox_config(&sbx2),
            Err(ValidationError::HostPortUnsupported(8080))
        );
    }

    #[test]
    fn r14_rejects_mounts_and_multi_container() {
        let mut c = minimal_container();
        assert!(validate_container_config(&c, 0).is_ok());
        assert_eq!(
            validate_container_config(&c, 1),
            Err(ValidationError::MultiContainerUnsupported)
        );

        c.mounts.push(Mount {
            container_path: "/var/run/secrets".to_string(),
            ..Default::default()
        });
        assert_eq!(
            validate_container_config(&c, 0),
            Err(ValidationError::MountUnsupported(
                "/var/run/secrets".to_string()
            ))
        );
    }

    #[test]
    fn r14_allows_kubelet_system_mounts_but_rejects_user_mounts() {
        let mut c = minimal_container();
        for sys_path in [
            "/dev/termination-log",
            "/etc/hosts",
            "/etc/hostname",
            "/etc/resolv.conf",
        ] {
            c.mounts.push(Mount {
                container_path: sys_path.to_string(),
                ..Default::default()
            });
        }
        assert!(validate_container_config(&c, 0).is_ok());

        c.mounts.push(Mount {
            container_path: "/data".to_string(),
            ..Default::default()
        });
        assert_eq!(
            validate_container_config(&c, 0),
            Err(ValidationError::MountUnsupported("/data".to_string()))
        );
    }
}

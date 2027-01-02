use std::path::PathBuf;
use std::process::Stdio;

use async_trait::async_trait;
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::error::MigratorError;

#[async_trait]
pub trait KubeClient: Send + Sync {
    async fn get_pod(&self, namespace: &str, name: &str) -> Result<Value, MigratorError>;
    async fn list_pods(&self, namespace: Option<&str>) -> Result<Vec<Value>, MigratorError>;
    async fn get_node(&self, name: &str) -> Result<Value, MigratorError>;
    async fn list_nodes(&self) -> Result<Vec<Value>, MigratorError>;
    async fn create_pod(&self, namespace: &str, pod: &Value) -> Result<Value, MigratorError>;
    async fn delete_pod(&self, namespace: &str, name: &str) -> Result<(), MigratorError>;
    async fn delete_pod_nowait(&self, namespace: &str, name: &str) -> Result<(), MigratorError>;
    async fn get_replicaset(&self, namespace: &str, name: &str) -> Result<Value, MigratorError>;
    async fn get_optional_object(
        &self,
        resource: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<Value>, MigratorError>;
    async fn list_objects(
        &self,
        resource: &str,
        namespace: Option<&str>,
    ) -> Result<Vec<Value>, MigratorError>;
    async fn create_object(&self, namespace: &str, obj: &Value) -> Result<Value, MigratorError>;
    async fn replace_object(&self, namespace: &str, obj: &Value) -> Result<Value, MigratorError>;
}

#[derive(Clone, Debug, Default)]
pub struct KubectlClient {
    kubeconfig: Option<PathBuf>,
}

impl KubectlClient {
    pub fn new(kubeconfig: Option<PathBuf>) -> Self {
        Self { kubeconfig }
    }

    fn base_cmd(&self) -> Command {
        let mut cmd = Command::new("kubectl");
        if let Some(ref kc) = self.kubeconfig {
            cmd.arg("--kubeconfig").arg(kc);
        }
        cmd
    }

    async fn run_json(&self, args: &[&str]) -> Result<Value, MigratorError> {
        let out =
            self.base_cmd().args(args).output().await.map_err(|e| {
                MigratorError::Kube(format!("failed running kubectl {args:?}: {e}"))
            })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MigratorError::Kube(format!(
                "kubectl {args:?} failed ({}): {stderr}",
                out.status
            )));
        }
        serde_json::from_slice(&out.stdout)
            .map_err(|e| MigratorError::Kube(format!("invalid json from kubectl {args:?}: {e}")))
    }

    async fn run_json_stdin(&self, args: &[&str], obj: &Value) -> Result<Value, MigratorError> {
        let body = serde_json::to_vec(obj)
            .map_err(|e| MigratorError::Kube(format!("failed serializing object json: {e}")))?;
        let mut child = self
            .base_cmd()
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| MigratorError::Kube(format!("failed spawning kubectl {args:?}: {e}")))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(&body)
                .await
                .map_err(|e| MigratorError::Kube(format!("failed writing object json: {e}")))?;
            stdin
                .shutdown()
                .await
                .map_err(|e| MigratorError::Kube(format!("failed closing kubectl stdin: {e}")))?;
        }
        let out = child
            .wait_with_output()
            .await
            .map_err(|e| MigratorError::Kube(format!("kubectl {args:?} wait failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MigratorError::Kube(format!(
                "kubectl {args:?} failed ({}): {stderr}",
                out.status
            )));
        }
        serde_json::from_slice(&out.stdout)
            .map_err(|e| MigratorError::Kube(format!("invalid json from kubectl {args:?}: {e}")))
    }
}

#[async_trait]
impl KubeClient for KubectlClient {
    async fn get_pod(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        self.run_json(&["get", "pod", name, "-n", namespace, "-o", "json"])
            .await
    }

    async fn list_pods(&self, namespace: Option<&str>) -> Result<Vec<Value>, MigratorError> {
        self.list_objects("pods", namespace).await
    }

    async fn get_node(&self, name: &str) -> Result<Value, MigratorError> {
        self.run_json(&["get", "node", name, "-o", "json"]).await
    }

    async fn list_nodes(&self) -> Result<Vec<Value>, MigratorError> {
        let list = self.run_json(&["get", "nodes", "-o", "json"]).await?;
        let items = list
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(items)
    }

    async fn create_pod(&self, namespace: &str, pod: &Value) -> Result<Value, MigratorError> {
        self.create_object(namespace, pod).await
    }

    async fn delete_pod(&self, namespace: &str, name: &str) -> Result<(), MigratorError> {
        let out = self
            .base_cmd()
            .args([
                "delete",
                "pod",
                name,
                "-n",
                namespace,
                "--ignore-not-found=true",
                "--wait=true",
            ])
            .output()
            .await
            .map_err(|e| MigratorError::Kube(format!("failed running kubectl delete pod: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MigratorError::Kube(format!(
                "kubectl delete pod {namespace}/{name} failed ({}): {stderr}",
                out.status
            )));
        }
        Ok(())
    }

    async fn delete_pod_nowait(&self, namespace: &str, name: &str) -> Result<(), MigratorError> {
        let out = self
            .base_cmd()
            .args([
                "delete",
                "pod",
                name,
                "-n",
                namespace,
                "--ignore-not-found=true",
                "--wait=false",
            ])
            .output()
            .await
            .map_err(|e| {
                MigratorError::Kube(format!("failed running kubectl delete pod nowait: {e}"))
            })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MigratorError::Kube(format!(
                "kubectl delete pod --wait=false {namespace}/{name} failed ({}): {stderr}",
                out.status
            )));
        }
        Ok(())
    }

    async fn get_replicaset(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        self.run_json(&["get", "rs", name, "-n", namespace, "-o", "json"])
            .await
    }

    async fn get_optional_object(
        &self,
        resource: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<Value>, MigratorError> {
        let out = self
            .base_cmd()
            .args([
                "get",
                resource,
                name,
                "-n",
                namespace,
                "--ignore-not-found=true",
                "-o",
                "json",
            ])
            .output()
            .await
            .map_err(|e| {
                MigratorError::Kube(format!(
                    "failed running kubectl get {resource} {namespace}/{name}: {e}"
                ))
            })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MigratorError::Kube(format!(
                "kubectl get {resource} {namespace}/{name} failed ({}): {stderr}",
                out.status
            )));
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        if stdout.trim().is_empty() {
            return Ok(None);
        }
        let value = serde_json::from_str(&stdout).map_err(|e| {
            MigratorError::Kube(format!(
                "invalid json from kubectl get {resource} {namespace}/{name}: {e}"
            ))
        })?;
        Ok(Some(value))
    }

    async fn list_objects(
        &self,
        resource: &str,
        namespace: Option<&str>,
    ) -> Result<Vec<Value>, MigratorError> {
        let list = match namespace {
            Some(ns) => {
                self.run_json(&["get", resource, "-n", ns, "-o", "json"])
                    .await?
            }
            None => {
                self.run_json(&["get", resource, "-A", "-o", "json"])
                    .await?
            }
        };
        Ok(list
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    async fn create_object(&self, namespace: &str, obj: &Value) -> Result<Value, MigratorError> {
        self.run_json_stdin(&["create", "-n", namespace, "-f", "-", "-o", "json"], obj)
            .await
    }

    async fn replace_object(&self, namespace: &str, obj: &Value) -> Result<Value, MigratorError> {
        self.run_json_stdin(&["replace", "-n", namespace, "-f", "-", "-o", "json"], obj)
            .await
    }
}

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
    async fn get_node(&self, name: &str) -> Result<Value, MigratorError>;
    async fn list_nodes(&self) -> Result<Vec<Value>, MigratorError>;
    async fn create_pod(&self, namespace: &str, pod: &Value) -> Result<Value, MigratorError>;
    async fn delete_pod(&self, namespace: &str, name: &str) -> Result<(), MigratorError>;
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
}

#[async_trait]
impl KubeClient for KubectlClient {
    async fn get_pod(&self, namespace: &str, name: &str) -> Result<Value, MigratorError> {
        self.run_json(&["get", "pod", name, "-n", namespace, "-o", "json"])
            .await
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
        let body = serde_json::to_vec(pod)
            .map_err(|e| MigratorError::Kube(format!("failed serializing pod json: {e}")))?;
        let mut child = self
            .base_cmd()
            .args(["create", "-n", namespace, "-f", "-", "-o", "json"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| MigratorError::Kube(format!("failed spawning kubectl create: {e}")))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(&body)
                .await
                .map_err(|e| MigratorError::Kube(format!("failed writing pod json: {e}")))?;
            stdin
                .shutdown()
                .await
                .map_err(|e| MigratorError::Kube(format!("failed closing kubectl stdin: {e}")))?;
        }
        let out = child
            .wait_with_output()
            .await
            .map_err(|e| MigratorError::Kube(format!("kubectl create wait failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(MigratorError::Kube(format!(
                "kubectl create pod failed ({}): {stderr}",
                out.status
            )));
        }
        serde_json::from_slice(&out.stdout)
            .map_err(|e| MigratorError::Kube(format!("invalid json from kubectl create: {e}")))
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
}

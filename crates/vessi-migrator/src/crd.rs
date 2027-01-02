use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::MigratorError;

pub const CRD_RESOURCE: &str = "vessimigrations";
pub const CRD_API_VERSION: &str = "vessi.dev/v1alpha1";
pub const CRD_KIND: &str = "VessiMigration";
pub const LABEL_MIGRATION_TRIGGER: &str = "vessi.dev/trigger";
pub const TRIGGER_NODE_DRAIN: &str = "node-drain";
pub const LABEL_SOURCE_NODE: &str = "vessi.dev/source-node";
pub const ANNOTATION_EVICT_ON_FAILURE: &str = "vessi.dev/evict-on-migration-failure";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationPhase {
    #[default]
    Pending,
    Frozen,
    Moved,
    AwaitingReplacement,
    Adopted,
    Succeeded,
    Failed,
}

impl MigrationPhase {
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::Frozen | Self::Moved | Self::AwaitingReplacement | Self::Adopted
        )
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VessiMigrationSpec {
    pub pod_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_downtime_ms: Option<u64>,
    #[serde(default = "default_true")]
    pub delete_source: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VessiMigrationStatus {
    #[serde(default)]
    pub phase: MigrationPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_pod: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dest_pod: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dest_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_worker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dest_worker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_container_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dest_container_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dest_ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub freeze_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopt_ready_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<String>,
}

#[derive(Clone, Debug)]
pub struct VessiMigration {
    pub namespace: String,
    pub name: String,
    pub raw: Value,
    pub spec: VessiMigrationSpec,
    pub status: VessiMigrationStatus,
}

impl VessiMigration {
    pub fn key(&self) -> String {
        format!("{}/{}", self.namespace, self.name)
    }

    pub fn from_value(raw: Value) -> Result<Self, MigratorError> {
        let name = raw
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                MigratorError::Validation("VessiMigration missing metadata.name".to_string())
            })?
            .to_string();
        let namespace = raw
            .pointer("/metadata/namespace")
            .and_then(Value::as_str)
            .unwrap_or("default")
            .to_string();
        let spec_val = raw
            .get("spec")
            .cloned()
            .ok_or_else(|| MigratorError::Validation("VessiMigration missing spec".to_string()))?;
        let spec: VessiMigrationSpec = serde_json::from_value(spec_val)
            .map_err(|e| MigratorError::Validation(format!("invalid VessiMigration spec: {e}")))?;
        let status: VessiMigrationStatus = match raw.get("status") {
            Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| {
                MigratorError::Validation(format!("invalid VessiMigration status: {e}"))
            })?,
            _ => VessiMigrationStatus::default(),
        };
        Ok(Self {
            namespace,
            name,
            raw,
            spec,
            status,
        })
    }

    pub fn to_updated_value(&self) -> Result<Value, MigratorError> {
        let mut obj = self.raw.clone();
        let status_val = serde_json::to_value(&self.status).map_err(|e| {
            MigratorError::Other(format!("failed serializing VessiMigration status: {e}"))
        })?;
        obj.as_object_mut()
            .ok_or_else(|| MigratorError::Other("VessiMigration object is not a map".to_string()))?
            .insert("status".to_string(), status_val);
        Ok(obj)
    }
}

pub fn build_vessimigration_object(
    namespace: &str,
    name: &str,
    spec: &VessiMigrationSpec,
) -> Result<Value, MigratorError> {
    build_vessimigration_object_with_labels(namespace, name, BTreeMap::new(), spec)
}

pub fn build_vessimigration_object_with_labels(
    namespace: &str,
    name: &str,
    labels: BTreeMap<String, String>,
    spec: &VessiMigrationSpec,
) -> Result<Value, MigratorError> {
    let spec_val = serde_json::to_value(spec).map_err(|e| {
        MigratorError::Other(format!("failed serializing VessiMigration spec: {e}"))
    })?;
    let mut meta = json!({
        "name": name,
        "namespace": namespace,
    });
    if !labels.is_empty() {
        meta["labels"] = serde_json::to_value(labels).map_err(|e| {
            MigratorError::Other(format!("failed serializing VessiMigration labels: {e}"))
        })?;
    }
    Ok(json!({
        "apiVersion": CRD_API_VERSION,
        "kind": CRD_KIND,
        "metadata": meta,
        "spec": spec_val,
    }))
}

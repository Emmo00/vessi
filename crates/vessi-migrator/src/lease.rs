use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::json;
use tracing::warn;

use crate::error::MigratorError;
use crate::kube::KubeClient;

#[derive(Clone, Debug)]
pub struct LeaseManager {
    pub namespace: String,
    pub name: String,
    pub holder_identity: String,
    pub lease_duration: Duration,
}

impl LeaseManager {
    pub fn new(
        namespace: impl Into<String>,
        name: impl Into<String>,
        holder_identity: impl Into<String>,
        lease_duration: Duration,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            holder_identity: holder_identity.into(),
            lease_duration,
        }
    }

    pub async fn try_acquire_or_renew(
        &self,
        kube: &Arc<dyn KubeClient>,
    ) -> Result<bool, MigratorError> {
        let now = Utc::now();
        let now_str = now.to_rfc3339_opts(SecondsFormat::Micros, true);
        let dur_secs = self.lease_duration.as_secs().max(1);

        let existing = kube
            .get_optional_object("lease", &self.namespace, &self.name)
            .await?;

        let Some(mut lease) = existing else {
            let new_lease = json!({
                "apiVersion": "coordination.k8s.io/v1",
                "kind": "Lease",
                "metadata": {
                    "name": self.name,
                    "namespace": self.namespace,
                },
                "spec": {
                    "holderIdentity": self.holder_identity,
                    "leaseDurationSeconds": dur_secs,
                    "acquireTime": now_str,
                    "renewTime": now_str,
                    "leaseTransitions": 0,
                }
            });
            return match kube.create_object(&self.namespace, &new_lease).await {
                Ok(_) => Ok(true),
                Err(err) => {
                    warn!(error = %err, "failed creating leader lease (likely lost race)");
                    Ok(false)
                }
            };
        };

        let cur_holder = lease
            .pointer("/spec/holderIdentity")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let cur_dur_secs = lease
            .pointer("/spec/leaseDurationSeconds")
            .and_then(|v| v.as_u64())
            .unwrap_or(dur_secs);
        let cur_transitions = lease
            .pointer("/spec/leaseTransitions")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let is_ours = cur_holder == self.holder_identity;
        let is_expired = lease
            .pointer("/spec/renewTime")
            .and_then(|v| v.as_str())
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc) + chrono::Duration::seconds(cur_dur_secs as i64) < now)
            .unwrap_or(true);

        if !is_ours && !is_expired {
            return Ok(false);
        }

        let spec = lease
            .as_object_mut()
            .and_then(|o| o.get_mut("spec"))
            .and_then(|v| v.as_object_mut())
            .ok_or_else(|| MigratorError::Kube("Lease missing spec object".to_string()))?;
        spec.insert("holderIdentity".to_string(), json!(self.holder_identity));
        spec.insert("leaseDurationSeconds".to_string(), json!(dur_secs));
        spec.insert("renewTime".to_string(), json!(now_str));
        if !is_ours {
            spec.insert("acquireTime".to_string(), json!(now_str));
            spec.insert("leaseTransitions".to_string(), json!(cur_transitions + 1));
        }

        match kube.replace_object(&self.namespace, &lease).await {
            Ok(_) => Ok(true),
            Err(err) => {
                warn!(error = %err, "failed updating leader lease (CAS conflict or transient error)");
                Ok(false)
            }
        }
    }
}

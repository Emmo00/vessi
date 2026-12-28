use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const MANIFEST_VERSION: u32 = 1;
pub const MANIFEST_FILENAME: &str = "manifest.json";

#[derive(Debug, Error)]
pub enum CheckpointError {
    #[error("io error at {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("manifest json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported manifest version {0} (expected {MANIFEST_VERSION})")]
    UnsupportedVersion(u32),
    #[error("incompatible checkpoint: {0}")]
    Incompatible(String),
}

/// On-disk checkpoint manifest. Stores environment variable names and SHA-256
/// hashes of values — never plaintext secret values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointManifest {
    pub version: u32,
    pub point_id: String,
    pub container_name: String,
    pub image_ref: String,
    pub image_digest: String,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub workdir: String,
    pub user: String,
    pub env_hashes: BTreeMap<String, String>,
    pub cpus: u32,
    pub memory_bytes: u64,
    pub network_id: String,
    pub deny_egress: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreExpectation {
    pub container_name: String,
    pub image_ref: String,
    pub image_digest: Option<String>,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub workdir: String,
    pub user: String,
    pub env_hashes: BTreeMap<String, String>,
    pub cpus: Option<u32>,
    pub memory_bytes: Option<u64>,
}

pub fn hash_env_map(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    env.iter()
        .map(|(k, v)| {
            let mut hasher = Sha256::new();
            hasher.update(v.as_bytes());
            (k.clone(), hex::encode(hasher.finalize()))
        })
        .collect()
}

pub fn write_manifest(dir: &Path, manifest: &CheckpointManifest) -> Result<(), CheckpointError> {
    fs::create_dir_all(dir).map_err(|source| CheckpointError::Io {
        path: dir.display().to_string(),
        source,
    })?;
    let tmp = dir.join(format!("{MANIFEST_FILENAME}.tmp"));
    let dst = dir.join(MANIFEST_FILENAME);
    let bytes = serde_json::to_vec_pretty(manifest)?;

    let mut file = File::create(&tmp).map_err(|source| CheckpointError::Io {
        path: tmp.display().to_string(),
        source,
    })?;
    file.write_all(&bytes)
        .map_err(|source| CheckpointError::Io {
            path: tmp.display().to_string(),
            source,
        })?;
    file.sync_all().map_err(|source| CheckpointError::Io {
        path: tmp.display().to_string(),
        source,
    })?;
    drop(file);

    fs::rename(&tmp, &dst).map_err(|source| CheckpointError::Io {
        path: dst.display().to_string(),
        source,
    })?;
    Ok(())
}

pub fn read_manifest(dir: &Path) -> Result<CheckpointManifest, CheckpointError> {
    let path = dir.join(MANIFEST_FILENAME);
    let raw = fs::read_to_string(&path).map_err(|source| CheckpointError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let manifest: CheckpointManifest = serde_json::from_str(&raw)?;
    if manifest.version != MANIFEST_VERSION {
        return Err(CheckpointError::UnsupportedVersion(manifest.version));
    }
    Ok(manifest)
}

/// Strict compatibility check shared by `RestorePod` and annotation-based restore.
pub fn validate_restore_compat(
    manifest: &CheckpointManifest,
    expected: &RestoreExpectation,
) -> Result<(), CheckpointError> {
    if manifest.version != MANIFEST_VERSION {
        return Err(CheckpointError::UnsupportedVersion(manifest.version));
    }
    if manifest.container_name != expected.container_name {
        return Err(CheckpointError::Incompatible(format!(
            "container name mismatch: checkpoint has '{}', request has '{}'",
            manifest.container_name, expected.container_name
        )));
    }
    if manifest.image_ref != expected.image_ref {
        return Err(CheckpointError::Incompatible(format!(
            "image mismatch: checkpoint has '{}', request has '{}'",
            manifest.image_ref, expected.image_ref
        )));
    }
    if let Some(ref digest) = expected.image_digest
        && !manifest.image_digest.is_empty()
        && manifest.image_digest != *digest
    {
        return Err(CheckpointError::Incompatible(format!(
            "image digest mismatch: checkpoint has '{}', request has '{digest}'",
            manifest.image_digest
        )));
    }
    if manifest.command != expected.command {
        return Err(CheckpointError::Incompatible(format!(
            "command mismatch: checkpoint has {:?}, request has {:?}",
            manifest.command, expected.command
        )));
    }
    if manifest.args != expected.args {
        return Err(CheckpointError::Incompatible(format!(
            "args mismatch: checkpoint has {:?}, request has {:?}",
            manifest.args, expected.args
        )));
    }
    if manifest.workdir != expected.workdir {
        return Err(CheckpointError::Incompatible(format!(
            "workdir mismatch: checkpoint has '{}', request has '{}'",
            manifest.workdir, expected.workdir
        )));
    }
    if manifest.user != expected.user {
        return Err(CheckpointError::Incompatible(format!(
            "user mismatch: checkpoint has '{}', request has '{}'",
            manifest.user, expected.user
        )));
    }
    if manifest.env_hashes != expected.env_hashes {
        return Err(CheckpointError::Incompatible(
            "environment mismatch: variable names or value hashes differ from checkpoint"
                .to_string(),
        ));
    }
    if let Some(cpus) = expected.cpus
        && manifest.cpus != cpus
    {
        return Err(CheckpointError::Incompatible(format!(
            "cpu mismatch: checkpoint has {}, request has {cpus}",
            manifest.cpus
        )));
    }
    if let Some(mem) = expected.memory_bytes
        && manifest.memory_bytes != mem
    {
        return Err(CheckpointError::Incompatible(format!(
            "memory mismatch: checkpoint has {}, request has {mem}",
            manifest.memory_bytes
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_manifest_and_expectation() -> (CheckpointManifest, RestoreExpectation) {
        let mut env = BTreeMap::new();
        env.insert("APP_MODE".to_string(), "warm".to_string());
        let env_hashes = hash_env_map(&env);
        let manifest = CheckpointManifest {
            version: MANIFEST_VERSION,
            point_id: "pnt_123".to_string(),
            container_name: "app".to_string(),
            image_ref: "example.com/demo:1".to_string(),
            image_digest: "sha256:abc".to_string(),
            command: vec!["/app".to_string()],
            args: vec!["--port=8080".to_string()],
            workdir: "/srv".to_string(),
            user: "1000".to_string(),
            env_hashes: env_hashes.clone(),
            cpus: 1,
            memory_bytes: 1024 * 1024 * 1024,
            network_id: "net_1".to_string(),
            deny_egress: false,
        };
        let expected = RestoreExpectation {
            container_name: "app".to_string(),
            image_ref: "example.com/demo:1".to_string(),
            image_digest: Some("sha256:abc".to_string()),
            command: vec!["/app".to_string()],
            args: vec!["--port=8080".to_string()],
            workdir: "/srv".to_string(),
            user: "1000".to_string(),
            env_hashes,
            cpus: Some(1),
            memory_bytes: Some(1024 * 1024 * 1024),
        };
        (manifest, expected)
    }

    #[test]
    fn r11_manifest_stores_no_plaintext_env_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (manifest, _) = sample_manifest_and_expectation();
        write_manifest(dir.path(), &manifest).expect("write");
        let raw = fs::read_to_string(dir.path().join(MANIFEST_FILENAME)).expect("read raw");
        assert!(!raw.contains("\"warm\""));
        assert_eq!(read_manifest(dir.path()).expect("read"), manifest);
    }

    #[test]
    fn r11_rejects_every_compatibility_mismatch() {
        let (m, base) = sample_manifest_and_expectation();
        assert!(validate_restore_compat(&m, &base).is_ok());

        let mut e = base.clone();
        e.container_name = "other".to_string();
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.image_ref = "example.com/demo:2".to_string();
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.image_digest = Some("sha256:def".to_string());
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.command = vec!["/other".to_string()];
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.args = vec!["--port=9090".to_string()];
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.workdir = "/tmp".to_string();
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.user = "0".to_string();
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        let mut other_env = BTreeMap::new();
        other_env.insert("APP_MODE".to_string(), "cold".to_string());
        e.env_hashes = hash_env_map(&other_env);
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.cpus = Some(2);
        assert!(validate_restore_compat(&m, &e).is_err());

        let mut e = base.clone();
        e.memory_bytes = Some(2 * 1024 * 1024 * 1024);
        assert!(validate_restore_compat(&m, &e).is_err());
    }
}

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StateError {
    #[error("io error at {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("state json error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SandboxPhase {
    Ready,
    NotReady,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxRecord {
    pub id: String,
    pub name: String,
    pub namespace: String,
    pub uid: String,
    pub attempt: u32,
    pub phase: SandboxPhase,
    pub created_at_ns: i64,
    pub log_directory: String,
    pub annotations: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
    pub restore_from: Option<String>,
    pub ip: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContainerPhase {
    Created,
    Running,
    Exited,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageRecord {
    pub id: String,
    pub image_ref: String,
    pub size_bytes: u64,
    pub repo_tags: Vec<String>,
    pub repo_digests: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContainerRecord {
    pub id: String,
    pub sandbox_id: String,
    pub name: String,
    pub attempt: u32,
    pub image_ref: String,
    pub image_digest: String,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub workdir: Option<String>,
    pub user: Option<String>,
    pub env: BTreeMap<String, String>,
    pub cpus: u32,
    pub memory_bytes: u64,
    pub base_disk_id: Option<String>,
    pub boot_disk_id: Option<String>,
    pub machine_id: Option<String>,
    pub from_point_id: Option<String>,
    pub deny_egress: bool,
    pub log_path: String,
    pub phase: ContainerPhase,
    pub created_at_ns: i64,
    pub started_at_ns: Option<i64>,
    pub finished_at_ns: Option<i64>,
    pub exit_code: Option<i32>,
    pub reason: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VessiState {
    pub network_id: Option<String>,
    pub images: BTreeMap<String, ImageRecord>,
    pub sandboxes: BTreeMap<String, SandboxRecord>,
    pub containers: BTreeMap<String, ContainerRecord>,
}

pub struct StateStore {
    dir: PathBuf,
    path: PathBuf,
}

impl StateStore {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let path = dir.join("state.json");
        Self { dir, path }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn checkpoints_dir(&self) -> PathBuf {
        self.dir.join("checkpoints")
    }

    pub fn load(&self) -> Result<VessiState, StateError> {
        if !self.path.exists() {
            return Ok(VessiState::default());
        }
        let data = fs::read_to_string(&self.path).map_err(|source| StateError::Io {
            path: self.path.display().to_string(),
            source,
        })?;
        Ok(serde_json::from_str(&data)?)
    }

    /// Atomically persists state via `state.json.tmp` + `sync_all` + `rename`.
    pub fn save(&self, state: &VessiState) -> Result<(), StateError> {
        fs::create_dir_all(&self.dir).map_err(|source| StateError::Io {
            path: self.dir.display().to_string(),
            source,
        })?;
        let tmp_path = self.dir.join("state.json.tmp");
        let bytes = serde_json::to_vec_pretty(state)?;

        let mut file = File::create(&tmp_path).map_err(|source| StateError::Io {
            path: tmp_path.display().to_string(),
            source,
        })?;
        file.write_all(&bytes).map_err(|source| StateError::Io {
            path: tmp_path.display().to_string(),
            source,
        })?;
        file.sync_all().map_err(|source| StateError::Io {
            path: tmp_path.display().to_string(),
            source,
        })?;
        drop(file);

        fs::rename(&tmp_path, &self.path).map_err(|source| StateError::Io {
            path: self.path.display().to_string(),
            source,
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_save_and_load_roundtrip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = StateStore::new(dir.path());
        assert_eq!(store.load().expect("empty load"), VessiState::default());

        let mut state = VessiState {
            network_id: Some("net_abc".to_string()),
            ..VessiState::default()
        };
        state.images.insert(
            "dsk_img1".to_string(),
            ImageRecord {
                id: "dsk_img1".to_string(),
                image_ref: "docker.io/library/busybox:1.37".to_string(),
                size_bytes: 4096,
                repo_tags: vec!["docker.io/library/busybox:1.37".to_string()],
                repo_digests: vec![],
            },
        );
        state.sandboxes.insert(
            "sbx-1".to_string(),
            SandboxRecord {
                id: "sbx-1".to_string(),
                name: "pod-a".to_string(),
                namespace: "default".to_string(),
                uid: "uid-1".to_string(),
                attempt: 0,
                phase: SandboxPhase::Ready,
                created_at_ns: 42,
                log_directory: "/var/log/pods/default_pod-a_uid-1".to_string(),
                annotations: BTreeMap::new(),
                labels: BTreeMap::new(),
                restore_from: None,
                ip: Some("10.64.0.2".to_string()),
            },
        );

        store.save(&state).expect("save");
        assert_eq!(store.load().expect("reload"), state);
        assert!(!dir.path().join("state.json.tmp").exists());
    }
}

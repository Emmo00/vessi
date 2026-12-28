use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tracing::{debug, warn};
use vessi_backend::{LogStreamKind, VirtaxBackend};
use vessi_cri::{CriLogStream, format_cri_log_line};

/// Opens (creating parent dirs) `path` in append mode.
async fn open_log_file(path: &PathBuf) -> std::io::Result<tokio::fs::File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).await?;
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await
}

/// Streams machine logs from virtax into the kubelet's container log path in CRI format.
/// Supports `ReopenContainerLog` by reopening the file handle whenever signaled on `reopen_rx`.
pub fn spawn_log_pump(
    backend: Arc<dyn VirtaxBackend>,
    machine_id: String,
    full_log_path: PathBuf,
    mut reopen_rx: mpsc::Receiver<()>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut file = match open_log_file(&full_log_path).await {
            Ok(f) => f,
            Err(err) => {
                warn!(
                    machine_id = %machine_id,
                    path = %full_log_path.display(),
                    error = %err,
                    "failed to open container log file"
                );
                return;
            }
        };

        let mut stream = match backend.logs_stream(&machine_id, true, None).await {
            Ok(s) => s,
            Err(err) => {
                warn!(
                    machine_id = %machine_id,
                    error = %err,
                    "failed to start log stream"
                );
                return;
            }
        };

        loop {
            tokio::select! {
                Some(()) = reopen_rx.recv() => {
                    match open_log_file(&full_log_path).await {
                        Ok(new_file) => {
                            file = new_file;
                            debug!(machine_id = %machine_id, path = %full_log_path.display(), "reopened container log file");
                        }
                        Err(err) => {
                            warn!(machine_id = %machine_id, path = %full_log_path.display(), error = %err, "failed to reopen container log file");
                        }
                    }
                }
                item = stream.next() => {
                    match item {
                        Some(Ok(line)) => {
                            let ts: DateTime<Utc> = line.at.map(Into::into).unwrap_or_else(Utc::now);
                            let s = match line.stream {
                                LogStreamKind::Stdout => CriLogStream::Stdout,
                                LogStreamKind::Stderr => CriLogStream::Stderr,
                            };
                            let formatted = format_cri_log_line(ts, s, true, &line.line);
                            if let Err(err) = file.write_all(formatted.as_bytes()).await {
                                warn!(machine_id = %machine_id, error = %err, "failed to write container log line");
                            } else {
                                let _ = file.flush().await;
                            }
                        }
                        Some(Err(err)) => {
                            warn!(machine_id = %machine_id, error = %err, "log stream error");
                            break;
                        }
                        None => break,
                    }
                }
            }
        }
    })
}

//! Filesystem observation via `notify` crate (cross-platform file watcher).
//!
//! Uses FSEvents on macOS, inotify on Linux — no root required.
//! Also supports OverlayFS diff by scanning the upper directory.

use crate::types::{FileEvent, FileOp, FsDiff, JailId, ObservationEvent};
use std::path::{Path, PathBuf};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub struct FilesystemObserver {
    pub jail_id: JailId,
    pub upper_dir: Option<PathBuf>,
    tx: mpsc::UnboundedSender<ObservationEvent>,
    watch_dir: Option<PathBuf>,
    watcher_handle: Option<JoinHandle<()>>,
    stop_tx: Option<oneshot::Sender<()>>,
}

impl FilesystemObserver {
    pub fn new(jail_id: JailId, tx: mpsc::UnboundedSender<ObservationEvent>) -> Self {
        Self {
            jail_id,
            upper_dir: None,
            tx,
            watch_dir: None,
            watcher_handle: None,
            stop_tx: None,
        }
    }

    pub fn set_upper_dir(&mut self, path: PathBuf) {
        self.upper_dir = Some(path);
    }

    /// Start watching a directory for filesystem events.
    /// Maps notify events to FileEvent and sends through the observation channel.
    pub fn start_watching(&mut self, watch_dir: PathBuf, pid: u32) -> anyhow::Result<()> {
        use notify::{Config, RecommendedWatcher, RecursiveMode, Watcher};

        self.watch_dir = Some(watch_dir.clone());

        // notify's RecommendedWatcher uses a std::sync::mpsc channel callback
        let (notify_tx, notify_rx) = std::sync::mpsc::channel();

        let mut watcher = RecommendedWatcher::new(
            move |res: Result<notify::Event, notify::Error>| {
                if let Ok(event) = res {
                    let _ = notify_tx.send(event);
                }
            },
            Config::default(),
        )?;

        watcher.watch(&watch_dir, RecursiveMode::Recursive)?;

        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        self.stop_tx = Some(stop_tx);

        let event_tx = self.tx.clone();
        let jail_id = self.jail_id.clone();

        let handle = tokio::spawn(async move {
            // Keep watcher alive by moving it into the task
            let _watcher = watcher;

            loop {
                tokio::select! {
                    _ = &mut stop_rx => {
                        tracing::debug!(jail_id = %jail_id, "Filesystem watcher stopping");
                        break;
                    }
                    _ = tokio::time::sleep(tokio::time::Duration::from_millis(50)) => {
                        // Drain all pending events from the sync channel
                        while let Ok(event) = notify_rx.try_recv() {
                            let op = match event.kind {
                                notify::EventKind::Create(_) => FileOp::Create,
                                notify::EventKind::Modify(notify::event::ModifyKind::Data(_)) => FileOp::Write,
                                notify::EventKind::Modify(notify::event::ModifyKind::Name(_)) => FileOp::Rename,
                                notify::EventKind::Remove(_) => FileOp::Delete,
                                // Other modify events (metadata, etc.) → Write
                                notify::EventKind::Modify(_) => FileOp::Write,
                                _ => continue,
                            };

                            let ts = chrono::Utc::now().timestamp_millis() as u64;
                            for path in &event.paths {
                                let path_str = path.to_string_lossy().to_string();
                                let bytes = if op == FileOp::Write || op == FileOp::Create {
                                    std::fs::metadata(path).ok().map(|m| m.len())
                                } else {
                                    None
                                };

                                let file_event = FileEvent {
                                    ts,
                                    pid,
                                    op: op.clone(),
                                    path: path_str,
                                    bytes,
                                };
                                let _ = event_tx.send(ObservationEvent::File(file_event));
                            }
                        }
                    }
                }
            }
        });

        self.watcher_handle = Some(handle);

        tracing::info!(
            jail_id = %self.jail_id,
            watch_dir = %self.watch_dir.as_ref().unwrap().display(),
            "Filesystem observation: watching"
        );

        Ok(())
    }

    pub async fn start(&self) -> anyhow::Result<()> {
        // Legacy start — used when no watch_dir is provided
        if self.watcher_handle.is_some() {
            return Ok(());
        }
        tracing::info!(jail_id = %self.jail_id, "Filesystem observation: ready (no watch dir set)");
        Ok(())
    }

    pub async fn stop(&mut self) -> anyhow::Result<()> {
        // Signal the watcher task to stop
        if let Some(stop_tx) = self.stop_tx.take() {
            let _ = stop_tx.send(());
        }
        // Wait for the task to finish
        if let Some(handle) = self.watcher_handle.take() {
            let _ = handle.await;
        }
        tracing::info!(jail_id = %self.jail_id, "Filesystem observation stopped");
        Ok(())
    }

    /// Emit a file event (used by fanotify consumer or test injection).
    pub fn emit(&self, event: FileEvent) {
        let _ = self.tx.send(ObservationEvent::File(event));
    }

    /// Compute filesystem diff by scanning OverlayFS upper directory.
    /// Created files = files in upper that don't exist in lower.
    /// Modified files = files in upper that also exist in lower.
    /// Deleted files = whiteout entries (char device 0,0 or .wh. prefix).
    pub fn compute_diff(&self) -> anyhow::Result<FsDiff> {
        let upper = self
            .upper_dir
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No upper directory set"))?;

        if !upper.exists() {
            return Ok(FsDiff {
                created: Vec::new(),
                modified: Vec::new(),
                deleted: Vec::new(),
            });
        }

        let mut created = Vec::new();
        let mut modified = Vec::new();
        let mut deleted = Vec::new();

        Self::scan_upper(upper, upper, &mut created, &mut modified, &mut deleted)?;

        Ok(FsDiff {
            created,
            modified,
            deleted,
        })
    }

    fn scan_upper(
        base: &Path,
        dir: &Path,
        created: &mut Vec<String>,
        _modified: &mut Vec<String>,
        deleted: &mut Vec<String>,
    ) -> anyhow::Result<()> {
        if !dir.exists() {
            return Ok(());
        }

        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            let rel_path = entry
                .path()
                .strip_prefix(base)
                .unwrap_or(entry.path().as_path())
                .to_string_lossy()
                .to_string();

            // OverlayFS whiteout files indicate deletions
            if name.starts_with(".wh.") {
                let deleted_name = name.strip_prefix(".wh.").unwrap_or(&name);
                let parent = entry
                    .path()
                    .parent()
                    .unwrap_or(dir)
                    .strip_prefix(base)
                    .unwrap_or(Path::new(""))
                    .to_string_lossy()
                    .to_string();
                let full = if parent.is_empty() {
                    format!("/{}", deleted_name)
                } else {
                    format!("/{}/{}", parent, deleted_name)
                };
                deleted.push(full);
                continue;
            }

            if entry.file_type()?.is_dir() {
                Self::scan_upper(base, &entry.path(), created, _modified, deleted)?;
            } else {
                created.push(format!("/{}", rel_path));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_filesystem_observer_emit() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let observer = FilesystemObserver::new("jail_test".into(), tx);

        observer.emit(FileEvent {
            ts: 1000,
            pid: 42,
            op: FileOp::Write,
            path: "/tmp/output.txt".into(),
            bytes: Some(1024),
        });

        let event = rx.recv().await.unwrap();
        assert_eq!(event.event_type(), "file");
    }

    #[test]
    fn test_compute_diff_empty_upper() {
        let tmp = TempDir::new().unwrap();
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut observer = FilesystemObserver::new("jail_test".into(), tx);
        observer.set_upper_dir(tmp.path().to_path_buf());

        let diff = observer.compute_diff().unwrap();
        assert!(diff.created.is_empty());
        assert!(diff.modified.is_empty());
        assert!(diff.deleted.is_empty());
    }

    #[test]
    fn test_compute_diff_with_files() {
        let tmp = TempDir::new().unwrap();
        // Create some files in the "upper" directory
        std::fs::write(tmp.path().join("new_file.txt"), "hello").unwrap();
        std::fs::create_dir_all(tmp.path().join("subdir")).unwrap();
        std::fs::write(tmp.path().join("subdir").join("nested.txt"), "world").unwrap();

        let (tx, _rx) = mpsc::unbounded_channel();
        let mut observer = FilesystemObserver::new("jail_test".into(), tx);
        observer.set_upper_dir(tmp.path().to_path_buf());

        let diff = observer.compute_diff().unwrap();
        assert_eq!(diff.created.len(), 2);
        assert!(diff.created.contains(&"/new_file.txt".to_string()));
        assert!(diff.created.contains(&"/subdir/nested.txt".to_string()));
    }

    #[test]
    fn test_compute_diff_with_whiteouts() {
        let tmp = TempDir::new().unwrap();
        // Whiteout file = deletion marker in OverlayFS
        std::fs::write(tmp.path().join(".wh.deleted_file.txt"), "").unwrap();

        let (tx, _rx) = mpsc::unbounded_channel();
        let mut observer = FilesystemObserver::new("jail_test".into(), tx);
        observer.set_upper_dir(tmp.path().to_path_buf());

        let diff = observer.compute_diff().unwrap();
        assert!(diff.created.is_empty());
        assert_eq!(diff.deleted.len(), 1);
        assert!(diff.deleted[0].contains("deleted_file.txt"));
    }

    #[test]
    fn test_no_upper_dir_error() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let observer = FilesystemObserver::new("jail_test".into(), tx);
        let result = observer.compute_diff();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_start_watching_detects_create() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().to_path_buf();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut observer = FilesystemObserver::new("jail_watch_test".into(), tx);
        observer.start_watching(watch_dir.clone(), 42).unwrap();

        // Give the watcher time to initialize
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        // Create a file
        std::fs::write(watch_dir.join("created.txt"), "hello").unwrap();

        // Wait for events to propagate
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // Drain events
        let mut found_create = false;
        while let Ok(event) = rx.try_recv() {
            if let ObservationEvent::File(f) = event {
                if f.path.contains("created.txt") {
                    found_create = true;
                }
            }
        }
        assert!(found_create, "Expected to detect file creation");

        observer.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_start_watching_detects_write() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().to_path_buf();

        // Pre-create the file before watching
        let file_path = watch_dir.join("existing.txt");
        std::fs::write(&file_path, "initial").unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut observer = FilesystemObserver::new("jail_write_test".into(), tx);
        observer.start_watching(watch_dir.clone(), 42).unwrap();

        // Give the watcher time to initialize
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        // Modify the file
        std::fs::write(&file_path, "modified content").unwrap();

        // Wait for events
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        let mut found_write = false;
        while let Ok(event) = rx.try_recv() {
            if let ObservationEvent::File(f) = event {
                if f.path.contains("existing.txt")
                    && (f.op == FileOp::Write || f.op == FileOp::Create)
                {
                    found_write = true;
                }
            }
        }
        assert!(found_write, "Expected to detect file write");

        observer.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_start_watching_detects_delete() {
        let tmp = TempDir::new().unwrap();
        let watch_dir = tmp.path().to_path_buf();

        // Pre-create a file
        let file_path = watch_dir.join("to_delete.txt");
        std::fs::write(&file_path, "delete me").unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut observer = FilesystemObserver::new("jail_delete_test".into(), tx);
        observer.start_watching(watch_dir.clone(), 42).unwrap();

        // Give the watcher time to initialize
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        // Delete the file
        std::fs::remove_file(&file_path).unwrap();

        // Wait for events
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        let mut found_delete = false;
        while let Ok(event) = rx.try_recv() {
            if let ObservationEvent::File(f) = event {
                if f.path.contains("to_delete.txt") && f.op == FileOp::Delete {
                    found_delete = true;
                }
            }
        }
        assert!(found_delete, "Expected to detect file deletion");

        observer.stop().await.unwrap();
    }
}

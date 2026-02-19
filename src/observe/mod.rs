pub mod filesystem;
pub mod network;
pub mod process;
pub mod syscall;

use crate::types::{JailId, ObservationEvent, ObserveConfig};
use std::path::PathBuf;
use tokio::sync::mpsc;

/// Central observer orchestrator.
/// Collects events from all observation layers and dispatches them.
pub struct Observer {
    pub config: ObserveConfig,
    pub jail_id: JailId,
    pub tx: mpsc::UnboundedSender<ObservationEvent>,
    pub rx: mpsc::UnboundedReceiver<ObservationEvent>,
    fs_observer: Option<filesystem::FilesystemObserver>,
    net_observer: Option<network::NetworkObserver>,
}

impl Observer {
    pub fn new(jail_id: JailId, config: ObserveConfig) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            config,
            jail_id,
            tx,
            rx,
            fs_observer: None,
            net_observer: None,
        }
    }

    /// Get a sender handle for an observation layer to push events.
    pub fn sender(&self) -> mpsc::UnboundedSender<ObservationEvent> {
        self.tx.clone()
    }

    /// Start all enabled observation layers with a target PID and watch directory.
    pub fn start_with_pid(&mut self, pid: u32, watch_dir: PathBuf) -> anyhow::Result<()> {
        if self.config.filesystem {
            let mut fs_obs =
                filesystem::FilesystemObserver::new(self.jail_id.clone(), self.tx.clone());
            if let Err(e) = fs_obs.start_watching(watch_dir, pid) {
                tracing::warn!(jail_id = %self.jail_id, error = %e, "Failed to start filesystem watcher");
            }
            self.fs_observer = Some(fs_obs);
        }

        if self.config.network {
            let mut net_obs = network::NetworkObserver::new(self.jail_id.clone(), self.tx.clone());
            if let Err(e) = net_obs.start_monitoring(pid) {
                tracing::warn!(jail_id = %self.jail_id, error = %e, "Failed to start network monitor");
            }
            self.net_observer = Some(net_obs);
        }

        if self.config.syscalls {
            tracing::info!(jail_id = %self.jail_id, "Syscall observation: enabled (requires Linux + eBPF)");
        }
        if self.config.processes {
            tracing::info!(jail_id = %self.jail_id, "Process observation: enabled");
        }

        Ok(())
    }

    /// Start all enabled observation layers (legacy — no PID/watchdir).
    pub async fn start(&self) -> anyhow::Result<()> {
        if self.config.syscalls {
            tracing::info!(jail_id = %self.jail_id, "Syscall observation: enabled (requires Linux + eBPF)");
        }
        if self.config.filesystem {
            tracing::info!(jail_id = %self.jail_id, "Filesystem observation: enabled");
        }
        if self.config.network {
            tracing::info!(jail_id = %self.jail_id, "Network observation: enabled");
        }
        if self.config.processes {
            tracing::info!(jail_id = %self.jail_id, "Process observation: enabled");
        }
        Ok(())
    }

    pub async fn stop(&mut self) -> anyhow::Result<()> {
        if let Some(ref mut obs) = self.fs_observer {
            obs.stop().await?;
        }
        if let Some(ref mut obs) = self.net_observer {
            obs.stop().await?;
        }
        tracing::info!(jail_id = %self.jail_id, "Stopping observers");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ObservationEvent, SyscallEvent};

    #[test]
    fn test_observer_creation() {
        let observer = Observer::new("jail_test".into(), ObserveConfig::default());
        assert_eq!(observer.jail_id, "jail_test");
        assert!(observer.config.syscalls);
    }

    #[tokio::test]
    async fn test_observer_event_channel() {
        let mut observer = Observer::new("jail_test".into(), ObserveConfig::default());
        let tx = observer.sender();

        let event = ObservationEvent::Syscall(SyscallEvent {
            ts: 100,
            pid: 1,
            tid: 1,
            comm: "test".into(),
            nr: 1,
            args: [0; 6],
            ret: 0,
            dur_ns: 50,
        });

        tx.send(event).unwrap();
        let received = observer.rx.recv().await.unwrap();
        assert_eq!(received.event_type(), "syscall");
        assert_eq!(received.timestamp(), 100);
    }
}

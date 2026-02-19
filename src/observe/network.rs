//! Network observation via `lsof` polling (cross-platform, no root required).
//!
//! Monitors TCP/UDP connections for a process and its children by polling
//! `lsof -i -n -P -p PID` every 500ms. Emits NetworkEvent for new connections.
//!
//! On Linux, optionally uses /proc/PID/net/tcp as a faster alternative.

use crate::types::{JailId, NetDirection, NetworkEvent, NetworkSummary, ObservationEvent};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub struct NetworkObserver {
    pub jail_id: JailId,
    pub veth_name: Option<String>,
    tx: mpsc::UnboundedSender<ObservationEvent>,
    pid: Option<u32>,
    monitor_handle: Option<JoinHandle<()>>,
    stop_tx: Option<oneshot::Sender<()>>,
    known_connections: Arc<Mutex<HashSet<String>>>,
}

impl NetworkObserver {
    pub fn new(jail_id: JailId, tx: mpsc::UnboundedSender<ObservationEvent>) -> Self {
        Self {
            jail_id,
            veth_name: None,
            tx,
            pid: None,
            monitor_handle: None,
            stop_tx: None,
            known_connections: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn set_veth(&mut self, name: String) {
        self.veth_name = Some(name);
    }

    /// Start monitoring network connections for a process and its children.
    /// Polls lsof every 500ms, emits NetworkEvent for new connections.
    pub fn start_monitoring(&mut self, pid: u32) -> anyhow::Result<()> {
        self.pid = Some(pid);

        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        self.stop_tx = Some(stop_tx);

        let event_tx = self.tx.clone();
        let jail_id = self.jail_id.clone();
        let known = self.known_connections.clone();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => {
                        tracing::debug!(jail_id = %jail_id, "Network monitor stopping");
                        break;
                    }
                    _ = tokio::time::sleep(tokio::time::Duration::from_millis(500)) => {
                        // Collect all PIDs (parent + children)
                        let mut pids = vec![pid];
                        pids.extend(get_child_pids(pid).await);

                        // Run lsof for all PIDs
                        let pid_list = pids.iter().map(|p| p.to_string()).collect::<Vec<_>>().join(",");
                        let output = tokio::process::Command::new("lsof")
                            .args(["-i", "-n", "-P", "-p", &pid_list])
                            .output()
                            .await;

                        let output = match output {
                            Ok(o) => o,
                            Err(_) => continue,
                        };

                        let stdout = String::from_utf8_lossy(&output.stdout);
                        let ts = chrono::Utc::now().timestamp_millis() as u64;

                        for line in stdout.lines() {
                            if line.starts_with("COMMAND") {
                                continue; // header
                            }
                            if let Some((proto, src, dst, state)) = parse_lsof_line(line) {
                                let conn_key = format!("{}:{}->{}:{}", proto, src, dst, state);
                                let mut known_guard = known.lock().unwrap();
                                if known_guard.insert(conn_key) {
                                    // New connection detected
                                    let dir = if state == "LISTEN" {
                                        NetDirection::Ingress
                                    } else {
                                        NetDirection::Egress
                                    };

                                    let net_event = NetworkEvent {
                                        ts,
                                        pid,
                                        dir,
                                        proto: proto.to_lowercase(),
                                        src: src.to_string(),
                                        dst: dst.to_string(),
                                        bytes: 0, // lsof doesn't report bytes
                                    };
                                    let _ = event_tx.send(ObservationEvent::Network(net_event));
                                }
                            }
                        }
                    }
                }
            }
        });

        self.monitor_handle = Some(handle);

        tracing::info!(
            jail_id = %self.jail_id,
            pid = pid,
            "Network observation: monitoring via lsof"
        );

        Ok(())
    }

    pub async fn start(&self) -> anyhow::Result<()> {
        // Legacy start — used when start_monitoring() wasn't called
        if self.monitor_handle.is_some() {
            return Ok(());
        }

        tracing::info!(
            jail_id = %self.jail_id,
            veth = ?self.veth_name,
            "Network observation: ready (no PID set)"
        );

        Ok(())
    }

    pub async fn stop(&mut self) -> anyhow::Result<()> {
        if let Some(stop_tx) = self.stop_tx.take() {
            let _ = stop_tx.send(());
        }
        if let Some(handle) = self.monitor_handle.take() {
            let _ = handle.await;
        }
        tracing::info!(jail_id = %self.jail_id, "Network observation stopped");
        Ok(())
    }

    pub fn emit(&self, event: NetworkEvent) {
        let _ = self.tx.send(ObservationEvent::Network(event));
    }

    /// Summarize network events into connection summaries.
    pub fn summarize(events: &[NetworkEvent]) -> Vec<NetworkSummary> {
        let mut map: HashMap<(String, String), (u64, u64, u64)> = HashMap::new();

        for event in events {
            let key = (event.dst.clone(), event.proto.clone());
            let entry = map.entry(key).or_insert((0, 0, 0));
            match event.dir {
                NetDirection::Egress => entry.0 += event.bytes,
                NetDirection::Ingress => entry.1 += event.bytes,
            }
            entry.2 += 1;
        }

        map.into_iter()
            .map(|((dst, proto), (sent, received, count))| NetworkSummary {
                dst,
                proto,
                bytes_sent: sent,
                bytes_received: received,
                connection_count: count,
            })
            .collect()
    }
}

/// Parse a single lsof -i output line into (proto, src, dst, state).
///
/// lsof -i -n -P output format:
/// COMMAND  PID USER   FD   TYPE  DEVICE SIZE/OFF NODE NAME
/// node    1234 user   22u  IPv4  0x1234 0t0      TCP  10.0.0.1:54321->93.184.216.34:443 (ESTABLISHED)
/// node    1234 user   23u  IPv6  0x1235 0t0      TCP  *:8080 (LISTEN)
/// node    1234 user   24u  IPv4  0x1236 0t0      UDP  10.0.0.1:5353
pub fn parse_lsof_line(line: &str) -> Option<(String, String, String, String)> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    if parts.len() < 9 {
        return None;
    }

    // NODE is the protocol (TCP/UDP)
    let proto = parts[7].to_string();
    if proto != "TCP" && proto != "UDP" {
        return None;
    }

    // NAME is the connection info, possibly with state in parens
    // Rejoin remaining parts in case there are spaces
    let name_parts = &parts[8..];
    let name = name_parts.join(" ");

    // Extract state from parentheses if present
    let (connection_str, state) = if let Some(paren_start) = name.find('(') {
        let conn = name[..paren_start].trim();
        let state = name[paren_start + 1..].trim_end_matches(')').to_string();
        (conn.to_string(), state)
    } else {
        (name.clone(), "NONE".to_string())
    };

    // Parse connection: "src->dst" or just "src" (for LISTEN/UDP)
    if let Some(arrow_pos) = connection_str.find("->") {
        let src = connection_str[..arrow_pos].to_string();
        let dst = connection_str[arrow_pos + 2..].to_string();
        Some((proto, src, dst, state))
    } else {
        // LISTEN or UDP without connection
        let src = connection_str.clone();
        let dst = "*:*".to_string();
        Some((proto, src, dst, state))
    }
}

/// Get child PIDs of a process via `pgrep -P`.
pub async fn get_child_pids(pid: u32) -> Vec<u32> {
    let output = tokio::process::Command::new("pgrep")
        .args(["-P", &pid.to_string()])
        .output()
        .await;

    match output {
        Ok(o) => {
            let stdout = String::from_utf8_lossy(&o.stdout);
            stdout
                .lines()
                .filter_map(|l| l.trim().parse::<u32>().ok())
                .collect()
        }
        Err(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_network_observer_emit() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let observer = NetworkObserver::new("jail_test".into(), tx);

        observer.emit(NetworkEvent {
            ts: 1000,
            pid: 42,
            dir: NetDirection::Egress,
            proto: "tcp".into(),
            src: "10.0.0.2:54321".into(),
            dst: "93.184.216.34:443".into(),
            bytes: 512,
        });

        let event = rx.recv().await.unwrap();
        assert_eq!(event.event_type(), "network");
    }

    #[test]
    fn test_summarize_network_events() {
        let events = vec![
            NetworkEvent {
                ts: 100,
                pid: 1,
                dir: NetDirection::Egress,
                proto: "tcp".into(),
                src: "10.0.0.2:1234".into(),
                dst: "1.1.1.1:443".into(),
                bytes: 100,
            },
            NetworkEvent {
                ts: 200,
                pid: 1,
                dir: NetDirection::Ingress,
                proto: "tcp".into(),
                src: "1.1.1.1:443".into(),
                dst: "10.0.0.2:1234".into(),
                bytes: 500,
            },
            NetworkEvent {
                ts: 300,
                pid: 1,
                dir: NetDirection::Egress,
                proto: "tcp".into(),
                src: "10.0.0.2:1234".into(),
                dst: "1.1.1.1:443".into(),
                bytes: 200,
            },
        ];

        let summaries = NetworkObserver::summarize(&events);
        // Two unique destinations
        assert_eq!(summaries.len(), 2);

        // Find the egress summary (dst = 1.1.1.1:443)
        let egress = summaries.iter().find(|s| s.dst == "1.1.1.1:443").unwrap();
        assert_eq!(egress.bytes_sent, 300); // 100 + 200
        assert_eq!(egress.bytes_received, 0);
        assert_eq!(egress.connection_count, 2);

        // Find the ingress summary (dst = 10.0.0.2:1234)
        let ingress = summaries.iter().find(|s| s.dst == "10.0.0.2:1234").unwrap();
        assert_eq!(ingress.bytes_sent, 0);
        assert_eq!(ingress.bytes_received, 500);
        assert_eq!(ingress.connection_count, 1);
    }

    #[test]
    fn test_set_veth() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut observer = NetworkObserver::new("jail_test".into(), tx);
        assert!(observer.veth_name.is_none());
        observer.set_veth("veth_jail_test".into());
        assert_eq!(observer.veth_name, Some("veth_jail_test".into()));
    }

    #[test]
    fn test_parse_lsof_tcp_established() {
        let line = "node    12345 user   22u  IPv4 0x1234abcd      0t0  TCP 10.0.0.1:54321->93.184.216.34:443 (ESTABLISHED)";
        let result = parse_lsof_line(line);
        assert!(result.is_some());
        let (proto, src, dst, state) = result.unwrap();
        assert_eq!(proto, "TCP");
        assert_eq!(src, "10.0.0.1:54321");
        assert_eq!(dst, "93.184.216.34:443");
        assert_eq!(state, "ESTABLISHED");
    }

    #[test]
    fn test_parse_lsof_tcp_listen() {
        let line = "node    12345 user   23u  IPv6 0x1234abce      0t0  TCP *:8080 (LISTEN)";
        let result = parse_lsof_line(line);
        assert!(result.is_some());
        let (proto, src, dst, state) = result.unwrap();
        assert_eq!(proto, "TCP");
        assert_eq!(src, "*:8080");
        assert_eq!(dst, "*:*");
        assert_eq!(state, "LISTEN");
    }

    #[test]
    fn test_parse_lsof_udp() {
        let line = "chrome  5678  user   45u  IPv4 0xabcd1234      0t0  UDP 10.0.0.1:5353";
        let result = parse_lsof_line(line);
        assert!(result.is_some());
        let (proto, src, dst, state) = result.unwrap();
        assert_eq!(proto, "UDP");
        assert_eq!(src, "10.0.0.1:5353");
        assert_eq!(dst, "*:*");
        assert_eq!(state, "NONE");
    }

    #[test]
    fn test_parse_lsof_invalid_line() {
        assert!(parse_lsof_line("").is_none());
        assert!(parse_lsof_line("COMMAND PID USER FD TYPE DEVICE SIZE NODE NAME").is_none());
        assert!(parse_lsof_line("short line").is_none());
    }

    #[test]
    fn test_parse_lsof_non_network() {
        // REG type (regular file) — should return None since protocol isn't TCP/UDP
        let line = "node    12345 user   1w   REG  1,5     1234 5678 /var/log/output.log";
        assert!(parse_lsof_line(line).is_none());
    }
}

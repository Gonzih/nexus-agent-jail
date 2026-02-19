//! Command executor for running processes inside jails.
//!
//! This module provides real command execution using tokio::process::Command.
//! For now it executes commands directly on the host (Phase 1 without full isolation).
//! Phase 2 will use namespaces to isolate the process.

use crate::error::ApiError;
use crate::observe::filesystem::FilesystemObserver;
use crate::observe::network::NetworkObserver;
use crate::types::{
    ExecRequest, ExecResult, ObservationEvent, ObserveConfig, ProcessEvent, ProcessOp,
};
use std::path::PathBuf;
use std::time::Instant;
use tokio::process::Command;
use tokio::sync::mpsc;

/// Execute a command and return the result.
///
/// # Arguments
/// * `req` - The execution request with command, env, cwd, timeout
/// * `jail_env` - Environment variables injected by the jail (e.g., LLM API keys) as (key, value) pairs
/// * `event_tx` - Optional channel to send process events to observers
/// * `jail_id` - The jail ID for event tracking
pub async fn execute(
    req: &ExecRequest,
    jail_env: &[(String, String)],
    event_tx: Option<&mpsc::UnboundedSender<ObservationEvent>>,
    _jail_id: &str,
) -> Result<ExecResult, ApiError> {
    if req.cmd.is_empty() {
        return Err(ApiError::BadRequest("Command cannot be empty".into()));
    }

    let program = &req.cmd[0];
    let args = if req.cmd.len() > 1 {
        &req.cmd[1..]
    } else {
        &[][..]
    };

    let mut cmd = Command::new(program);
    cmd.args(args);

    // Set working directory if specified
    if let Some(cwd) = &req.cwd {
        cmd.current_dir(cwd);
    }

    // Merge jail environment with request environment
    // Request env takes precedence
    for (k, v) in jail_env.iter() {
        cmd.env(k, v);
    }
    if let Some(env_vars) = &req.env {
        for var in env_vars {
            if let Some((k, v)) = var.split_once('=') {
                cmd.env(k, v);
            }
        }
    }

    // Capture stdout/stderr
    cmd.stdout(std::process::Stdio::piped());
    cmd.stderr(std::process::Stdio::piped());

    let start = Instant::now();
    let ts = chrono::Utc::now().timestamp_millis() as u64;

    // Emit process exec event
    if let Some(tx) = event_tx {
        let argv: Vec<String> = req.cmd.clone();
        let _ = tx.send(ObservationEvent::Process(ProcessEvent {
            ts,
            op: ProcessOp::Exec,
            pid: std::process::id(),
            ppid: 1, // Parent PID (init for jail context)
            uid: 0,  // UID (root for jail context)
            exe: program.clone(),
            argv,
            cwd: req.cwd.clone(),
            exit_code: None,
        }));
    }

    // Execute with timeout
    let timeout = std::time::Duration::from_secs(req.timeout_secs.unwrap_or(30));
    let output = match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) => output,
        Ok(Err(e)) => {
            return Err(ApiError::InternalError(format!(
                "Failed to execute command: {}",
                e
            )));
        }
        Err(_) => {
            return Err(ApiError::Timeout(format!(
                "Command timed out after {} seconds",
                timeout.as_secs()
            )));
        }
    };

    let duration_ms = start.elapsed().as_millis() as u64;
    let exit_code = output.status.code().unwrap_or(-1);

    // Emit process exit event
    if let Some(tx) = event_tx {
        let exit_ts = chrono::Utc::now().timestamp_millis() as u64;
        let _ = tx.send(ObservationEvent::Process(ProcessEvent {
            ts: exit_ts,
            op: ProcessOp::Exit,
            pid: std::process::id(),
            ppid: 1,
            uid: 0,
            exe: program.clone(),
            argv: Vec::new(),
            cwd: None,
            exit_code: Some(exit_code),
        }));
    }

    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();

    Ok(ExecResult {
        exit_code,
        stdout,
        stderr,
        duration_ms,
    })
}

/// Execute a command with concurrent filesystem and network observation.
///
/// Uses `cmd.spawn()` to get the child PID, starts observers, then waits
/// for the process to complete. Observers run concurrently during execution.
pub async fn execute_observed(
    req: &ExecRequest,
    jail_env: &[(String, String)],
    event_tx: Option<&mpsc::UnboundedSender<ObservationEvent>>,
    jail_id: &str,
    observe_config: &ObserveConfig,
    watch_dir: Option<PathBuf>,
) -> Result<ExecResult, ApiError> {
    if req.cmd.is_empty() {
        return Err(ApiError::BadRequest("Command cannot be empty".into()));
    }

    let program = &req.cmd[0];
    let args = if req.cmd.len() > 1 {
        &req.cmd[1..]
    } else {
        &[][..]
    };

    let mut cmd = Command::new(program);
    cmd.args(args);

    if let Some(cwd) = &req.cwd {
        cmd.current_dir(cwd);
    }

    // Merge jail environment with request environment
    for (k, v) in jail_env.iter() {
        cmd.env(k, v);
    }
    if let Some(env_vars) = &req.env {
        for var in env_vars {
            if let Some((k, v)) = var.split_once('=') {
                cmd.env(k, v);
            }
        }
    }

    cmd.stdout(std::process::Stdio::piped());
    cmd.stderr(std::process::Stdio::piped());

    let start = Instant::now();
    let ts = chrono::Utc::now().timestamp_millis() as u64;

    // Spawn the process (don't wait yet)
    let mut child = cmd
        .spawn()
        .map_err(|e| ApiError::InternalError(format!("Failed to execute command: {}", e)))?;

    let child_pid = child.id().unwrap_or(0);

    // Take stdout/stderr handles before starting observers
    let child_stdout = child.stdout.take();
    let child_stderr = child.stderr.take();

    // Emit process exec event
    if let Some(tx) = event_tx {
        let argv: Vec<String> = req.cmd.clone();
        let _ = tx.send(ObservationEvent::Process(ProcessEvent {
            ts,
            op: ProcessOp::Exec,
            pid: child_pid,
            ppid: std::process::id(),
            uid: 0,
            exe: program.clone(),
            argv,
            cwd: req.cwd.clone(),
            exit_code: None,
        }));
    }

    // Start observers with the child PID
    let observer_tx = event_tx
        .cloned()
        .unwrap_or_else(|| mpsc::unbounded_channel().0);

    let mut fs_observer = if observe_config.filesystem {
        let mut obs = FilesystemObserver::new(jail_id.to_string(), observer_tx.clone());
        if let Some(ref dir) = watch_dir {
            if let Err(e) = obs.start_watching(dir.clone(), child_pid) {
                tracing::warn!(jail_id = %jail_id, error = %e, "Failed to start filesystem watcher");
            }
        }
        Some(obs)
    } else {
        None
    };

    let mut net_observer = if observe_config.network {
        let mut obs = NetworkObserver::new(jail_id.to_string(), observer_tx.clone());
        if let Err(e) = obs.start_monitoring(child_pid) {
            tracing::warn!(jail_id = %jail_id, error = %e, "Failed to start network monitor");
        }
        Some(obs)
    } else {
        None
    };

    // Read stdout/stderr concurrently while waiting for process
    let stdout_handle = tokio::spawn(async move {
        if let Some(mut stdout) = child_stdout {
            let mut buf = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut stdout, &mut buf)
                .await
                .unwrap_or(0);
            buf
        } else {
            Vec::new()
        }
    });
    let stderr_handle = tokio::spawn(async move {
        if let Some(mut stderr) = child_stderr {
            let mut buf = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut stderr, &mut buf)
                .await
                .unwrap_or(0);
            buf
        } else {
            Vec::new()
        }
    });

    let timeout = std::time::Duration::from_secs(req.timeout_secs.unwrap_or(30));
    let wait_result = tokio::time::timeout(timeout, child.wait()).await;

    // Brief delay to let pending observer events flush before stopping
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Stop observers regardless of outcome
    if let Some(ref mut obs) = fs_observer {
        let _ = obs.stop().await;
    }
    if let Some(ref mut obs) = net_observer {
        let _ = obs.stop().await;
    }

    let status = match wait_result {
        Ok(Ok(status)) => status,
        Ok(Err(e)) => {
            return Err(ApiError::InternalError(format!(
                "Failed to wait for command: {}",
                e
            )));
        }
        Err(_) => {
            // Timeout — kill the child
            let _ = child.kill().await;
            return Err(ApiError::Timeout(format!(
                "Command timed out after {} seconds",
                timeout.as_secs()
            )));
        }
    };

    let stdout_bytes = stdout_handle.await.unwrap_or_default();
    let stderr_bytes = stderr_handle.await.unwrap_or_default();

    let duration_ms = start.elapsed().as_millis() as u64;
    let exit_code = status.code().unwrap_or(-1);

    // Emit process exit event
    if let Some(tx) = event_tx {
        let exit_ts = chrono::Utc::now().timestamp_millis() as u64;
        let _ = tx.send(ObservationEvent::Process(ProcessEvent {
            ts: exit_ts,
            op: ProcessOp::Exit,
            pid: child_pid,
            ppid: std::process::id(),
            uid: 0,
            exe: program.clone(),
            argv: Vec::new(),
            cwd: None,
            exit_code: Some(exit_code),
        }));
    }

    let stdout = String::from_utf8_lossy(&stdout_bytes).to_string();
    let stderr = String::from_utf8_lossy(&stderr_bytes).to_string();

    Ok(ExecResult {
        exit_code,
        stdout,
        stderr,
        duration_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_request(cmd: Vec<&str>) -> ExecRequest {
        ExecRequest {
            cmd: cmd.into_iter().map(String::from).collect(),
            env: None,
            cwd: None,
            timeout_secs: Some(5),
        }
    }

    #[tokio::test]
    async fn test_execute_echo() {
        let req = make_request(vec!["echo", "hello world"]);
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_ok());
        let r = result.unwrap();
        assert_eq!(r.exit_code, 0);
        assert!(r.stdout.contains("hello world"));
    }

    #[tokio::test]
    async fn test_execute_with_env() {
        let req = ExecRequest {
            cmd: vec!["sh".into(), "-c".into(), "echo $TEST_VAR".into()],
            env: Some(vec!["TEST_VAR=hello_from_env".into()]),
            cwd: None,
            timeout_secs: Some(5),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_ok());
        let r = result.unwrap();
        assert!(r.stdout.contains("hello_from_env"));
    }

    #[tokio::test]
    async fn test_execute_jail_env_override() {
        let jail_env = vec![("JAIL_VAR".into(), "jail_value".into())];

        let req = ExecRequest {
            cmd: vec!["sh".into(), "-c".into(), "echo $JAIL_VAR".into()],
            env: None,
            cwd: None,
            timeout_secs: Some(5),
        };
        let result = execute(&req, &jail_env, None, "test_jail").await;
        assert!(result.is_ok());
        let r = result.unwrap();
        assert!(r.stdout.contains("jail_value"));
    }

    #[tokio::test]
    async fn test_execute_nonexistent_command() {
        let req = make_request(vec!["nonexistent_command_xyz123"]);
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_execute_exit_code() {
        let req = ExecRequest {
            cmd: vec!["sh".into(), "-c".into(), "exit 42".into()],
            env: None,
            cwd: None,
            timeout_secs: Some(5),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().exit_code, 42);
    }

    #[tokio::test]
    async fn test_execute_stderr() {
        let req = ExecRequest {
            cmd: vec!["sh".into(), "-c".into(), "echo error >&2".into()],
            env: None,
            cwd: None,
            timeout_secs: Some(5),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_ok());
        let r = result.unwrap();
        assert!(r.stderr.contains("error"));
    }

    #[tokio::test]
    async fn test_execute_timeout() {
        let req = ExecRequest {
            cmd: vec!["sleep".into(), "10".into()],
            env: None,
            cwd: None,
            timeout_secs: Some(1),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_err());
        match result.unwrap_err() {
            ApiError::Timeout(_) => {}
            other => panic!("Expected Timeout, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_execute_with_cwd() {
        let req = ExecRequest {
            cmd: vec!["pwd".into()],
            env: None,
            cwd: Some("/tmp".into()),
            timeout_secs: Some(5),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_ok());
        let r = result.unwrap();
        // On macOS /tmp is a symlink to /private/tmp
        assert!(r.stdout.contains("tmp"));
    }

    #[tokio::test]
    async fn test_execute_empty_command() {
        let req = ExecRequest {
            cmd: vec![],
            env: None,
            cwd: None,
            timeout_secs: Some(5),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        assert!(result.is_err());
        match result.unwrap_err() {
            ApiError::BadRequest(_) => {}
            other => panic!("Expected BadRequest, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_execute_emits_process_events() {
        let (tx, mut rx) = mpsc::unbounded_channel();

        let req = make_request(vec!["echo", "test"]);
        let result = execute(&req, &[], Some(&tx), "test_jail").await;
        assert!(result.is_ok());

        // Should have exec event
        let event1 = rx.try_recv().unwrap();
        match event1 {
            ObservationEvent::Process(p) => {
                assert_eq!(p.op, ProcessOp::Exec);
                assert!(p.exe.contains("echo"));
            }
            _ => panic!("Expected Process event"),
        }

        // Should have exit event
        let event2 = rx.try_recv().unwrap();
        match event2 {
            ObservationEvent::Process(p) => {
                assert_eq!(p.op, ProcessOp::Exit);
                assert_eq!(p.exit_code, Some(0));
            }
            _ => panic!("Expected Process event"),
        }
    }

    #[tokio::test]
    async fn test_execute_python_script() {
        let req = ExecRequest {
            cmd: vec![
                "python3".into(),
                "-c".into(),
                "print('hello from python')".into(),
            ],
            env: None,
            cwd: None,
            timeout_secs: Some(10),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        // This test is skipped if python3 is not available
        if result.is_ok() {
            let r = result.unwrap();
            assert_eq!(r.exit_code, 0);
            assert!(r.stdout.contains("hello from python"));
        }
    }

    #[tokio::test]
    async fn test_execute_node_script() {
        let req = ExecRequest {
            cmd: vec![
                "node".into(),
                "-e".into(),
                "console.log('hello from node')".into(),
            ],
            env: None,
            cwd: None,
            timeout_secs: Some(10),
        };
        let result = execute(&req, &[], None, "test_jail").await;
        // This test is skipped if node is not available
        if result.is_ok() {
            let r = result.unwrap();
            assert_eq!(r.exit_code, 0);
            assert!(r.stdout.contains("hello from node"));
        }
    }

    #[tokio::test]
    async fn test_execute_observed_echo() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let req = make_request(vec!["echo", "observed"]);
        let config = ObserveConfig {
            syscalls: false,
            filesystem: false,
            network: false,
            processes: true,
        };

        let result = execute_observed(&req, &[], Some(&tx), "test_jail", &config, None).await;
        assert!(result.is_ok());
        let r = result.unwrap();
        assert_eq!(r.exit_code, 0);
        assert!(r.stdout.contains("observed"));

        // Should have process events
        let mut found_exec = false;
        let mut found_exit = false;
        while let Ok(event) = rx.try_recv() {
            if let ObservationEvent::Process(p) = event {
                match p.op {
                    ProcessOp::Exec => found_exec = true,
                    ProcessOp::Exit => found_exit = true,
                    _ => {}
                }
            }
        }
        assert!(found_exec, "Expected exec event");
        assert!(found_exit, "Expected exit event");
    }

    #[tokio::test]
    async fn test_execute_observed_with_fs_watcher() {
        let tmp = tempfile::TempDir::new().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();

        let config = ObserveConfig {
            syscalls: false,
            filesystem: true,
            network: false,
            processes: true,
        };

        // Execute a command that waits a bit before writing, then waits after,
        // giving the watcher time to initialize and detect the event.
        let script = format!(
            "sleep 0.3 && echo 'test data' > {}/observed_file.txt && sleep 0.3",
            tmp.path().display()
        );
        let req = ExecRequest {
            cmd: vec!["sh".into(), "-c".into(), script],
            env: None,
            cwd: None,
            timeout_secs: Some(10),
        };

        let result = execute_observed(
            &req,
            &[],
            Some(&tx),
            "test_jail",
            &config,
            Some(tmp.path().to_path_buf()),
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().exit_code, 0);

        // Check for file events
        let mut found_file_event = false;
        while let Ok(event) = rx.try_recv() {
            if let ObservationEvent::File(f) = event {
                if f.path.contains("observed_file.txt") {
                    found_file_event = true;
                }
            }
        }
        assert!(
            found_file_event,
            "Expected filesystem event for observed_file.txt"
        );
    }

    #[tokio::test]
    async fn test_execute_observed_timeout() {
        let req = ExecRequest {
            cmd: vec!["sleep".into(), "10".into()],
            env: None,
            cwd: None,
            timeout_secs: Some(1),
        };
        let config = ObserveConfig::default();
        let result = execute_observed(&req, &[], None, "test_jail", &config, None).await;
        assert!(result.is_err());
        match result.unwrap_err() {
            ApiError::Timeout(_) => {}
            other => panic!("Expected Timeout, got {:?}", other),
        }
    }
}

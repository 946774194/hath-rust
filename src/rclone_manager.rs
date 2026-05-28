use std::{
    collections::VecDeque,
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use log::{debug, info, warn};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, BufReader},
    process::{Child, Command},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use crate::util::create_http_client;

const DEFAULT_STARTUP_TIMEOUT: Duration = Duration::from_secs(20);
const READINESS_RETRY_DELAY: Duration = Duration::from_millis(200);
const RCLONE_RC_TIMEOUT: Duration = Duration::from_secs(5);
const RCLONE_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const RCLONE_LOG_LINE_LIMIT: usize = 160;
const RCLONE_LOG_BUFFER_LINES: usize = 64;

#[derive(Clone, Debug)]
pub struct RcloneConfig {
    pub binary: PathBuf,
    pub config: PathBuf,
    pub remote: String,
    pub serve_addr: SocketAddr,
    pub rc_addr: SocketAddr,
    pub startup_timeout: Duration,
    pub vfs_cache_dir: Option<PathBuf>,
}

pub struct RcloneManager {
    config: RcloneConfig,
    base_url: String,
    rc_url: String,
    child: Mutex<Option<Child>>,
    output_tasks: Mutex<Vec<JoinHandle<()>>>,
    output: RcloneOutputBuffer,
    redaction: RcloneRedaction,
    http_client: reqwest::Client,
}

#[derive(Clone)]
struct RcloneOutputBuffer {
    inner: std::sync::Arc<Mutex<VecDeque<String>>>,
}

#[derive(Clone)]
struct RcloneRedaction {
    config_path: String,
    remote: String,
}

impl RcloneConfig {
    pub fn new(
        binary: impl Into<PathBuf>,
        config: impl Into<PathBuf>,
        remote: impl Into<String>,
        serve_addr: Option<&str>,
        rc_addr: Option<&str>,
        startup_timeout: Option<Duration>,
        vfs_cache_dir: Option<PathBuf>,
    ) -> io::Result<Self> {
        let config = config.into();
        validate_config_file(&config)?;

        let remote = remote.into();
        if remote.trim().is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "--rclone-remote must not be empty"));
        }

        let serve_addr = parse_or_allocate_loopback_addr(serve_addr, "--rclone-addr")?;
        let rc_addr = parse_or_allocate_loopback_addr(rc_addr, "--rclone-rc-addr")?;
        if serve_addr == rc_addr {
            return Err(io::Error::new(ErrorKind::InvalidInput, "--rclone-addr and --rclone-rc-addr must use different loopback sockets"));
        }

        let startup_timeout = startup_timeout.unwrap_or(DEFAULT_STARTUP_TIMEOUT);
        if startup_timeout.is_zero() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "--rclone-startup-timeout must be greater than zero"));
        }

        Ok(Self {
            binary: binary.into(),
            config,
            remote,
            serve_addr,
            rc_addr,
            startup_timeout,
            vfs_cache_dir,
        })
    }
}

impl RcloneManager {
    pub async fn start(config: RcloneConfig) -> io::Result<Self> {
        let redaction = RcloneRedaction::new(&config);
        let output = RcloneOutputBuffer::default();
        let http_client = create_http_client(Duration::from_secs(3), None);

        info!(
            "Starting managed rclone cache process: serve_addr={}, rc_addr={}, remote=<rclone-remote>",
            config.serve_addr, config.rc_addr
        );

        let mut command = Command::new(&config.binary);
        command
            .arg("--config")
            .arg(&config.config)
            .arg("serve")
            .arg("http")
            .arg(&config.remote)
            .arg("--addr")
            .arg(config.serve_addr.to_string())
            .arg("--read-only")
            .arg("--vfs-cache-mode")
            .arg("off")
            .arg("--rc")
            .arg("--rc-addr")
            .arg(config.rc_addr.to_string())
            .arg("--rc-no-auth")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        if let Some(vfs_cache_dir) = &config.vfs_cache_dir {
            command.arg("--cache-dir").arg(vfs_cache_dir);
        }

        let mut child = command.spawn().map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("failed to spawn managed rclone process with binary {}: {err}", redaction.redact_path(&config.binary)),
            )
        })?;

        let mut tasks = Vec::with_capacity(2);
        if let Some(stdout) = child.stdout.take() {
            tasks.push(tokio::spawn(capture_rclone_output(stdout, "stdout", output.clone(), redaction.clone())));
        }
        if let Some(stderr) = child.stderr.take() {
            tasks.push(tokio::spawn(capture_rclone_output(stderr, "stderr", output.clone(), redaction.clone())));
        }

        let manager = Self {
            base_url: http_url(config.serve_addr),
            rc_url: http_url(config.rc_addr),
            child: Mutex::new(Some(child)),
            output_tasks: Mutex::new(tasks),
            output,
            redaction,
            http_client,
            config,
        };

        if let Err(err) = manager.wait_ready().await {
            manager.shutdown().await;
            return Err(err);
        }

        info!("Managed rclone cache process is ready at {}", manager.base_url);
        Ok(manager)
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn rc_url(&self) -> &str {
        &self.rc_url
    }

    #[allow(dead_code)]
    pub fn config(&self) -> &RcloneConfig {
        &self.config
    }

    pub fn recent_output(&self) -> Vec<String> {
        self.output.snapshot()
    }

    pub fn ensure_running(&self) -> io::Result<()> {
        let mut guard = self.child.lock();
        let Some(child) = guard.as_mut() else {
            return Err(io::Error::new(ErrorKind::BrokenPipe, "managed rclone process is not running"));
        };
        match child.try_wait()? {
            Some(status) => Err(io::Error::new(
                ErrorKind::BrokenPipe,
                format!("managed rclone process exited unexpectedly: status={status}; recent_output={:?}", self.recent_output()),
            )),
            None => Ok(()),
        }
    }

    pub async fn copyto(&self, source: impl AsRef<Path>, dest: &str, budget: Duration) -> io::Result<()> {
        if budget.is_zero() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "rclone copyto timeout budget must be greater than zero"));
        }
        self.ensure_running()?;

        let mut command = Command::new(&self.config.binary);
        command
            .arg("--config")
            .arg(&self.config.config)
            .arg("copyto")
            .arg(source.as_ref())
            .arg(dest)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.kill_on_drop(true);

        let output = match timeout(budget, command.output()).await {
            Ok(Ok(output)) => output,
            Ok(Err(err)) => {
                return Err(io::Error::new(
                    err.kind(),
                    format!("rclone copyto spawn failed for dest {}: {err}", self.redaction.redact(dest)),
                ));
            }
            Err(_) => {
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    format!("rclone copyto timed out after {budget:?} for dest {}", self.redaction.redact(dest)),
                ));
            }
        };

        if output.status.success() {
            return Ok(());
        }

        let stdout = self.redaction.redact(&String::from_utf8_lossy(&output.stdout));
        let stderr = self.redaction.redact(&String::from_utf8_lossy(&output.stderr));
        Err(io::Error::other(format!(
            "rclone copyto failed for dest {}: status={}, stdout={stdout:?}, stderr={stderr:?}",
            self.redaction.redact(dest),
            output.status
        )))
    }

    pub async fn vfs_forget_all(&self, budget: Duration) -> io::Result<()> {
        if budget.is_zero() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "rclone vfs/forget timeout budget must be greater than zero"));
        }
        self.ensure_running()?;

        // No parameters intentionally flushes the whole VFS directory cache.
        // This is conservative but avoids stale parent-directory listings after
        // copyto creates new hash-prefix directories outside the serve process.
        let url = format!("{}/vfs/forget", self.rc_url);
        let request = self.http_client.post(url);
        let response = match timeout(budget, request.send()).await {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => return Err(io::Error::other(format!("rclone vfs/forget request failed: {err}"))),
            Err(_) => {
                return Err(io::Error::new(ErrorKind::TimedOut, format!("rclone vfs/forget timed out after {budget:?}")));
            }
        };

        if response.status().is_success() {
            Ok(())
        } else {
            Err(io::Error::other(format!("rclone vfs/forget failed: status={}", response.status())))
        }
    }

    pub async fn shutdown(&self) {
        if self.child.lock().is_none() {
            self.abort_output_tasks();
            return;
        }

        let quit_url = format!("{}/core/quit", self.rc_url);
        let _ = timeout(RCLONE_RC_TIMEOUT, self.http_client.post(quit_url).send()).await;

        let Some(mut child) = self.child.lock().take() else {
            self.abort_output_tasks();
            return;
        };

        match timeout(RCLONE_SHUTDOWN_TIMEOUT, child.wait()).await {
            Ok(Ok(status)) => info!("Managed rclone cache process exited: status={status}"),
            Ok(Err(err)) => warn!("Waiting for managed rclone cache process failed: {err}"),
            Err(_) => {
                warn!("Managed rclone cache process did not exit after RC quit; killing it");
                if let Err(err) = child.kill().await {
                    warn!("Killing managed rclone cache process failed: {err}");
                }
                let _ = child.wait().await;
            }
        }
        self.abort_output_tasks();
    }

    async fn wait_ready(&self) -> io::Result<()> {
        let deadline = Instant::now() + self.config.startup_timeout;
        let mut last_error: Option<String> = None;

        loop {
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    format!(
                        "managed rclone readiness timed out after {:?}; last_error={}; recent_output={:?}",
                        self.config.startup_timeout,
                        self.redaction
                            .redact(last_error.as_deref().unwrap_or("readiness probe was not attempted")),
                        self.recent_output()
                    ),
                ));
            }

            if let Some(status) = self.child_status()? {
                return Err(io::Error::other(format!(
                    "managed rclone exited during startup: status={status}; recent_output={:?}",
                    self.recent_output()
                )));
            }

            match self.http_client.get(&self.base_url).send().await {
                Ok(response) if !response.status().is_server_error() => return Ok(()),
                Ok(response) => {
                    last_error = Some(format!("readiness HTTP status {}", response.status()));
                }
                Err(err) => {
                    last_error = Some(err.to_string());
                }
            }

            sleep(READINESS_RETRY_DELAY).await;
        }
    }

    fn child_status(&self) -> io::Result<Option<std::process::ExitStatus>> {
        let mut guard = self.child.lock();
        match guard.as_mut() {
            Some(child) => child.try_wait(),
            None => Ok(None),
        }
    }

    fn abort_output_tasks(&self) {
        for task in self.output_tasks.lock().drain(..) {
            task.abort();
        }
    }
}

impl Drop for RcloneManager {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.lock().take()
            && let Err(err) = child.start_kill()
        {
            warn!("Killing managed rclone cache process on drop failed: {err}");
        }
        for task in self.output_tasks.lock().drain(..) {
            task.abort();
        }
    }
}

impl Default for RcloneOutputBuffer {
    fn default() -> Self {
        Self {
            inner: std::sync::Arc::new(Mutex::new(VecDeque::with_capacity(RCLONE_LOG_BUFFER_LINES))),
        }
    }
}

impl RcloneOutputBuffer {
    fn push(&self, line: String) {
        let mut inner = self.inner.lock();
        if inner.len() == RCLONE_LOG_BUFFER_LINES {
            inner.pop_front();
        }
        inner.push_back(line);
    }

    fn snapshot(&self) -> Vec<String> {
        self.inner.lock().iter().cloned().collect()
    }
}

impl RcloneRedaction {
    fn new(config: &RcloneConfig) -> Self {
        Self {
            config_path: config.config.display().to_string(),
            remote: config.remote.clone(),
        }
    }

    fn redact_path(&self, path: &Path) -> String {
        self.redact(&path.display().to_string())
    }

    fn redact(&self, text: &str) -> String {
        let mut redacted = text.replace(&self.config_path, "<rclone-config>");
        redacted = redacted.replace(&self.remote, "<rclone-remote>");

        let lower = redacted.to_ascii_lowercase();
        let secret_like = [
            "token",
            "refresh_token",
            "access_token",
            "client_secret",
            "password",
            "authorization",
        ]
        .iter()
        .any(|marker| lower.contains(marker))
            && (lower.contains('=') || lower.contains(':'));
        if secret_like {
            return "<redacted rclone secret-like output line>".to_string();
        }

        truncate_chars(&redacted, RCLONE_LOG_LINE_LIMIT)
    }
}

async fn capture_rclone_output<R>(reader: R, label: &'static str, output: RcloneOutputBuffer, redaction: RcloneRedaction)
where
    R: AsyncRead + Unpin,
{
    let mut lines = BufReader::new(reader).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) => {
                let line = redaction.redact(&line);
                debug!("rclone {label}: {line}");
                output.push(format!("{label}: {line}"));
            }
            Ok(None) => return,
            Err(err) => {
                let line = format!("{label}: <rclone output read error: {err}>");
                debug!("{line}");
                output.push(truncate_chars(&line, RCLONE_LOG_LINE_LIMIT));
                return;
            }
        }
    }
}

fn validate_config_file(path: &Path) -> io::Result<()> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(()),
        Ok(_) => Err(io::Error::new(ErrorKind::InvalidInput, "--rclone-config must point to a file: <rclone-config>")),
        Err(err) => Err(io::Error::new(err.kind(), format!("cannot read --rclone-config <rclone-config>: {err}"))),
    }
}

fn parse_or_allocate_loopback_addr(input: Option<&str>, label: &str) -> io::Result<SocketAddr> {
    match input {
        Some(value) => parse_loopback_addr(value, label),
        None => allocate_loopback_addr(),
    }
}

fn parse_loopback_addr(value: &str, label: &str) -> io::Result<SocketAddr> {
    let addr: SocketAddr = value.parse().map_err(|err| {
        io::Error::new(ErrorKind::InvalidInput, format!("{label} must be an IP socket address like 127.0.0.1:5572: {err}"))
    })?;
    validate_loopback_addr(addr, label)?;
    if addr.port() == 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("{label} must not use port 0; omit the flag to auto-select a loopback port"),
        ));
    }
    Ok(addr)
}

fn validate_loopback_addr(addr: SocketAddr, label: &str) -> io::Result<()> {
    if addr.ip().is_loopback() {
        Ok(())
    } else {
        Err(io::Error::new(ErrorKind::PermissionDenied, format!("{label} must bind to a loopback address, got {addr}")))
    }
}

fn allocate_loopback_addr() -> io::Result<SocketAddr> {
    let listener = TcpListener::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
    listener.local_addr()
}

fn http_url(addr: SocketAddr) -> String {
    format!("http://{addr}")
}

fn truncate_chars(text: &str, limit: usize) -> String {
    let mut chars = text.chars();
    let truncated = chars.by_ref().take(limit).collect::<String>();
    if chars.next().is_some() {
        format!("{truncated}…")
    } else {
        truncated
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_loopback_addr() {
        let err = parse_loopback_addr("0.0.0.0:5572", "--rclone-addr").unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }

    #[test]
    fn rejects_explicit_port_zero() {
        let err = parse_loopback_addr("127.0.0.1:0", "--rclone-addr").unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn redacts_config_remote_and_secret_like_lines() {
        let redaction = RcloneRedaction {
            config_path: "/secret/rclone.conf".to_string(),
            remote: "gdrive:cache".to_string(),
        };

        assert_eq!(redaction.redact("using /secret/rclone.conf for gdrive:cache"), "using <rclone-config> for <rclone-remote>");
        assert_eq!(redaction.redact("refresh_token = should-not-leak"), "<redacted rclone secret-like output line>");
    }

    #[test]
    fn config_validation_errors_do_not_include_raw_path() {
        let raw_path = "/tmp/secret-user/rclone.conf";
        let err = validate_config_file(Path::new(raw_path)).unwrap_err();
        let message = err.to_string();
        assert!(message.contains("<rclone-config>"));
        assert!(!message.contains(raw_path));
    }

    #[tokio::test]
    #[ignore = "integration test: requires an installed rclone binary and starts a local rclone subprocess"]
    async fn start_and_shutdown_local_remote_integration() {
        let remote_dir = tempfile::tempdir().unwrap();
        let config_dir = tempfile::tempdir().unwrap();
        let config_path = config_dir.path().join("rclone.conf");
        std::fs::write(&config_path, "[local]\ntype = local\n").unwrap();

        let config = RcloneConfig::new(
            PathBuf::from("rclone"),
            config_path,
            format!("local:{}", remote_dir.path().display()),
            None,
            None,
            Some(Duration::from_secs(10)),
            None,
        )
        .unwrap();

        let manager = RcloneManager::start(config).await.unwrap();
        let response = create_http_client(Duration::from_secs(3), None)
            .get(manager.base_url())
            .send()
            .await
            .unwrap();
        assert!(!response.status().is_server_error());

        manager.shutdown().await;
        assert!(manager.child.lock().is_none());
    }
}

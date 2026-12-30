//! One invocation per child process. The parent owns only stdin/stdout and
//! passes explicit arguments and selected environment variables, never a shell
//! command line. The protocol layer decides how to encode/decode the bytes.
use std::{
    collections::VecDeque,
    io,
    path::Path,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const STDERR_TAIL_BYTES: usize = 16 * 1024;
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_millis(1_500);

const COMMON_ENV_VARS: &[&str] = &[
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TMPDIR",
    "TEMP",
    "TMP",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "all_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
    "CARGO_HOME",
    "RUSTUP_HOME",
];

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Process {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    /// Variable names to pass through from the launcher. PATH is included.
    #[serde(default)]
    pub env: Vec<String>,
    /// Optional prefixes of launcher environment variable names to pass through
    /// (for example `["OPENAI_", "ANTHROPIC_", "GEMINI_"]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_prefixes: Vec<String>,
    /// When true, also pass through standard runtime/locale/TLS/proxy variables
    /// (`HOME`, `TMPDIR`, `HTTP_PROXY`, `SSL_CERT_FILE`, etc.) when present.
    #[serde(default, skip_serializing_if = "is_false")]
    pub inherit_common_env: bool,
    /// An omitted timeout uses the invoking role's policy.
    #[serde(
        default,
        deserialize_with = "configured_timeout",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout_ms: Option<u64>,
    #[serde(default = "default_limit")]
    pub max_output_bytes: u64,
}

// Only omission selects the default. An explicit null is still invalid.
fn configured_timeout<'de, D: serde::Deserializer<'de>>(
    value: D,
) -> std::result::Result<Option<u64>, D::Error> {
    u64::deserialize(value).map(Some)
}

fn default_limit() -> u64 {
    16 * 1024 * 1024
}

#[derive(Debug, Error)]
pub enum ProcessError {
    #[error("invalid agent process configuration")]
    Configuration,
    #[error("agent invocation cancelled")]
    Cancelled,
    #[error("agent invocation timed out")]
    Timeout,
    #[error("agent output exceeded the configured limit")]
    TooLarge,
    #[error("agent exited with {0}")]
    Exit(ExitStatus),
    #[error("agent process I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("agent supervisor stopped unexpectedly")]
    Supervisor,
}

type Result<T> = std::result::Result<T, ProcessError>;

pub(crate) async fn wait_for_timeout(deadline: Option<Instant>) {
    match deadline {
        Some(end) if Instant::now() >= end => (),
        Some(end) => tokio::time::sleep_until(end).await,
        None => std::future::pending().await,
    }
}

impl Process {
    pub fn validate(&self) -> Result<()> {
        if self.program.trim().is_empty()
            || self.program.contains('\0')
            || self.args.iter().any(|a| a.contains('\0'))
            || self
                .env
                .iter()
                .chain(&self.env_prefixes)
                .any(|s| s.is_empty() || s.contains(['\0', '=']))
            || self.timeout_ms.is_some_and(|ms| {
                ms == 0
                    || ms > i64::MAX as u64
                    || Instant::now()
                        .checked_add(Duration::from_millis(ms))
                        .is_none()
            })
            || self.max_output_bytes == 0
            || self.max_output_bytes >= isize::MAX as u64
        {
            return Err(ProcessError::Configuration);
        }
        Ok(())
    }

    /// Explicit cancellation waits for termination and reaping before
    /// returning. Dropping the caller future also signals the supervisor,
    /// which owns the child and can finish cleanup independently.
    pub async fn run(
        &self,
        request: Vec<u8>,
        cwd: &Path,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        self.run_until(request, cwd, cancel, self.deadline(Some(DEFAULT_TIMEOUT))?)
            .await
    }

    pub(crate) fn deadline(&self, default: Option<Duration>) -> Result<Option<Instant>> {
        self.effective_deadline(default, None)
    }

    pub(crate) fn effective_deadline(
        &self,
        default: Option<Duration>,
        task_timeout_ms: Option<u64>,
    ) -> Result<Option<Instant>> {
        self.validate()?;
        if let Some(ms) = task_timeout_ms
            && (ms == 0
                || ms > i64::MAX as u64
                || Instant::now()
                    .checked_add(Duration::from_millis(ms))
                    .is_none())
        {
            return Err(ProcessError::Configuration);
        }
        let configured = match (self.timeout_ms, task_timeout_ms) {
            (Some(a), Some(b)) => Some(Duration::from_millis(a.min(b))),
            (Some(a), None) => Some(Duration::from_millis(a)),
            (None, Some(b)) => Some(Duration::from_millis(b)),
            (None, None) => default,
        };
        configured
            .map(|timeout| {
                Instant::now()
                    .checked_add(timeout)
                    .ok_or(ProcessError::Configuration)
            })
            .transpose()
    }

    pub(crate) async fn run_until(
        &self,
        request: Vec<u8>,
        cwd: &Path,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>> {
        self.run_until_with_env(request, cwd, cancel, deadline, &[])
            .await
            .map_err(|(err, _)| err)
    }

    pub(crate) async fn run_until_with_env(
        &self,
        request: Vec<u8>,
        cwd: &Path,
        cancel: &CancellationToken,
        deadline: Option<Instant>,
        extra_env: &[(&str, &std::ffi::OsStr)],
    ) -> std::result::Result<Vec<u8>, (ProcessError, Option<String>)> {
        let mut command = Command::new(&self.program);
        command
            .args(&self.args)
            .current_dir(cwd)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if self.inherit_common_env {
            for &name in COMMON_ENV_VARS {
                if let Some(value) = std::env::var_os(name) {
                    command.env(name, value);
                }
            }
        }
        if !self.env_prefixes.is_empty() {
            for (name, value) in std::env::vars_os() {
                if let Some(key) = name.to_str()
                    && self
                        .env_prefixes
                        .iter()
                        .any(|prefix| key.starts_with(prefix.as_str()))
                {
                    command.env(&name, value);
                }
            }
        }
        for name in std::iter::once("PATH").chain(self.env.iter().map(String::as_str)) {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        for (key, value) in extra_env {
            command.env(key, value);
        }
        // Each invocation owns its own process group. Helpers inheriting a
        // pipe must not survive a timeout and keep the Worker alive.
        #[cfg(unix)]
        command.process_group(0);
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        let limit = self.max_output_bytes;
        let program = self.program.clone();
        tokio::spawn(async move {
            let mut child = start(command, &token, deadline)
                .await
                .map_err(|e| (e, None))?;
            let stderr = child.stderr.take().expect("piped stderr");
            let stderr_task = tokio::spawn(drain_tail(stderr, STDERR_TAIL_BYTES));
            let result = tokio::select! {
                biased;
                _ = token.cancelled() => Err(ProcessError::Cancelled),
                _ = wait_for_timeout(deadline) => Err(ProcessError::Timeout),
                done = exchange(&mut child, request, limit) => done,
            };
            if result.is_err() && child.id().is_some() {
                terminate(&mut child).await.map_err(|e| (e, None))?;
            }
            if let Err(error) = result {
                let mut diagnostics = None;
                if matches!(
                    error,
                    ProcessError::Exit(_) | ProcessError::Timeout | ProcessError::TooLarge
                ) {
                    let tail =
                        match tokio::time::timeout(Duration::from_millis(50), stderr_task).await {
                            Ok(Ok(bytes)) => bytes,
                            _ => Vec::new(),
                        };
                    if !tail.is_empty() {
                        let message = String::from_utf8_lossy(&tail);
                        let trimmed = message.trim();
                        if !trimmed.is_empty() {
                            tracing::warn!(
                                program = %program,
                                %error,
                                stderr = %trimmed,
                                "agent process stderr"
                            );
                            diagnostics = Some(trimmed.to_owned());
                        }
                    }
                } else {
                    stderr_task.abort();
                }
                return Err((error, diagnostics));
            }
            stderr_task.abort();
            Ok(result.expect("checked ok"))
        })
        .await
        .map_err(|_| (ProcessError::Supervisor, None))?
    }
}

async fn start(
    mut command: Command,
    token: &CancellationToken,
    deadline: Option<Instant>,
) -> Result<Child> {
    // Executable / directory lookup may block. While waiting for a blocking
    // thread we can still cancel by dropping permission to start the child.
    let (ready, queued) = tokio::sync::oneshot::channel();
    let (grant, permission) = tokio::sync::oneshot::channel();
    let launch = tokio::task::spawn_blocking(move || {
        ready.send(()).map_err(|_| ProcessError::Cancelled)?;
        permission
            .blocking_recv()
            .map_err(|_| ProcessError::Cancelled)?;
        Ok(command.spawn()?)
    });
    tokio::select! {
        biased;
        _ = token.cancelled() => return Err(ProcessError::Cancelled),
        _ = wait_for_timeout(deadline) => return Err(ProcessError::Timeout),
        result = queued => result.map_err(|_| ProcessError::Supervisor)?,
    }
    if deadline.is_some_and(|end| Instant::now() >= end) {
        return Err(ProcessError::Timeout);
    }
    // Once authorized, always supervise the result even if cancelled.
    grant.send(()).map_err(|_| ProcessError::Supervisor)?;
    launch.await.map_err(|_| ProcessError::Supervisor)?
}

async fn exchange(child: &mut Child, request: Vec<u8>, limit: u64) -> Result<Vec<u8>> {
    let mut input = child.stdin.take().expect("piped stdin");
    let output = child.stdout.take().expect("piped stdout");
    // Read while writing: either pipe may fill before the agent reads stdin.
    let send = async move {
        let sent = async {
            input.write_all(&request).await?;
            input.shutdown().await
        }
        .await;
        // A child may return early. Still collect its actual exit code
        // and bounded response, including any protocol error.
        match sent {
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
            other => other.map_err(ProcessError::Io),
        }
    };
    let receive = async move {
        let mut bytes = Vec::new();
        output.take(limit + 1).read_to_end(&mut bytes).await?;
        if bytes.len() as u64 > limit {
            return Err(ProcessError::TooLarge);
        }
        Ok(bytes)
    };
    #[cfg(unix)]
    let (_, bytes, _) = tokio::try_join!(send, receive, stop_helpers_on_exit(group_id(child)?))?;
    #[cfg(not(unix))]
    let (_, bytes) = tokio::try_join!(send, receive)?;
    let status = child.wait().await?;
    if !status.success() {
        return Err(ProcessError::Exit(status));
    }
    Ok(bytes)
}

#[cfg(unix)]
fn group_id(child: &Child) -> Result<i32> {
    child
        .id()
        .and_then(|pid| i32::try_from(pid).ok())
        .filter(|id| *id > 1)
        .ok_or(ProcessError::Supervisor)
}

#[cfg(unix)]
async fn stop_helpers_on_exit(group: i32) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    // Subscribe before inspecting the child so a concurrent exit is never
    // missed. An inherited pipe can remain open after its leader exits.
    let mut exits = signal(SignalKind::child())?;
    while !leader_exited(group)? {
        exits.recv().await.ok_or(ProcessError::Supervisor)?;
    }
    kill_group(group);
    Ok(())
}

#[cfg(unix)]
fn leader_exited(group: i32) -> io::Result<bool> {
    loop {
        // SAFETY: waitid writes siginfo_t on a reported exit. WNOWAIT
        // keeps the leader's PID reserved until Child::wait below.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                group as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        // SAFETY: info was zeroed and successfully passed to waitid.
        return Ok(unsafe { info.si_pid() } == group);
    }
}

async fn drain_tail<R: AsyncRead + Unpin>(mut reader: R, limit: usize) -> Vec<u8> {
    let mut ring = VecDeque::with_capacity(limit.min(4096));
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let slice = &buf[..n];
                if slice.len() >= limit {
                    ring.clear();
                    ring.extend(&slice[slice.len() - limit..]);
                } else {
                    let overflow = ring.len().saturating_add(slice.len()).saturating_sub(limit);
                    ring.drain(..overflow);
                    ring.extend(slice);
                }
            }
        }
    }
    ring.into()
}

#[cfg(unix)]
fn signal_group(group: i32, sig: libc::c_int) {
    // SAFETY: process_group(0) made this unreaped child a group leader.
    if unsafe { libc::killpg(group, sig) } != 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            tracing::warn!(%error, signal = sig, "could not signal agent process group");
        }
    }
}

#[cfg(unix)]
fn kill_group(group: i32) {
    signal_group(group, libc::SIGKILL);
}

async fn terminate(child: &mut Child) -> Result<()> {
    #[cfg(unix)]
    if let Ok(group) = group_id(child) {
        signal_group(group, libc::SIGTERM);
        match tokio::time::timeout(TERM_GRACE, child.wait()).await {
            Ok(status) => {
                status?;
                // Reap/clear any lingering helpers in the process group.
                kill_group(group);
                return Ok(());
            }
            Err(_) => {
                kill_group(group);
            }
        }
    }
    // Fall back to the direct child on every platform. A child that just
    // exited still needs wait(), even if the kill itself returned an error.
    let _ = child.start_kill();
    child.wait().await?;
    Ok(())
}

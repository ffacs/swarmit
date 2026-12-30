//! Stateless process protocol. Each invocation exchanges exactly one UTF-8
//! JSON object in each direction. Task data stays raw through this boundary.
use std::{collections::BTreeMap, future::Future, path::Path};

use crate::json::{self, Inline};
use serde::Serialize;
use thiserror::Error;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    process::{self, Process, ProcessError},
    store::{
        ArtifactKind, Assignment, Attachment, Failure, Grant, MaintenanceInput,
        MaintenanceProposal, Outcome,
    },
};

mod prompts;
mod response;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentRole {
    Worker,
    Maintainer,
}

#[derive(Debug)]
pub struct AgentRequest {
    pub role: AgentRole,
    pub system_prompt: String,
    pub context: String,
    pub tools: Vec<String>,
    pub timeout_ms: Option<u64>,
    pub progress_file: Option<std::path::PathBuf>,
    pub extra_env: BTreeMap<String, String>,
}

#[derive(Debug)]
pub enum AgentResult {
    Worker(WorkerResult),
    Maintainer(MaintenanceProposal),
}

#[derive(Debug)]
pub struct WorkerResult {
    pub outcome: Outcome,
    /// Relative paths selected for upload, in delivery order.
    pub files: Vec<String>,
    /// IDs to publish from the isolated working copies.
    pub artifacts: Vec<String>,
    /// Optional bounded diagnostic log tail on FAILURE.
    pub diagnostics: Option<String>,
}

#[derive(Debug, Error)]
pub enum AgentError {
    #[error(transparent)]
    Process(#[from] ProcessError),
    #[error("{source}")]
    ProcessWithDiagnostics {
        #[source]
        source: ProcessError,
        diagnostics: String,
    },
    #[error("invalid agent JSON in {part} at line {line}, column {column}")]
    Json {
        part: &'static str,
        line: usize,
        column: usize,
    },
    #[error("expected one JSON object from the agent")]
    Object,
    #[error("missing field {0} in agent response")]
    Missing(&'static str),
    #[error("unexpected or duplicate field in agent response")]
    Unexpected,
    #[error("expected a JSON array of objects")]
    Array,
    #[error("expected SUCCESS, FAILURE or SPLIT")]
    Outcome,
    #[error("failure reason and any help request must be nonblank")]
    InvalidFailure,
    #[error("no local copy of an assigned input")]
    MissingInput,
    #[error("agent protocol task stopped unexpectedly")]
    Stopped,
}

impl From<serde_json::Error> for AgentError {
    fn from(value: serde_json::Error) -> Self {
        // Keep arbitrary fragments of private agent output out of diagnostics.
        Self::Json {
            part: "message",
            line: value.line(),
            column: value.column(),
        }
    }
}

type Result<T> = std::result::Result<T, AgentError>;

pub trait Agent: Send + Sync + 'static {
    fn invoke(
        &self,
        request: AgentRequest,
        workspace: &Path,
        cancel: &CancellationToken,
    ) -> impl Future<Output = Result<AgentResult>> + Send;
}

impl Agent for Process {
    async fn invoke(
        &self,
        request: AgentRequest,
        workspace: &Path,
        cancel: &CancellationToken,
    ) -> Result<AgentResult> {
        let role = request.role;
        let task_timeout = request.timeout_ms;
        let progress_file = request.progress_file.clone();
        let owned_env = request.extra_env.clone();
        let deadline = self.effective_deadline(
            match role {
                AgentRole::Worker => None,
                AgentRole::Maintainer => Some(process::DEFAULT_TIMEOUT),
            },
            task_timeout,
        )?;
        let input = codec(cancel, deadline, move || request.encode()).await?;
        check_active(cancel, deadline)?;
        let mut extra_env: Vec<(&str, &std::ffi::OsStr)> = Vec::new();
        for (k, v) in &owned_env {
            extra_env.push((k.as_str(), std::ffi::OsStr::new(v)));
        }
        if let Some(ref path) = progress_file {
            extra_env.push(("SWARMIT_PROGRESS_FILE", path.as_os_str()));
        }
        // Process cancellation has its own reaping guarantee. Never drop
        // this future on a timer in the surrounding protocol layer.
        let reply = self
            .run_until_with_env(input, workspace, cancel, deadline, &extra_env)
            .await
            .map_err(|(source, diag)| match diag {
                Some(diagnostics) => AgentError::ProcessWithDiagnostics {
                    source,
                    diagnostics,
                },
                None => AgentError::Process(source),
            })?;
        codec(cancel, deadline, move || AgentResult::parse(role, &reply)).await
    }
}

fn check_active(cancel: &CancellationToken, deadline: Option<Instant>) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(ProcessError::Cancelled.into());
    }
    if deadline.is_some_and(|end| Instant::now() >= end) {
        return Err(ProcessError::Timeout.into());
    }
    Ok(())
}

async fn codec<T: Send + 'static>(
    cancel: &CancellationToken,
    deadline: Option<Instant>,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    check_active(cancel, deadline)?;
    let mut task = tokio::task::spawn_blocking(work);
    let error = tokio::select! {
        biased;
        _ = cancel.cancelled() => ProcessError::Cancelled,
        _ = process::wait_for_timeout(deadline) => ProcessError::Timeout,
        result = &mut task => {
            check_active(cancel, deadline)?;
            return result.map_err(|_| AgentError::Stopped)?;
        },
    };
    // Pure transformations can finish in isolation if already running.
    task.abort();
    Err(error.into())
}

/// The Slave supplies paths relative to the attempt directory, by opaque ID.
/// Neither transport credentials nor upstream artifact locations are needed.
#[derive(Debug, Default)]
pub struct LocalInputs {
    pub attachments: BTreeMap<String, String>,
    pub artifacts: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct LocalAttachment<'a> {
    #[serde(flatten)]
    descriptor: &'a Attachment,
    path: &'a str,
}

#[derive(Serialize)]
struct LocalArtifact<'a> {
    id: &'a str,
    kind: ArtifactKind,
    base_revision: Option<&'a str>,
    path: &'a str,
}

#[derive(Serialize)]
struct WorkerContext<'a> {
    project_id: &'a str,
    task_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    attempt_no: u32,
    attempt_limit: u32,
    payload: Inline<'a>,
    inputs: BTreeMap<&'a str, Inline<'a>>,
    input_attachments: BTreeMap<&'a str, Vec<LocalAttachment<'a>>>,
    scope: &'a [Grant],
    artifacts: Vec<LocalArtifact<'a>>,
    last_failure: Option<&'a Failure>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_hint: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u64>,
}

impl AgentRequest {
    fn new(role: AgentRole, context: &impl Serialize) -> Result<Self> {
        Ok(Self {
            role,
            system_prompt: prompts::system(role),
            context: String::from_utf8(json::encode(context)?).map_err(|_| AgentError::Object)?,
            tools: vec![],
            timeout_ms: None,
            progress_file: None,
            extra_env: BTreeMap::new(),
        })
    }

    /// Encode the entire request with project data embedded verbatim.
    pub fn encode(&self) -> Result<Vec<u8>> {
        #[derive(Serialize)]
        struct Request<'a> {
            role: AgentRole,
            system_prompt: &'a str,
            context: Inline<'a>,
            tools: &'a [String],
        }
        Ok(json::encode(&Request {
            role: self.role,
            system_prompt: &self.system_prompt,
            context: Inline(self.context.as_bytes()),
            tools: &self.tools,
        })?)
    }

    pub fn maintainer(input: &MaintenanceInput) -> Result<Self> {
        Self::new(AgentRole::Maintainer, input)
    }

    pub fn worker(project: &str, task: &Assignment, local: &LocalInputs) -> Result<Self> {
        let mut inputs = BTreeMap::new();
        for (id, value) in &task.inputs {
            inputs.insert(id.as_str(), Inline(value));
        }
        let mut input_attachments = BTreeMap::new();
        for (id, descriptors) in &task.input_attachments {
            let mut files = Vec::new();
            for descriptor in descriptors {
                files.push(LocalAttachment {
                    descriptor,
                    path: local
                        .attachments
                        .get(&descriptor.attachment_id)
                        .ok_or(AgentError::MissingInput)?,
                });
            }
            input_attachments.insert(id.as_str(), files);
        }
        let mut artifacts = Vec::new();
        for pin in &task.artifacts {
            artifacts.push(LocalArtifact {
                id: &pin.id,
                kind: pin.kind,
                base_revision: pin.base_revision.as_deref(),
                path: local
                    .artifacts
                    .get(&pin.id)
                    .ok_or(AgentError::MissingInput)?,
            });
        }
        let mut req = Self::new(
            AgentRole::Worker,
            &WorkerContext {
                project_id: project,
                task_id: &task.binding.task_id,
                name: task.name.as_deref(),
                attempt_no: task.attempt_no,
                attempt_limit: task.attempt_limit,
                payload: Inline(&task.payload),
                inputs,
                input_attachments,
                scope: &task.scope,
                artifacts,
                last_failure: task.last_failure.as_ref(),
                retry_hint: task.retry_hint.as_deref(),
                timeout_ms: task.timeout_ms,
            },
        )?;
        req.timeout_ms = task.timeout_ms;
        Ok(req)
    }
}

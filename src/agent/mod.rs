//! Stateless process protocol. Each invocation exchanges exactly one UTF-8
//! JSON object in each direction. Task data stays raw through this boundary.
use std::{collections::BTreeMap, future::Future, path::Path};

use crate::json::{self, Inline};
use serde::Serialize;
use thiserror::Error;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    process::{Process, ProcessError},
    store::{
        ArtifactKind, Assignment, Attachment, Failure, Grant, MaintenanceInput,
        MaintenanceProposal, Outcome, Plan, PlanningInput,
    },
};

mod prompts;
mod response;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentRole {
    Planner,
    Worker,
    Maintainer,
}

#[derive(Debug)]
pub struct AgentRequest {
    pub role: AgentRole,
    pub system_prompt: String,
    pub context: String,
    pub tools: Vec<String>,
}

#[derive(Debug)]
pub enum AgentResult {
    Planner(Plan),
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
}

#[derive(Debug, Error)]
pub enum AgentError {
    #[error(transparent)]
    Process(#[from] ProcessError),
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
        // A protocol error can enter durable planning history. Avoid
        // including arbitrary fragments of private agent output.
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
        let deadline = self.deadline()?;
        let role = request.role;
        let input = codec(cancel, deadline, move || request.encode()).await?;
        check_active(cancel, deadline)?;
        // Process cancellation has its own reaping guarantee. Never drop
        // this future on a timer in the surrounding protocol layer.
        let reply = self.run_until(input, workspace, cancel, deadline).await?;
        codec(cancel, deadline, move || AgentResult::parse(role, &reply)).await
    }
}

fn check_active(cancel: &CancellationToken, deadline: Instant) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(ProcessError::Cancelled.into());
    }
    if Instant::now() >= deadline {
        return Err(ProcessError::Timeout.into());
    }
    Ok(())
}

async fn codec<T: Send + 'static>(
    cancel: &CancellationToken,
    deadline: Instant,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    check_active(cancel, deadline)?;
    let mut task = tokio::task::spawn_blocking(work);
    let error = tokio::select! {
        biased;
        _ = cancel.cancelled() => ProcessError::Cancelled,
        _ = std::future::ready(()), if Instant::now() >= deadline => ProcessError::Timeout,
        _ = tokio::time::sleep_until(deadline) => ProcessError::Timeout,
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
    payload: Inline<'a>,
    inputs: BTreeMap<&'a str, Inline<'a>>,
    input_attachments: BTreeMap<&'a str, Vec<LocalAttachment<'a>>>,
    scope: &'a [Grant],
    artifacts: Vec<LocalArtifact<'a>>,
    last_failure: Option<&'a Failure>,
    guidance: Option<&'a str>,
}

impl AgentRequest {
    fn new(role: AgentRole, context: &impl Serialize) -> Result<Self> {
        Ok(Self {
            role,
            system_prompt: prompts::system(role),
            context: String::from_utf8(json::encode(context)?).map_err(|_| AgentError::Object)?,
            tools: vec![],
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

    pub fn planner(input: &PlanningInput) -> Result<Self> {
        Self::new(AgentRole::Planner, input)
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
        Self::new(
            AgentRole::Worker,
            &WorkerContext {
                project_id: project,
                task_id: &task.binding.task_id,
                payload: Inline(&task.payload),
                inputs,
                input_attachments,
                scope: &task.scope,
                artifacts,
                last_failure: task.last_failure.as_ref(),
                guidance: task.guidance.as_deref(),
            },
        )
    }
}

use super::{AgentError, AgentResult, AgentRole, Result, WorkerResult};
use crate::store::{
    Grant, MaintenanceProposal, NewTask, Operation, Outcome, ProposedTask, TaskOptions,
};

use crate::json::input::{Fields, InputError, array, decode};

impl From<InputError> for AgentError {
    fn from(error: InputError) -> Self {
        match error {
            InputError::Json { part, line, column } => Self::Json { part, line, column },
            InputError::Missing(name) => Self::Missing(name),
            InputError::Array => Self::Array,
            InputError::Unexpected => Self::Unexpected,
            InputError::Object => Self::Object,
        }
    }
}

fn proposed(raw: &str) -> Result<ProposedTask> {
    let mut fields = Fields::read(raw)?;
    let timeout_ms: Option<u64> = fields.optional("timeout_ms")?;
    let priority: i32 = fields.optional("priority")?.unwrap_or(0);
    let tags: Vec<String> = fields.optional("tags")?.unwrap_or_default();
    let node = ProposedTask {
        id: fields.require("id")?,
        name: fields.optional("name")?,
        task: NewTask {
            payload: fields.take("payload")?.as_bytes().to_vec(),
            depends_on: fields.require("depends_on")?,
            scope: array(fields.0.remove("scope").unwrap_or("[]"), |s| {
                decode::<Grant>("scope entry", s)
            })?,
        },
        options: TaskOptions {
            timeout_ms,
            priority,
            tags,
        },
    };
    Ok(fields.finish(node)?)
}

fn operation(raw: &str) -> Result<Operation> {
    let mut fields = Fields::read(raw)?;
    match fields.require::<String>("op")?.as_str() {
        "ADD_NODE" => {
            let node = proposed(fields.take("node")?)?;
            Ok(fields.finish(Operation::AddNode { node })?)
        }
        "UPDATE_NODE" => {
            let task_id: String = fields.require("task_id")?;
            let name: Option<String> = fields.optional("name")?;
            let payload: Option<Vec<u8>> = fields
                .0
                .remove("payload")
                .map(|raw_val| raw_val.as_bytes().to_vec());
            let scope: Option<Vec<Grant>> = fields
                .0
                .remove("scope")
                .map(|raw_val| array(raw_val, |s| decode::<Grant>("scope entry", s)))
                .transpose()?;
            let timeout_ms: Option<u64> = fields.optional("timeout_ms")?;
            let priority: Option<i32> = fields.optional("priority")?;
            let tags: Option<Vec<String>> = fields.optional("tags")?;
            Ok(fields.finish(Operation::UpdateNode {
                task_id,
                name,
                payload,
                scope,
                timeout_ms,
                priority,
                tags,
            })?)
        }
        _ => Ok(decode("operation", raw)?),
    }
}

fn worker(mut fields: Fields<'_>) -> Result<WorkerResult> {
    let mut files = vec![];
    let mut artifacts = vec![];
    let mut diagnostics = None;
    let outcome = match fields.require::<String>("outcome")?.as_str() {
        "SUCCESS" => {
            files = fields.ids("files")?;
            artifacts = fields.ids("artifacts")?;
            Outcome::Success {
                outputs: fields.take("outputs")?.as_bytes().to_vec(),
            }
        }
        "FAILURE" => {
            let reason: String = fields.require("reason")?;
            let help_request: Option<String> = fields.optional("help_request")?;
            diagnostics = fields.optional("diagnostics")?;
            if reason.trim().is_empty()
                || help_request.as_deref().is_some_and(|q| q.trim().is_empty())
            {
                return Err(AgentError::InvalidFailure);
            }
            Outcome::Failure {
                reason,
                help_request,
            }
        }
        "SPLIT" => Outcome::Split {
            tasks: array(fields.take("tasks")?, proposed)?,
        },
        _ => return Err(AgentError::Outcome),
    };
    Ok(fields.finish(WorkerResult {
        outcome,
        files,
        artifacts,
        diagnostics,
    })?)
}

impl AgentResult {
    /// Decode the role-specific envelope. The writer validates the proposed
    /// graph, permissions and live versions before any state changes.
    pub fn parse(role: AgentRole, bytes: &[u8]) -> Result<Self> {
        let mut fields = Fields::parse(bytes)?;
        match role {
            AgentRole::Maintainer => {
                let review = MaintenanceProposal {
                    operations: array(fields.take("operations")?, operation)?,
                    relied_on: fields.ids("relied_on")?,
                    artifacts: fields.ids("artifacts")?,
                    node_scoped: fields.optional("node_scoped")?.unwrap_or(false),
                };
                Ok(fields.finish(Self::Maintainer(review))?)
            }
            AgentRole::Worker => Ok(Self::Worker(worker(fields)?)),
        }
    }
}

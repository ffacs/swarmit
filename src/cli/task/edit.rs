use crate::cli::connect::{Project, json, text};
use anyhow::{Result, anyhow, bail, ensure};
use clap::{ArgGroup, Args};
use serde_json::json;
use std::{io::Write, path::PathBuf};
use swarmit::{
    rpc::{self, TaskState},
    store::Grant,
};

#[derive(Args)]
#[command(group(ArgGroup::new("data").required(true).args(["payload","payload_file"])))]
pub struct Add {
    /// Short name visible to project members.
    #[arg(long)]
    name: Option<String>,
    /// Inline JSON value, including explicit null.
    #[arg(long, allow_hyphen_values = true)]
    payload: Option<String>,
    /// One UTF-8 JSON value. Use - for stdin. Whitespace is preserved.
    #[arg(long, value_name = "PATH")]
    payload_file: Option<PathBuf>,
    /// Direct prerequisite task ID. Repeat for several tasks.
    #[arg(long, value_name = "ID")]
    depends_on: Vec<String>,
    /// One JSON object with id, access (read or write) and optional paths. Repeat per grant.
    #[arg(long = "grant", value_name = "JSON")]
    grants: Vec<String>,
    /// Optional per-task execution timeout in milliseconds.
    #[arg(long, value_name = "MS")]
    timeout_ms: Option<u64>,
    /// Scheduling priority (higher runs first, default 0).
    #[arg(long, allow_hyphen_values = true)]
    priority: Option<i32>,
    /// Required Slave capability tag (repeat per tag).
    #[arg(long = "tag", value_name = "TAG")]
    tags: Vec<String>,
    #[command(flatten)]
    pub(super) project: Project,
}

impl Add {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let scope = self
            .grants
            .into_iter()
            .enumerate()
            .map(|(i, value)| {
                let n = i + 1;
                ensure!(
                    value.trim_start().starts_with('{'),
                    "--grant #{n} requires a JSON object"
                );
                serde_json::from_str::<Grant>(&value)
                    .map(Into::into)
                    .map_err(|e| anyhow!("invalid --grant #{n}  {}", text(&e.to_string())))
            })
            .collect::<Result<Vec<rpc::Grant>>>()?;
        // Never parse and re-encode a payload: exact bytes are part of
        // the receipt, including whitespace and integers above 2^53.
        let payload = match (self.payload, self.payload_file) {
            (Some(value), None) => value.into_bytes(),
            (None, Some(path)) => crate::cli::request_file(&path, "payload")?,
            _ => bail!("supply one of --payload and --payload-file"),
        };
        let body = rpc::AddTaskRequest {
            name: self.name,
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            depends_on: self.depends_on,
            scope,
            payload: Some(payload),
            timeout_ms: self.timeout_ms,
            priority: self.priority,
            tags: self.tags,
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.add_task(request).await },
            |out, reply, machine| {
                ensure!(
                    !reply.task_id.trim().is_empty()
                        && TaskState::try_from(reply.status)? == TaskState::Pending,
                    "invalid creation receipt"
                );
                saved(out, &reply.task_id, TaskState::Pending, machine)
            },
        )
        .await
    }
}

#[derive(Args)]
pub struct Delete {
    task_id: String,
    /// Reviewed version, required for a failed task.
    #[arg(long)]
    expected_node_version: Option<u64>,
    #[command(flatten)]
    pub(super) project: Project,
}

#[derive(Args)]
pub struct Cancel {
    /// Running task ID to cancel.
    #[arg(value_name = "ID")]
    task_id: String,
    /// Optional non-blank reason recorded on the ended attempt.
    #[arg(long)]
    reason: Option<String>,
    #[command(flatten)]
    pub(super) project: Project,
}

#[derive(Args)]
pub struct Retry {
    /// Failed task ID to retry in-place.
    #[arg(value_name = "ID")]
    task_id: String,
    /// Reviewed node_version of the failed task.
    #[arg(long)]
    expected_node_version: u64,
    /// Attempts allowed in the reopened retry cycle (default 1).
    #[arg(long)]
    extra_attempts: Option<u32>,
    /// Optional non-blank guidance or answer to a Worker help_request.
    #[arg(long)]
    hint: Option<String>,
    #[command(flatten)]
    pub(super) project: Project,
}

#[derive(Args)]
pub struct Update {
    /// Pending task ID to update in-place.
    #[arg(value_name = "ID")]
    task_id: String,
    /// Reviewed node_version of the pending task.
    #[arg(long)]
    expected_node_version: u64,
    /// New short public name for the task.
    #[arg(long, conflicts_with = "clear_name")]
    name: Option<String>,
    /// Clear the task's public name.
    #[arg(long, conflicts_with = "name")]
    clear_name: bool,
    /// New inline JSON payload.
    #[arg(long, allow_hyphen_values = true, conflicts_with = "payload_file")]
    payload: Option<String>,
    /// Path to new UTF-8 JSON payload (use - for stdin).
    #[arg(long, value_name = "PATH", conflicts_with = "payload")]
    payload_file: Option<PathBuf>,
    /// Replace direct prerequisite task IDs (repeat per dependency).
    #[arg(long, value_name = "ID", conflicts_with = "clear_depends_on")]
    depends_on: Vec<String>,
    /// Clear all direct prerequisite task IDs.
    #[arg(long, conflicts_with = "depends_on")]
    clear_depends_on: bool,
    /// Replace artifact grants (repeat per JSON grant object).
    #[arg(long = "grant", value_name = "JSON", conflicts_with = "clear_scope")]
    grants: Vec<String>,
    /// Clear all artifact grants.
    #[arg(long, conflicts_with = "grants")]
    clear_scope: bool,
    /// Optional per-task execution timeout in milliseconds.
    #[arg(long, value_name = "MS", conflicts_with = "clear_timeout_ms")]
    timeout_ms: Option<u64>,
    /// Clear the per-task execution timeout.
    #[arg(long, conflicts_with = "timeout_ms")]
    clear_timeout_ms: bool,
    /// Scheduling priority (higher runs first).
    #[arg(long, allow_hyphen_values = true)]
    priority: Option<i32>,
    /// Replace required Slave capability tags (repeat per tag).
    #[arg(long = "tag", value_name = "TAG", conflicts_with = "clear_tags")]
    tags: Vec<String>,
    /// Clear all required capability tags.
    #[arg(long, conflicts_with = "tags")]
    clear_tags: bool,
    #[command(flatten)]
    pub(super) project: Project,
}

impl Cancel {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let body = rpc::CancelTaskRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            task_id: self.task_id,
            reason: self.reason,
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.cancel_task(request).await },
            |out, reply, machine| {
                ensure!(
                    reply.task_id == body.task_id,
                    "unexpected task in cancellation receipt"
                );
                let status = TaskState::try_from(reply.status)?;
                ensure!(status == TaskState::Failed, "invalid cancellation receipt");
                if machine {
                    return json(
                        out,
                        json!({
                            "task_id": reply.task_id,
                            "status": status.as_str_name(),
                            "node_version": reply.node_version,
                        }),
                    );
                }
                writeln!(
                    out,
                    "{}  version {}  {}",
                    text(&reply.task_id),
                    reply.node_version,
                    status.as_str_name()
                )?;
                Ok(())
            },
        )
        .await
    }
}

impl Retry {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let body = rpc::RetryTaskRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            task_id: self.task_id,
            expected_node_version: self.expected_node_version,
            extra_attempts: self.extra_attempts,
            hint: self.hint,
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.retry_task(request).await },
            |out, reply, machine| {
                ensure!(
                    reply.task_id == body.task_id,
                    "unexpected task in retry receipt"
                );
                let status = TaskState::try_from(reply.status)?;
                ensure!(status == TaskState::Pending, "invalid retry receipt");
                if machine {
                    return json(
                        out,
                        json!({
                            "task_id": reply.task_id,
                            "status": status.as_str_name(),
                            "node_version": reply.node_version,
                        }),
                    );
                }
                writeln!(
                    out,
                    "{}  version {}  {}",
                    text(&reply.task_id),
                    reply.node_version,
                    status.as_str_name()
                )?;
                Ok(())
            },
        )
        .await
    }
}

impl Update {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let replace_scope = self.clear_scope || !self.grants.is_empty();
        let scope = self
            .grants
            .into_iter()
            .enumerate()
            .map(|(i, value)| {
                let n = i + 1;
                ensure!(
                    value.trim_start().starts_with('{'),
                    "--grant #{n} requires a JSON object"
                );
                serde_json::from_str::<Grant>(&value)
                    .map(Into::into)
                    .map_err(|e| anyhow!("invalid --grant #{n}  {}", text(&e.to_string())))
            })
            .collect::<Result<Vec<rpc::Grant>>>()?;
        let payload = match (self.payload, self.payload_file) {
            (Some(value), None) => Some(value.into_bytes()),
            (None, Some(path)) => Some(crate::cli::request_file(&path, "payload")?),
            (None, None) => None,
            _ => bail!("supply at most one of --payload and --payload-file"),
        };
        let replace_depends_on = self.clear_depends_on || !self.depends_on.is_empty();
        let replace_tags = self.clear_tags || !self.tags.is_empty();
        let body = rpc::UpdateTaskRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            task_id: self.task_id,
            expected_node_version: self.expected_node_version,
            name: self.name,
            clear_name: self.clear_name,
            payload,
            replace_scope,
            scope,
            replace_depends_on,
            depends_on: self.depends_on,
            timeout_ms: self.timeout_ms,
            clear_timeout_ms: self.clear_timeout_ms,
            priority: self.priority,
            replace_tags,
            tags: self.tags,
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.update_task(request).await },
            |out, reply, machine| {
                ensure!(
                    reply.task_id == body.task_id,
                    "unexpected task in update receipt"
                );
                let status = TaskState::try_from(reply.status)?;
                ensure!(status == TaskState::Pending, "invalid update receipt");
                if machine {
                    return json(
                        out,
                        json!({
                            "task_id": reply.task_id,
                            "status": status.as_str_name(),
                            "node_version": reply.node_version,
                            "graph_version": reply.graph_version,
                        }),
                    );
                }
                writeln!(
                    out,
                    "{}  version {}  graph {}  {}",
                    text(&reply.task_id),
                    reply.node_version,
                    reply.graph_version,
                    status.as_str_name()
                )?;
                Ok(())
            },
        )
        .await
    }
}

impl Delete {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let body = rpc::DeleteTaskRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            task_id: self.task_id,
            expected_node_version: self.expected_node_version,
        };
        s.invoke(
            &body,
            |mut client, request| async move { client.delete_task(request).await },
            |out, reply, machine| {
                ensure!(
                    reply.task_id == body.task_id,
                    "unexpected task in deletion receipt"
                );
                let status = TaskState::try_from(reply.status)?;
                if let Some(refusal) = reply.refusal {
                    ensure!(
                        status == TaskState::Unspecified,
                        "inconsistent deletion receipt"
                    );
                    return refused(out, &reply.task_id, refusal, machine);
                }
                ensure!(status == TaskState::Deleted, "invalid deletion receipt");
                saved(out, &reply.task_id, status, machine)
            },
        )
        .await
    }
}

fn saved(out: &mut dyn Write, id: &str, status: TaskState, machine: bool) -> Result<()> {
    if machine {
        return json(out, json!({"task_id":id,"status":status.as_str_name()}));
    }
    writeln!(out, "{}  {}", text(id), status.as_str_name())?;
    Ok(())
}

// An in-band refusal carries the complete successor list even when that
// list is too large for gRPC trailers. It must still fail the CLI command.
fn refused(out: &mut dyn Write, id: &str, refusal: rpc::Rejection, machine: bool) -> Result<()> {
    let state = refusal
        .task_state
        .map(TaskState::try_from)
        .transpose()?
        .map(|s| s.as_str_name());
    if machine {
        json(
            out,
            json!({
                "task_id":id,
                "refusal":{"code":refusal.code,"task_state":state,
                    "related_task_ids":refusal.related_task_ids},
            }),
        )?;
        out.flush()?;
        bail!("{}  deletion refused for {}", text(&refusal.code), text(id));
    }
    let mut reason = format!("{}  {}", text(&refusal.code), text(id));
    if let Some(state) = state {
        reason.push_str("  ");
        reason.push_str(state);
    }
    if !refusal.related_task_ids.is_empty() {
        reason.push_str("  blocks ");
        for (n, child) in refusal.related_task_ids.iter().enumerate() {
            if n > 0 {
                reason.push_str(", ");
            }
            reason.push_str(&text(child));
        }
    }
    bail!(reason)
}

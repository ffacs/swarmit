use anyhow::{Result, ensure};
use clap::Subcommand;
use swarmit::{
    rpc::{
        ExportTaskRequest, GetTaskHistoryRequest, GetTaskRequest, ListFailedTasksRequest,
        ListFailedTasksResponse, TaskState,
    },
    store::{Attempt, TaskDetails, TaskExport, TaskHistory},
};

use super::connect::{Project, json, text, utc};

mod batch;
mod edit;
mod result;

#[derive(Subcommand)]
pub enum Command {
    /// Create a task from one JSON payload and its direct prerequisites.
    Add(edit::Add),
    /// Create a DAG in one transaction and print its local-to-permanent ID mapping.
    AddBatch(batch::AddBatch),
    /// Atomically replace a failed task and its downstream tasks from a reviewed export.
    Rebuild(batch::Batch),
    /// Export a failed subgraph, apply targeted updates/removals/additions, and atomically rebuild it.
    PatchRebuild(batch::PatchRebuild),
    /// Delete a pending or failed task with no remaining successors.
    Delete(edit::Delete),
    /// Cancel a running task (revokes its active lease and marks it FAILED without retry).
    Cancel(edit::Cancel),
    /// Retry a failed task in-place while preserving its ID and downstream dependents.
    Retry(edit::Retry),
    /// Update a pending task's name, payload, scope or direct dependencies in-place.
    Update(edit::Update),
    /// Inspect a task's payload, grants and direct prerequisites as a project administrator.
    Show {
        /// Task ID from the dashboard, status or task failures.
        #[arg(value_name = "ID")]
        task_id: String,
        #[command(flatten)]
        project: Project,
    },
    /// Inspect all execution attempts for a task as a project administrator.
    History {
        /// Task ID to inspect attempt history for.
        #[arg(value_name = "ID")]
        task_id: String,
        #[command(flatten)]
        project: Project,
    },
    /// Export a failed task and its downstream tasks as one JSON document.
    Export {
        /// Failed task to rebuild.
        #[arg(value_name = "ID")]
        task_id: String,
        #[command(flatten)]
        project: Project,
    },
    /// Inspect a completed task's JSON outputs, files and published revisions.
    Result(result::ResultArgs),
    /// Inspect multiple completed tasks' results in a single command.
    Results(result::ResultsBatchArgs),
    /// Read a bounded UTF-8 text preview of one published attachment without writing to disk.
    ReadAttachment(result::ReadAttachment),
    /// Download all published attachments without overwriting existing files.
    Download {
        #[command(flatten)]
        task: result::Task,
        /// Directory to create or populate with the attachment names.
        #[arg(long, value_name = "DIR")]
        output: std::path::PathBuf,
    },
    /// List failed tasks, their open questions and blocked successors.
    Failures(Project),
}

impl Command {
    pub fn wants_json(&self) -> bool {
        match self {
            Self::Add(args) => args.project.json,
            Self::AddBatch(args) => args.project.json,
            Self::Rebuild(args) => args.project.json,
            Self::PatchRebuild(args) => args.project.json,
            Self::Delete(args) => args.project.json,
            Self::Cancel(args) => args.project.json,
            Self::Retry(args) => args.project.json,
            Self::Update(args) => args.project.json,
            Self::Result(args) => args.task.project.json,
            Self::Results(args) => args.project.json,
            Self::ReadAttachment(args) => args.project.json,
            Self::Download { task, .. } => task.project.json,
            Self::Show { project, .. }
            | Self::History { project, .. }
            | Self::Export { project, .. }
            | Self::Failures(project) => project.json,
        }
    }

    pub async fn run(self) -> Result<()> {
        match self {
            Self::Add(args) => args.run().await,
            Self::AddBatch(args) => args.run().await,
            Self::Rebuild(args) => args.rebuild().await,
            Self::PatchRebuild(args) => args.run().await,
            Self::Delete(args) => args.run().await,
            Self::Cancel(args) => args.run().await,
            Self::Retry(args) => args.run().await,
            Self::Update(args) => args.run().await,
            Self::Result(args) => args.run().await,
            Self::Results(args) => args.run().await,
            Self::ReadAttachment(args) => args.run().await,
            Self::Download { task, output } => task.run(Some(output)).await,
            Self::Show { task_id, project } => {
                let s = project.open()?;
                let body = GetTaskRequest {
                    project_id: s.project.clone(),
                    request_id: s.request_id.clone(),
                    task_id,
                };
                s.invoke(
                    &body,
                    |mut client, request| async move { client.get_task(request).await },
                    |out, reply, machine| {
                        ensure!(reply.task_id == body.task_id, "unexpected task in response");
                        show(out, TaskDetails::try_from(reply)?, machine)
                    },
                )
                .await
            }
            Self::History { task_id, project } => {
                let s = project.open()?;
                let body = GetTaskHistoryRequest {
                    project_id: s.project.clone(),
                    request_id: s.request_id.clone(),
                    task_id,
                };
                s.invoke(
                    &body,
                    |mut client, request| async move { client.get_task_history(request).await },
                    |out, reply, machine| {
                        ensure!(reply.task_id == body.task_id, "unexpected task in response");
                        let view = TaskHistory {
                            task_id: reply.task_id,
                            node_version: reply.node_version,
                            observed_at: reply.observed_at,
                            attempts: reply
                                .attempts
                                .into_iter()
                                .map(|a| Attempt {
                                    attempt_no: a.attempt_no,
                                    attempt_limit: a.attempt_limit,
                                    holder: a.holder,
                                    started_at: a.started_at,
                                    expires_at: a.expires_at,
                                    ended_at: a.ended_at,
                                    outcome: a.outcome,
                                    reason: a.reason,
                                    help_request: a.help_request,
                                    diagnostics: a.diagnostics,
                                    progress_message: a.progress_message,
                                    progress_percent: a.progress_percent,
                                })
                                .collect(),
                        };
                        history(out, &view, machine)
                    },
                )
                .await
            }
            Self::Export { task_id, project } => {
                let s = project.open()?;
                let body = ExportTaskRequest {
                    project_id: s.project.clone(),
                    request_id: s.request_id.clone(),
                    task_id,
                };
                s.invoke(
                    &body,
                    |mut client, request| async move { client.export_task(request).await },
                    |out, reply, _| {
                        ensure!(
                            reply.project_id == body.project_id
                                && reply.root_task_id == body.task_id,
                            "unexpected project or task in export"
                        );
                        let export = TaskExport::try_from(reply)?;
                        out.write_all(&export.encode_json()?)?;
                        writeln!(out)?;
                        Ok(())
                    },
                )
                .await
            }
            Self::Failures(project) => {
                let s = project.open()?;
                s.invoke(
                    &ListFailedTasksRequest {
                        project_id: s.project.clone(),
                        request_id: s.request_id.clone(),
                    },
                    |mut client, request| async move { client.list_failed_tasks(request).await },
                    failures,
                )
                .await
            }
        }
    }
}

fn history(out: &mut dyn std::io::Write, h: &TaskHistory, machine: bool) -> Result<()> {
    if machine {
        return json(out, h);
    }
    writeln!(
        out,
        "{}  version {}  {} attempt(s)  observed at {}",
        text(&h.task_id),
        h.node_version,
        h.attempts.len(),
        utc(h.observed_at)
    )?;
    for a in &h.attempts {
        let outcome = a.outcome.as_deref().unwrap_or("RUNNING");
        write!(
            out,
            "  attempt {}/{}  {}  {}",
            a.attempt_no,
            a.attempt_limit,
            text(&a.holder),
            text(outcome)
        )?;
        if let Some(ended) = a.ended_at {
            write!(out, "  ended {}", utc(ended))?;
        } else {
            write!(out, "  expires {}", utc(a.expires_at))?;
        }
        writeln!(out)?;
        if let Some(reason) = &a.reason {
            writeln!(out, "    reason: {}", text(reason))?;
        }
        if let Some(help) = &a.help_request {
            writeln!(out, "    help_request: {}", text(help))?;
        }
        if a.progress_message.is_some() || a.progress_percent.is_some() {
            write!(out, "    progress:")?;
            if let Some(pct) = a.progress_percent {
                write!(out, " {pct}%")?;
            }
            if let Some(msg) = &a.progress_message {
                write!(out, " {}", text(msg))?;
            }
            writeln!(out)?;
        }
        if let Some(diag) = &a.diagnostics {
            writeln!(out, "    diagnostics: {}", text(diag))?;
        }
    }
    Ok(())
}

fn show(out: &mut dyn std::io::Write, task: TaskDetails, machine: bool) -> Result<()> {
    if machine {
        out.write_all(&task.encode_json()?)?;
        writeln!(out)?;
        return Ok(());
    }
    let deps = if task.depends_on.is_empty() {
        "none".to_owned()
    } else {
        task.depends_on.join(", ")
    };
    let payload = std::str::from_utf8(&task.payload)?;
    let scope = serde_json::to_string(&task.scope)?;
    if let Some(name) = &task.name {
        writeln!(out, "{}", text(name))?;
    }
    writeln!(
        out,
        "{}  version {}  {}",
        text(&task.task_id),
        task.node_version,
        TaskState::from(task.status).as_str_name()
    )?;
    writeln!(out, "  Depends on  {}", text(&deps))?;
    writeln!(out, "  Payload     {}", text(payload))?;
    writeln!(out, "  Scope       {}", text(&scope))?;
    if let Some(ms) = task.timeout_ms {
        writeln!(out, "  Timeout     {ms} ms")?;
    }
    if task.priority != 0 {
        writeln!(out, "  Priority    {}", task.priority)?;
    }
    if !task.tags.is_empty() {
        writeln!(out, "  Tags        {}", text(&task.tags.join(", ")))?;
    }
    Ok(())
}

fn failures(
    out: &mut dyn std::io::Write,
    reply: ListFailedTasksResponse,
    machine: bool,
) -> Result<()> {
    ensure!(
        reply.tasks.iter().all(|t| !t.task_id.trim().is_empty()
            && t.failure
                .as_ref()
                .is_some_and(|f| !f.reason.trim().is_empty())),
        "incomplete failure list"
    );
    if machine {
        return json(out, &reply);
    }
    if reply.tasks.is_empty() {
        writeln!(out, "No failed tasks.")?;
    }
    for task in reply.tasks {
        let failure = task.failure.unwrap();
        write!(
            out,
            "{}  version {}",
            text(&task.task_id),
            task.node_version
        )?;
        if !task.successors.is_empty() {
            write!(
                out,
                "  blocks {}",
                task.successors
                    .iter()
                    .map(|id| text(id))
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
        }
        writeln!(out)?;
        if let Some(question) = failure.help_request {
            writeln!(out, "  {}", text(&question))?;
        }
        writeln!(
            out,
            "  {}  (attempt {}/{}, failed at {})",
            text(&failure.reason),
            task.attempts_used,
            task.attempts_allowed,
            utc(task.failed_at)
        )?;
        if let Some(diag) = task.diagnostics {
            writeln!(out, "  diagnostics: {}", text(&diag))?;
        }
    }
    Ok(())
}

use anyhow::{Result, ensure};
use clap::Subcommand;
use swarmit::{
    rpc::{
        ExportTaskRequest, GetTaskRequest, ListFailedTasksRequest, ListFailedTasksResponse,
        TaskState,
    },
    store::{TaskDetails, TaskExport},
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
    AddBatch(batch::Batch),
    /// Atomically replace a failed task and its downstream tasks from a reviewed export.
    Rebuild(batch::Batch),
    /// Delete a pending or failed task with no remaining successors.
    Delete(edit::Delete),
    /// Inspect a task's payload, grants and direct prerequisites as a project administrator.
    Show {
        /// Task ID from the dashboard, status or task failures.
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
    Result(result::Task),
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
    pub async fn run(self) -> Result<()> {
        match self {
            Self::Add(args) => args.run().await,
            Self::AddBatch(args) => args.add().await,
            Self::Rebuild(args) => args.rebuild().await,
            Self::Delete(args) => args.run().await,
            Self::Result(task) => task.run(None).await,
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
    }
    Ok(())
}

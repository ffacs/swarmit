use anyhow::{Result, ensure};
use clap::Subcommand;
use serde_json::json;
use swarmit::rpc::{ListFailedTasksRequest, ListFailedTasksResponse, RetryTaskRequest, TaskState};

use super::connect::{Project, json, text, utc};

mod edit;

#[derive(Subcommand)]
pub enum Command {
    /// Create a task from one JSON payload and its direct prerequisites.
    Add(edit::Add),
    /// Delete a pending or failed task with no remaining successors.
    Delete(edit::Delete),
    /// List failed tasks, their open questions and blocked successors.
    Failures(Project),
    /// Retry the failure at the reviewed node version.
    Retry {
        task_id: String,
        #[arg(long)]
        expected_node_version: u64,
        /// Reply or instructions for the next Worker. Required for help requests.
        #[arg(long)]
        guidance: Option<String>,
        #[command(flatten)]
        project: Project,
    },
}

impl Command {
    pub async fn run(self) -> Result<()> {
        match self {
            Self::Add(args) => args.run().await,
            Self::Delete(args) => args.run().await,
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
            Self::Retry {
                project,
                task_id,
                expected_node_version,
                guidance,
            } => {
                let s = project.open()?;
                s.invoke(
                    &RetryTaskRequest {
                        project_id: s.project.clone(),
                        request_id: s.request_id.clone(),
                        task_id: task_id.clone(),
                        expected_node_version,
                        guidance,
                    },
                    |mut client, request| async move { client.retry_task(request).await },
                    |out, reply, machine| {
                        let state = TaskState::try_from(reply.status)?;
                        ensure!(
                            reply.task_id == task_id
                                && state == TaskState::Pending
                                && expected_node_version.checked_add(1) == Some(reply.node_version),
                            "invalid retry receipt"
                        );
                        let status = state.as_str_name();
                        if machine {
                            return json(
                                out,
                                json!({
                                    "task_id":reply.task_id,
                                    "node_version":reply.node_version,
                                    "status":status
                                }),
                            );
                        }
                        writeln!(
                            out,
                            "{}  version {}  {status}",
                            text(&reply.task_id),
                            reply.node_version
                        )?;
                        Ok(())
                    },
                )
                .await
            }
        }
    }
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
        if let Some(guidance) = task.guidance {
            writeln!(out, "  Previous guidance  {}", text(&guidance))?;
        }
    }
    Ok(())
}

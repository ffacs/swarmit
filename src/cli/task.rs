use anyhow::{Result, ensure};
use clap::Subcommand;
use swarmit::rpc::{ListFailedTasksRequest, ListFailedTasksResponse};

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
    }
    Ok(())
}

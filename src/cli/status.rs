mod snapshot;

use super::connect::{Project, json, text, utc};
use anyhow::Result;
use clap::Args;
use std::io::Write;
use swarmit::{
    rpc::{GetProjectStatusRequest, PlanningState, TaskState},
    schedule::Status as State,
    store::{Decision, ProjectStatus, Revision, TaskStatus},
};

#[derive(Args)]
pub struct Status {
    /// Include the full history of this requirement alongside current project progress.
    #[arg(long, value_name = "ID")]
    requirement: Option<String>,
    #[command(flatten)]
    project: Project,
}

impl Status {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let body = GetProjectStatusRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
            requirement_id: self.requirement,
        };
        s.invoke(
            &body,
            |mut c, r| async move { c.get_project_status(r).await },
            |out, reply, machine| {
                let view = snapshot::decode(&body, reply)?;
                if machine {
                    json(out, &view)
                } else {
                    report(out, &view)
                }
            },
        )
        .await
    }
}

fn report(out: &mut dyn Write, view: &ProjectStatus) -> Result<()> {
    let complete = if view.project_complete {
        "COMPLETE"
    } else {
        "INCOMPLETE"
    };
    let current = |t: &TaskStatus| !matches!(t.status, State::Deleted | State::Replaced);
    let total = view.tasks.iter().filter(|t| current(t)).count();
    let done = view
        .tasks
        .iter()
        .filter(|t| t.status == State::Done)
        .count();
    writeln!(
        out,
        "{}  {complete}  {done}/{total} tasks done",
        text(&view.project_id)
    )?;
    writeln!(
        out,
        "Graph version {}  observed at {}",
        view.graph_version,
        utc(view.observed_at)
    )?;
    if !view.pending_decisions.is_empty() {
        writeln!(out, "\nNeeds attention")?;
    }
    for item in &view.pending_decisions {
        match item {
            Decision::Planning {
                requirement_id,
                version,
            } => writeln!(
                out,
                "  Planning failed  {} v{}",
                text(requirement_id),
                version
            )?,
            Decision::Task {
                task_id,
                needs_answer,
            } => {
                let action = if *needs_answer {
                    "Needs a reply"
                } else {
                    "Task failed"
                };
                writeln!(out, "  {action}  {}", text(task_id))?;
            }
            Decision::Conflict(conflict) => {
                write!(out, "  Conflict")?;
                for (id, v) in &conflict.versions {
                    write!(out, "  {} v{v}", text(id))?;
                }
                writeln!(out, "  {}", text(&conflict.question))?;
            }
        }
    }
    if !view.requirements.is_empty() {
        writeln!(out, "\nRequirements")?;
    }
    for r in &view.requirements {
        writeln!(
            out,
            "  {}  submitted by {}",
            text(&r.requirement_id),
            text(&r.submitter)
        )?;
        revision(out, &r.current)?;
        if r.history.len() > 1 {
            writeln!(out, "    Earlier versions")?;
            for old in r.history.iter().rev().skip(1) {
                revision(out, old)?;
            }
        }
    }
    if total > 0 {
        writeln!(out, "\nTasks")?;
    }
    for t in view.tasks.iter().filter(|t| current(t)) {
        task(out, t)?;
    }
    if total != view.tasks.len() {
        writeln!(out, "\nTask history")?;
    }
    for t in view.tasks.iter().filter(|t| !current(t)) {
        task(out, t)?;
    }
    Ok(())
}

fn revision(out: &mut dyn Write, r: &Revision) -> Result<()> {
    writeln!(
        out,
        "    v{}  {}  {}  {}",
        r.version,
        PlanningState::from(r.state).as_str_name(),
        text(&r.author),
        utc(r.created_at)
    )?;
    writeln!(out, "      {}", text(&r.goal))?;
    if let Some(at) = r.next_retry_at {
        writeln!(out, "      Retry at {}", utc(at))?;
    }
    if let Some(message) = &r.last_error {
        writeln!(out, "      Planning error  {}", text(message))?;
    }
    if let Some(id) = &r.failure_id {
        writeln!(out, "      Failure ID  {}", text(id))?;
    }
    if !r.task_ids.is_empty() {
        writeln!(out, "      Plan  {}", ids(&r.task_ids))?;
        if r.task_ids != r.active_task_ids {
            writeln!(out, "      Current tasks  {}", ids(&r.active_task_ids))?;
        }
    }
    Ok(())
}

fn task(out: &mut dyn Write, t: &TaskStatus) -> Result<()> {
    write!(
        out,
        "  {}  version {}  {}",
        text(&t.task_id),
        t.node_version,
        TaskState::from(t.status).as_str_name()
    )?;
    if t.status == State::Pending {
        if t.unfinished.is_empty() {
            write!(out, "  Ready")?;
        } else {
            write!(out, "  Waiting for {}", ids(&t.unfinished))?;
        }
    }
    if t.needs_answer {
        write!(out, "  Needs a reply")?;
    }
    let shown = t.status == State::Pending && t.depends_on == t.unfinished;
    if !t.depends_on.is_empty() && !shown {
        write!(out, "  Depends on {}", ids(&t.depends_on))?;
    }
    writeln!(out)?;
    for (name, id) in &t.replacements {
        writeln!(out, "    {} -> {}", text(name), text(id))?;
    }
    Ok(())
}

fn ids(list: &[String]) -> String {
    if list.is_empty() {
        return "none".into();
    }
    list.iter().map(|s| text(s)).collect::<Vec<_>>().join(", ")
}

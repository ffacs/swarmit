mod snapshot;

use super::connect::{Project, json, text, utc};
use anyhow::Result;
use clap::Args;
use std::io::Write;
use swarmit::{
    rpc::{GetProjectStatusRequest, TaskState},
    schedule::Status as State,
    store::{Decision, ProjectStatus, TaskStatus},
};

#[derive(Args)]
pub struct Status {
    #[command(flatten)]
    project: Project,
}

impl Status {
    pub async fn run(self) -> Result<()> {
        let s = self.project.open()?;
        let body = GetProjectStatusRequest {
            project_id: s.project.clone(),
            request_id: s.request_id.clone(),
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
    for Decision::Task {
        task_id,
        needs_answer,
    } in &view.pending_decisions
    {
        let action = if *needs_answer {
            "Needs help"
        } else {
            "Task failed"
        };
        writeln!(out, "  {action}  {}", text(task_id))?;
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

fn task(out: &mut dyn Write, t: &TaskStatus) -> Result<()> {
    if let Some(name) = &t.name {
        write!(out, "  {}", text(name))?;
    }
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
        write!(out, "  Needs help")?;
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
    list.iter().map(|s| text(s)).collect::<Vec<_>>().join(", ")
}

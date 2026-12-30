//! Convert the wire representation once so terminal and JSON output use
//! the same state names, decision variants and visibility rules.
use anyhow::{Context, Result, bail, ensure};
use swarmit::{
    rpc::{self, TaskState, decision::Kind},
    schedule::Status,
    store::{Decision, ProjectStatus, TaskStatus},
};

pub(super) fn decode(
    request: &rpc::GetProjectStatusRequest,
    reply: rpc::GetProjectStatusResponse,
) -> Result<ProjectStatus> {
    ensure!(
        reply.project_id == request.project_id,
        "unexpected project in status"
    );
    Ok(ProjectStatus {
        project_id: reply.project_id,
        observed_at: reply.observed_at,
        graph_version: reply.graph_version,
        project_complete: reply.project_complete,
        pending_decisions: reply
            .pending_decisions
            .into_iter()
            .map(decision)
            .collect::<Result<_>>()?,
        tasks: reply.tasks.into_iter().map(task).collect::<Result<_>>()?,
    })
}

fn decision(item: rpc::Decision) -> Result<Decision> {
    let Kind::Task(t) = item.kind.context("missing decision")?;
    ensure!(!t.task_id.trim().is_empty(), "incomplete task decision");
    Ok(Decision::Task {
        task_id: t.task_id,
        needs_answer: t.needs_answer,
    })
}

fn task(t: rpc::TaskStatus) -> Result<TaskStatus> {
    ensure!(!t.task_id.trim().is_empty(), "missing task ID");
    ensure!(t.node_version > 0, "missing task version");
    let status = match TaskState::try_from(t.status)? {
        TaskState::Pending => Status::Pending,
        TaskState::Running => Status::Running,
        TaskState::Failed => Status::Failed,
        TaskState::Done => Status::Done,
        TaskState::Replaced => Status::Replaced,
        TaskState::Deleted => Status::Deleted,
        TaskState::Unspecified => bail!("missing task state"),
    };
    Ok(TaskStatus {
        task_id: t.task_id,
        name: t.name,
        node_version: t.node_version,
        status,
        depends_on: t.depends_on,
        unfinished: t.unfinished,
        replacements: t.replacements,
        needs_answer: t.needs_answer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_decisions_without_reviewable_targets() {
        assert!(decision(rpc::Decision::default()).is_err());
        let kind = Kind::Task(rpc::TaskDecision::default());
        assert!(decision(rpc::Decision { kind: Some(kind) }).is_err());
    }

    #[test]
    fn do_not_print_an_incomplete_or_mismatched_snapshot() {
        let request = rpc::GetProjectStatusRequest {
            project_id: "test".into(),
            request_id: "read".into(),
        };
        let mut reply = rpc::GetProjectStatusResponse::default();
        assert!(decode(&request, reply.clone()).is_err());
        reply.project_id = request.project_id.clone();
        decode(&request, reply.clone()).unwrap();
        reply.tasks.push(rpc::TaskStatus {
            task_id: "t".into(),
            node_version: 3,
            status: 999,
            ..Default::default()
        });
        assert!(decode(&request, reply).is_err());
    }
}

//! Convert the wire representation once so terminal and JSON output use
//! the same state names, decision variants and visibility rules.
use anyhow::{Context, Result, bail, ensure};
use swarmit::{
    rpc::{self, TaskState, decision::Kind},
    schedule::Status,
    store::{
        self, Decision, PlanningState, ProjectStatus, RequirementStatus, Revision, TaskStatus,
    },
};

pub(super) fn decode(
    request: &rpc::GetProjectStatusRequest,
    reply: rpc::GetProjectStatusResponse,
) -> Result<ProjectStatus> {
    ensure!(
        reply.project_id == request.project_id,
        "unexpected project in status"
    );
    let requirements = reply
        .requirements
        .into_iter()
        .map(requirement)
        .collect::<Result<Vec<_>>>()?;
    if let Some(id) = &request.requirement_id {
        ensure!(
            requirements.iter().any(|r| &r.requirement_id == id
                && r.history.last() == Some(&r.current)
                && r.history
                    .iter()
                    .zip(1_u64..)
                    .all(|(item, version)| item.version == version)),
            "missing or stale revision history"
        );
    }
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
        requirements,
        tasks: reply.tasks.into_iter().map(task).collect::<Result<_>>()?,
    })
}

fn decision(item: rpc::Decision) -> Result<Decision> {
    Ok(match item.kind.context("missing decision")? {
        Kind::Conflict(c) => {
            ensure!(
                !c.question.trim().is_empty()
                    && c.versions.len() >= 2
                    && c.versions
                        .iter()
                        .all(|(id, v)| !id.trim().is_empty() && *v > 0),
                "incomplete requirement conflict"
            );
            Decision::Conflict(store::Conflict {
                versions: c.versions,
                question: c.question,
            })
        }
        Kind::Planning(p) => {
            ensure!(
                !p.requirement_id.trim().is_empty() && p.version > 0,
                "incomplete planning decision"
            );
            Decision::Planning {
                requirement_id: p.requirement_id,
                version: p.version,
            }
        }
        Kind::Task(t) => {
            ensure!(!t.task_id.trim().is_empty(), "incomplete task decision");
            Decision::Task {
                task_id: t.task_id,
                needs_answer: t.needs_answer,
            }
        }
    })
}

fn requirement(r: rpc::RequirementStatus) -> Result<RequirementStatus> {
    ensure!(
        !r.requirement_id.trim().is_empty(),
        "missing requirement ID"
    );
    Ok(RequirementStatus {
        requirement_id: r.requirement_id,
        submitter: r.submitter,
        current: revision(r.current.context("missing current revision")?)?,
        history: r.history.into_iter().map(revision).collect::<Result<_>>()?,
    })
}

fn revision(r: rpc::Revision) -> Result<Revision> {
    use rpc::PlanningState as State;
    let state = match State::try_from(r.state)? {
        State::PendingPlan => PlanningState::PendingPlan,
        State::Planning => PlanningState::Planning,
        State::PlanFailed => PlanningState::PlanFailed,
        State::Planned => PlanningState::Planned,
        State::Unspecified => bail!("missing planning state"),
    };
    ensure!(r.version > 0, "missing requirement version");
    Ok(Revision {
        version: r.version,
        goal: r.goal,
        author: r.author,
        created_at: r.created_at,
        state,
        next_retry_at: r.next_retry_at,
        last_error: r.last_error,
        failure_id: r.failure_id,
        task_ids: r.task_ids,
        active_task_ids: r.active_task_ids,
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
        for kind in [
            Kind::Conflict(rpc::Conflict::default()),
            Kind::Planning(rpc::PlanningDecision {
                requirement_id: "r".into(),
                version: 0,
            }),
            Kind::Task(rpc::TaskDecision::default()),
        ] {
            assert!(decision(rpc::Decision { kind: Some(kind) }).is_err());
        }
    }

    #[test]
    fn do_not_print_an_incomplete_or_mismatched_snapshot() {
        let request = rpc::GetProjectStatusRequest {
            project_id: "test".into(),
            request_id: "read".into(),
            requirement_id: Some("r".into()),
        };
        let mut reply = rpc::GetProjectStatusResponse::default();
        assert!(decode(&request, reply.clone()).is_err());
        reply.project_id = request.project_id.clone();
        let latest = rpc::Revision {
            version: 2,
            state: rpc::PlanningState::Planned.into(),
            ..Default::default()
        };
        reply.requirements.push(rpc::RequirementStatus {
            requirement_id: "r".into(),
            current: Some(latest.clone()),
            history: vec![latest.clone()],
            ..Default::default()
        });
        assert!(decode(&request, reply.clone()).is_err());
        reply.requirements[0].history.insert(
            0,
            rpc::Revision {
                version: 1,
                ..latest
            },
        );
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

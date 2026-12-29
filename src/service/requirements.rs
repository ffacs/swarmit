use super::*;
use crate::schedule;

impl Master {
    pub async fn submit_requirement(
        &self,
        request: Request<rpc::SubmitRequirementRequest>,
    ) -> Result<Response<rpc::SubmitRequirementResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let saved = auth
            .execute(move |s, c| s.submit_requirement(c, &body.goal))
            .await?;
        Ok(Response::new(rpc::SubmitRequirementResponse {
            requirement_id: saved.requirement_id,
            requirement_version: saved.requirement_version,
            state: rpc::PlanningState::from(saved.state).into(),
        }))
    }

    pub async fn revise_requirement(
        &self,
        request: Request<rpc::ReviseRequirementRequest>,
    ) -> Result<Response<rpc::ReviseRequirementResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let saved = auth
            .execute(move |s, c| {
                s.revise_requirement(
                    c,
                    &body.requirement_id,
                    body.expected_requirement_version,
                    &body.goal,
                )
            })
            .await?;
        Ok(Response::new(rpc::ReviseRequirementResponse {
            requirement_id: saved.requirement_id,
            requirement_version: saved.requirement_version,
            state: rpc::PlanningState::from(saved.state).into(),
        }))
    }

    pub async fn retry_planning(
        &self,
        request: Request<rpc::RetryPlanningRequest>,
    ) -> Result<Response<rpc::RetryPlanningResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let saved = auth
            .execute(move |s, c| {
                s.retry_planning(
                    c,
                    &body.requirement_id,
                    body.expected_requirement_version,
                    &body.failure_id,
                )
            })
            .await?;
        Ok(Response::new(rpc::RetryPlanningResponse {
            requirement_id: saved.requirement_id,
            requirement_version: saved.requirement_version,
            state: rpc::PlanningState::from(saved.state).into(),
        }))
    }

    pub async fn get_project_status(
        &self,
        request: Request<rpc::GetProjectStatusRequest>,
    ) -> Result<Response<rpc::GetProjectStatusResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let status = auth
            .execute(move |s, c| s.project_status(c, body.requirement_id.as_deref()))
            .await?;
        let reply = status.into();
        // A large history can take time to map. Withhold restricted fields
        // if the caller was demoted during that conversion.
        auth.check()?;
        Ok(Response::new(reply))
    }
}

impl From<store::PlanningState> for rpc::PlanningState {
    fn from(state: store::PlanningState) -> Self {
        match state {
            store::PlanningState::PendingPlan => Self::PendingPlan,
            store::PlanningState::Planning => Self::Planning,
            store::PlanningState::PlanFailed => Self::PlanFailed,
            store::PlanningState::Planned => Self::Planned,
        }
    }
}

impl From<schedule::Status> for rpc::TaskState {
    fn from(state: schedule::Status) -> Self {
        match state {
            schedule::Status::Pending => Self::Pending,
            schedule::Status::Running => Self::Running,
            schedule::Status::Done => Self::Done,
            schedule::Status::Failed => Self::Failed,
            schedule::Status::Replaced => Self::Replaced,
            schedule::Status::Deleted => Self::Deleted,
        }
    }
}

impl From<store::Revision> for rpc::Revision {
    fn from(revision: store::Revision) -> Self {
        Self {
            version: revision.version,
            goal: revision.goal,
            author: revision.author,
            created_at: revision.created_at,
            state: rpc::PlanningState::from(revision.state).into(),
            next_retry_at: revision.next_retry_at,
            last_error: revision.last_error,
            failure_id: revision.failure_id,
            task_ids: revision.task_ids,
            active_task_ids: revision.active_task_ids,
        }
    }
}

impl From<store::Decision> for rpc::Decision {
    fn from(decision: store::Decision) -> Self {
        use rpc::decision::Kind;
        let kind = match decision {
            store::Decision::Conflict(c) => Kind::Conflict(rpc::Conflict {
                versions: c.versions,
                question: c.question,
            }),
            store::Decision::Planning {
                requirement_id,
                version,
            } => Kind::Planning(rpc::PlanningDecision {
                requirement_id,
                version,
            }),
            store::Decision::Task {
                task_id,
                needs_answer,
            } => Kind::Task(rpc::TaskDecision {
                task_id,
                needs_answer,
            }),
        };
        Self { kind: Some(kind) }
    }
}

impl From<store::ProjectStatus> for rpc::GetProjectStatusResponse {
    fn from(status: store::ProjectStatus) -> Self {
        Self {
            project_id: status.project_id,
            observed_at: status.observed_at,
            graph_version: status.graph_version,
            project_complete: status.project_complete,
            pending_decisions: status
                .pending_decisions
                .into_iter()
                .map(Into::into)
                .collect(),
            requirements: status
                .requirements
                .into_iter()
                .map(|r| rpc::RequirementStatus {
                    requirement_id: r.requirement_id,
                    submitter: r.submitter,
                    current: Some(r.current.into()),
                    history: r.history.into_iter().map(Into::into).collect(),
                })
                .collect(),
            tasks: status
                .tasks
                .into_iter()
                .map(|t| rpc::TaskStatus {
                    task_id: t.task_id,
                    node_version: t.node_version,
                    status: rpc::TaskState::from(t.status).into(),
                    depends_on: t.depends_on,
                    unfinished: t.unfinished,
                    replacements: t.replacements,
                    needs_answer: t.needs_answer,
                })
                .collect(),
        }
    }
}

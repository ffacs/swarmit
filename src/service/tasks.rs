use super::*;

pub(crate) fn scope(grants: &[rpc::Grant]) -> Result<Vec<store::Grant>, store::Rejection> {
    grants
        .iter()
        .map(|g| {
            let access = match g.access() {
                rpc::Access::Read => store::Access::Read,
                rpc::Access::Write => store::Access::Write,
                rpc::Access::Unspecified => return Err(store::Rejection::InvalidScope),
            };
            Ok(store::Grant {
                id: g.id.clone(),
                access,
                paths: g.paths.clone(),
            })
        })
        .collect()
}

impl Master {
    pub async fn add_task(
        &self,
        request: Request<rpc::AddTaskRequest>,
    ) -> Result<Response<rpc::AddTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let parsed = if body.payload.is_some() {
            scope(&body.scope)
        } else {
            Err(store::Rejection::InvalidPayload)
        };
        let saved = match parsed {
            Ok(scope) => {
                let task = store::NewTask {
                    payload: body.payload.expect("checked presence"),
                    depends_on: body.depends_on,
                    scope,
                };
                auth.execute(move |s, c| s.add_task(c, &task)).await?
            }
            Err(reason) => {
                let digest = rejected_digest(body).await?;
                auth.execute(move |s, c| s.reject_add_task(c, digest, reason))
                    .await?
            }
        };
        Ok(Response::new(rpc::AddTaskResponse {
            task_id: saved.task_id,
            status: rpc::TaskState::from(saved.status).into(),
        }))
    }

    pub async fn delete_task(
        &self,
        request: Request<rpc::DeleteTaskRequest>,
    ) -> Result<Response<rpc::DeleteTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let id = body.task_id.clone();
        let saved = auth
            .execute(move |s, c| s.delete_task(c, &body.task_id, body.expected_node_version))
            .await;
        let reply = match saved {
            Ok(deleted) => rpc::DeleteTaskResponse {
                task_id: deleted.task_id,
                status: rpc::TaskState::from(deleted.status).into(),
                refusal: None,
            },
            Err(AccessError::Rejected(
                reason @ (store::Rejection::HasDependents(_)
                | store::Rejection::StaleDeletion { .. }
                | store::Rejection::NotDeletable { .. }),
            )) => rpc::DeleteTaskResponse {
                task_id: id,
                status: rpc::TaskState::Unspecified.into(),
                refusal: Some(reason.into()),
            },
            Err(other) => return Err(other.into()),
        };
        auth.check()?;
        Ok(Response::new(reply))
    }

    pub async fn list_failed_tasks(
        &self,
        request: Request<rpc::ListFailedTasksRequest>,
    ) -> Result<Response<rpc::ListFailedTasksResponse>, Status> {
        let (auth, _) = self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let failed = auth.execute(|s, c| s.list_failed_tasks(c)).await?;
        let tasks = failed.into_iter().map(Into::into).collect();
        auth.check()?;
        Ok(Response::new(rpc::ListFailedTasksResponse { tasks }))
    }

    pub async fn retry_task(
        &self,
        request: Request<rpc::RetryTaskRequest>,
    ) -> Result<Response<rpc::RetryTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let saved = auth
            .execute(move |s, c| {
                s.retry_task(
                    c,
                    &body.task_id,
                    body.expected_node_version,
                    body.guidance.as_deref(),
                )
            })
            .await?;
        Ok(Response::new(rpc::RetryTaskResponse {
            task_id: saved.task_id,
            node_version: saved.node_version,
            status: rpc::TaskState::from(saved.status).into(),
        }))
    }
}

impl From<store::Failure> for rpc::Failure {
    fn from(failure: store::Failure) -> Self {
        Self {
            reason: failure.reason,
            help_request: failure.help_request,
        }
    }
}
impl From<store::FailedTask> for rpc::FailedTask {
    fn from(failed: store::FailedTask) -> Self {
        Self {
            task_id: failed.task_id,
            node_version: failed.node_version,
            attempts_used: failed.attempts_used,
            attempts_allowed: failed.attempts_allowed,
            failed_at: failed.failed_at,
            failure: Some(failed.failure.into()),
            guidance: failed.guidance,
            successors: failed.successors,
        }
    }
}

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
    pub async fn get_task(
        &self,
        request: Request<rpc::GetTaskRequest>,
    ) -> Result<Response<rpc::GetTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let task = auth
            .execute(move |s, c| s.get_task(c, &body.task_id))
            .await?;
        let reply = task.into();
        auth.check()?;
        Ok(Response::new(reply))
    }

    pub async fn export_task(
        &self,
        request: Request<rpc::ExportTaskRequest>,
    ) -> Result<Response<rpc::ExportTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let export = auth
            .execute(move |s, c| s.export_task(c, &body.task_id))
            .await?;
        let reply = rpc::ExportTaskResponse {
            project_id: export.project_id,
            graph_version: export.graph_version,
            root_task_id: export.root_task_id,
            failure: Some(export.failure.into()),
            tasks: export.tasks.into_iter().map(Into::into).collect(),
            delete_order: export.delete_order,
            add_order: export.add_order,
        };
        auth.check()?;
        Ok(Response::new(reply))
    }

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
                let options = store::TaskOptions {
                    timeout_ms: body.timeout_ms,
                    priority: body.priority.unwrap_or(0),
                    tags: body.tags,
                };
                auth.execute(move |s, c| {
                    s.add_task_with_options(c, &task, body.name.as_deref(), &options)
                })
                .await?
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

    pub async fn cancel_task(
        &self,
        request: Request<rpc::CancelTaskRequest>,
    ) -> Result<Response<rpc::CancelTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let cancelled = auth
            .execute(move |s, c| s.cancel_task(c, &body.task_id, body.reason.as_deref()))
            .await?;
        auth.check()?;
        Ok(Response::new(rpc::CancelTaskResponse {
            task_id: cancelled.task_id,
            status: rpc::TaskState::from(cancelled.status).into(),
            node_version: cancelled.node_version,
        }))
    }

    pub async fn retry_task(
        &self,
        request: Request<rpc::RetryTaskRequest>,
    ) -> Result<Response<rpc::RetryTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let retried = auth
            .execute(move |s, c| {
                s.retry_task(
                    c,
                    &body.task_id,
                    body.expected_node_version,
                    body.extra_attempts,
                    body.hint.as_deref(),
                )
            })
            .await?;
        auth.check()?;
        Ok(Response::new(rpc::RetryTaskResponse {
            task_id: retried.task_id,
            status: rpc::TaskState::from(retried.status).into(),
            node_version: retried.node_version,
        }))
    }

    pub async fn update_task(
        &self,
        request: Request<rpc::UpdateTaskRequest>,
    ) -> Result<Response<rpc::UpdateTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let parsed_scope = if body.replace_scope {
            scope(&body.scope).map(Some)
        } else if !body.scope.is_empty() {
            Err(store::Rejection::InvalidScope)
        } else {
            Ok(None)
        };
        let updated = match parsed_scope {
            Ok(scope) => {
                let depends_on = if body.replace_depends_on {
                    Some(body.depends_on)
                } else if !body.depends_on.is_empty() {
                    let digest = rejected_digest(rpc::UpdateTaskRequest {
                        project_id: body.project_id,
                        request_id: body.request_id,
                        task_id: body.task_id,
                        expected_node_version: body.expected_node_version,
                        name: body.name,
                        clear_name: body.clear_name,
                        payload: body.payload,
                        replace_scope: body.replace_scope,
                        scope: body.scope,
                        replace_depends_on: body.replace_depends_on,
                        depends_on: body.depends_on,
                        timeout_ms: body.timeout_ms,
                        clear_timeout_ms: body.clear_timeout_ms,
                        priority: body.priority,
                        replace_tags: body.replace_tags,
                        tags: body.tags,
                    })
                    .await?;
                    return Ok(Response::new(
                        auth.execute(move |s, c| {
                            s.reject_update_task(c, digest, store::Rejection::InvalidPayload)
                        })
                        .await?
                        .into(),
                    ));
                } else {
                    None
                };
                let tags = if body.replace_tags {
                    Some(body.tags)
                } else if !body.tags.is_empty() {
                    let digest = rejected_digest(rpc::UpdateTaskRequest {
                        project_id: body.project_id,
                        request_id: body.request_id,
                        task_id: body.task_id,
                        expected_node_version: body.expected_node_version,
                        name: body.name,
                        clear_name: body.clear_name,
                        payload: body.payload,
                        replace_scope: body.replace_scope,
                        scope: body.scope,
                        replace_depends_on: body.replace_depends_on,
                        depends_on: depends_on.unwrap_or_default(),
                        timeout_ms: body.timeout_ms,
                        clear_timeout_ms: body.clear_timeout_ms,
                        priority: body.priority,
                        replace_tags: body.replace_tags,
                        tags: body.tags,
                    })
                    .await?;
                    return Ok(Response::new(
                        auth.execute(move |s, c| {
                            s.reject_update_task(c, digest, store::Rejection::InvalidPayload)
                        })
                        .await?
                        .into(),
                    ));
                } else {
                    None
                };
                let update = store::TaskUpdate {
                    expected_node_version: body.expected_node_version,
                    name: body.name,
                    clear_name: body.clear_name,
                    payload: body.payload,
                    scope,
                    depends_on,
                    timeout_ms: body.timeout_ms,
                    clear_timeout_ms: body.clear_timeout_ms,
                    priority: body.priority,
                    tags,
                };
                auth.execute(move |s, c| s.update_task(c, &body.task_id, &update))
                    .await?
            }
            Err(reason) => {
                let digest = rejected_digest(body).await?;
                auth.execute(move |s, c| s.reject_update_task(c, digest, reason))
                    .await?
            }
        };
        auth.check()?;
        Ok(Response::new(updated.into()))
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
}

impl From<store::TaskUpdated> for rpc::UpdateTaskResponse {
    fn from(updated: store::TaskUpdated) -> Self {
        Self {
            task_id: updated.task_id,
            status: rpc::TaskState::from(updated.status).into(),
            node_version: updated.node_version,
            graph_version: updated.graph_version,
        }
    }
}

impl From<store::TaskDetails> for rpc::GetTaskResponse {
    fn from(task: store::TaskDetails) -> Self {
        Self {
            task_id: task.task_id,
            name: task.name,
            node_version: task.node_version,
            status: rpc::TaskState::from(task.status).into(),
            depends_on: task.depends_on,
            payload: task.payload,
            scope: task.scope.into_iter().map(Into::into).collect(),
            timeout_ms: task.timeout_ms,
            priority: task.priority,
            tags: task.tags,
        }
    }
}

impl TryFrom<rpc::GetTaskResponse> for store::TaskDetails {
    type Error = Status;

    fn try_from(reply: rpc::GetTaskResponse) -> Result<Self, Status> {
        if reply.task_id.trim().is_empty() || reply.node_version == 0 {
            return Err(Status::data_loss("missing task identity or version"));
        }
        let status = match reply.status() {
            rpc::TaskState::Pending => schedule::Status::Pending,
            rpc::TaskState::Running => schedule::Status::Running,
            rpc::TaskState::Done => schedule::Status::Done,
            rpc::TaskState::Failed => schedule::Status::Failed,
            rpc::TaskState::Replaced => schedule::Status::Replaced,
            rpc::TaskState::Deleted => schedule::Status::Deleted,
            rpc::TaskState::Unspecified => return Err(Status::data_loss("invalid task state")),
        };
        if !crate::json::valid(&reply.payload) {
            return Err(Status::data_loss("invalid task payload"));
        }
        Ok(Self {
            task_id: reply.task_id,
            name: reply.name,
            node_version: reply.node_version,
            status,
            depends_on: reply.depends_on,
            payload: reply.payload,
            scope: scope(&reply.scope).map_err(|_| Status::data_loss("invalid task scope"))?,
            timeout_ms: reply.timeout_ms,
            priority: reply.priority,
            tags: reply.tags,
        })
    }
}

impl TryFrom<rpc::ExportTaskResponse> for store::TaskExport {
    type Error = Status;

    fn try_from(reply: rpc::ExportTaskResponse) -> Result<Self, Status> {
        let invalid = || Status::data_loss("invalid task export");
        let failure = reply
            .failure
            .filter(|f| !f.reason.trim().is_empty())
            .ok_or_else(invalid)?;
        let tasks = reply
            .tasks
            .into_iter()
            .map(store::TaskDetails::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        if !tasks.first().is_some_and(|t| {
            t.task_id == reply.root_task_id && t.status == schedule::Status::Failed
        }) || !tasks.iter().map(|t| &t.task_id).eq(&reply.add_order)
            || !reply.add_order.iter().rev().eq(&reply.delete_order)
        {
            return Err(invalid());
        }
        Ok(Self {
            project_id: reply.project_id,
            graph_version: reply.graph_version,
            root_task_id: reply.root_task_id,
            failure: store::Failure {
                reason: failure.reason,
                help_request: failure.help_request,
            },
            tasks,
            delete_order: reply.delete_order,
            add_order: reply.add_order,
        })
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
            successors: failed.successors,
            diagnostics: failed.diagnostics,
        }
    }
}

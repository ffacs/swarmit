use super::*;
use rpc::claim_task_response::Result as Poll;

impl Master {
    pub async fn claim_task(
        &self,
        request: Request<rpc::ClaimTaskRequest>,
    ) -> Result<Response<rpc::ClaimTaskResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        let (claim, now) = auth
            .execute(|s, c| Ok((s.claim_task(c)?, s.observed_at())))
            .await?;
        let result = match claim {
            store::Claim::Assigned(task) => {
                Poll::Assigned(Box::new(assignment(body.project_id, task, now)))
            }
            store::Claim::Wait { retry_after_ms } => Poll::Wait(rpc::Wait { retry_after_ms }),
            store::Claim::Complete => Poll::Complete(rpc::Complete {}),
            store::Claim::Blocked {
                blockers,
                failed_requirements,
                conflicting_requirements,
                retry_after_ms,
            } => Poll::Blocked(rpc::Blocked {
                blockers: blockers
                    .into_iter()
                    .map(|b| rpc::Blocker {
                        task_id: b.task_id,
                        reason: b.reason,
                    })
                    .collect(),
                failed_requirements: failed_requirements.into_iter().map(Into::into).collect(),
                conflicting_requirements: conflicting_requirements
                    .into_iter()
                    .map(|versions| rpc::ConflictVersions { versions })
                    .collect(),
                retry_after_ms,
            }),
        };
        auth.check()?;
        Ok(Response::new(rpc::ClaimTaskResponse {
            result: Some(result),
        }))
    }

    pub async fn renew_lease(
        &self,
        request: Request<rpc::RenewLeaseRequest>,
    ) -> Result<Response<rpc::RenewLeaseResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        let binding = store::Binding {
            task_id: body.task_id,
            lease_id: body.lease_id,
        };
        let (lease, observed_at) = auth
            .execute(move |s, c| Ok((s.renew_lease(c, &binding)?, s.observed_at())))
            .await?;
        Ok(Response::new(rpc::RenewLeaseResponse {
            lease_id: lease.lease_id,
            expires_at: lease.expires_at,
            observed_at,
        }))
    }
}

fn assignment(project_id: String, task: store::Assignment, observed_at: i64) -> rpc::Assignment {
    rpc::Assignment {
        project_id,
        task_id: task.binding.task_id,
        lease_id: task.binding.lease_id,
        observed_at,
        expires_at: task.expires_at,
        snapshot_id: task.snapshot_id,
        payload: task.payload,
        inputs: task.inputs,
        input_attachments: task
            .input_attachments
            .into_iter()
            .map(|(id, files)| {
                (
                    id,
                    rpc::AttachmentList {
                        attachments: files.into_iter().map(Into::into).collect(),
                    },
                )
            })
            .collect(),
        scope: task.scope.into_iter().map(Into::into).collect(),
        artifacts: task.artifacts.into_iter().map(Into::into).collect(),
        last_failure: task.last_failure.map(Into::into),
        guidance: task.guidance,
    }
}

impl From<store::PlanningBlocker> for rpc::PlanningBlocker {
    fn from(failed: store::PlanningBlocker) -> Self {
        let reason = match failed.reason {
            store::PlanningBlockReason::AttemptsExhausted => {
                rpc::PlanningBlockReason::AttemptsExhausted
            }
            store::PlanningBlockReason::ConsecutiveConflicts => {
                rpc::PlanningBlockReason::ConsecutiveConflicts
            }
        };
        Self {
            requirement_id: failed.requirement_id,
            version: failed.version,
            reason: reason.into(),
        }
    }
}

impl From<store::Grant> for rpc::Grant {
    fn from(grant: store::Grant) -> Self {
        let access = match grant.access {
            store::Access::Read => rpc::Access::Read,
            store::Access::Write => rpc::Access::Write,
        };
        Self {
            id: grant.id,
            access: access.into(),
            paths: grant.paths,
        }
    }
}

impl From<store::PinnedArtifact> for rpc::PinnedArtifact {
    fn from(pin: store::PinnedArtifact) -> Self {
        let kind = match pin.kind {
            store::ArtifactKind::File => rpc::ArtifactKind::File,
            store::ArtifactKind::Git => rpc::ArtifactKind::Git,
        };
        Self {
            id: pin.id,
            kind: kind.into(),
            base_revision: pin.base_revision,
            uri: pin.uri,
        }
    }
}

impl From<store::Attachment> for rpc::Attachment {
    fn from(file: store::Attachment) -> Self {
        Self {
            attachment_id: file.attachment_id,
            name: file.name,
            size_bytes: file.size_bytes,
            sha256: file.sha256,
        }
    }
}

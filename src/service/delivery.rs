use tokio_util::sync::CancellationToken;

use super::*;
use store::{DeliveryPreflight, Rejection};

impl Master {
    pub async fn deliver_task(
        &self,
        request: Request<rpc::DeliverTaskRequest>,
    ) -> Result<Response<rpc::DeliverTaskResponse>, Status> {
        let (auth, mut body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        let binding = store::Binding {
            task_id: body.task_id.clone(),
            lease_id: body.lease_id.clone(),
        };
        let saved = match outcome(&mut body) {
            Err(reason) => {
                let digest = rejected_digest(body).await?;
                auth.execute(move |s, c| s.reject_delivery(c, &binding, digest, reason))
                    .await?
            }
            Ok(result) => {
                let extras = store::DeliveryExtras {
                    snapshot_id: body.snapshot_id,
                    attachment_ids: body.attachment_ids,
                    artifacts: body.artifacts.into_iter().map(Into::into).collect(),
                };
                match auth
                    .execute(move |s, c| s.begin_delivery(c, binding, result, extras))
                    .await?
                {
                    DeliveryPreflight::Complete(saved) => saved,
                    DeliveryPreflight::Verify(job) => {
                        // Keep the permit in the blocking job so a disconnected
                        // request never frees capacity while I/O is still active.
                        let slot = self
                            .verification
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| Status::unavailable("artifact verification busy"))?;
                        let cancel = CancellationToken::new();
                        let _guard = cancel.clone().drop_guard();
                        let checked = tokio::task::spawn_blocking(move || {
                            let _slot = slot;
                            job.verify(&cancel)
                        })
                        .await
                        .map_err(|_| Status::unavailable("artifact verification interrupted"))?;
                        auth.execute(move |s, c| s.commit_delivery(c, checked))
                            .await?
                    }
                }
            }
        };
        Ok(Response::new(rpc::DeliverTaskResponse {
            delivery_id: saved.delivery_id,
            status: rpc::TaskState::from(saved.status).into(),
            integrated_revision: saved.integrated_revision,
            replacements: saved.replacements,
        }))
    }
}

// Do not move any fields until all fallible conversions have succeeded.
// On rejection we fingerprint the entire wire model, including presence.
fn outcome(body: &mut rpc::DeliverTaskRequest) -> Result<store::Outcome, Rejection> {
    let has_success =
        body.outputs.is_some() || !body.attachment_ids.is_empty() || !body.artifacts.is_empty();
    let has_failure = body.reason.is_some() || body.help_request.is_some();
    match body.outcome() {
        rpc::Outcome::Success if !has_failure && body.tasks.is_empty() => {
            Ok(store::Outcome::Success {
                outputs: body.outputs.take().ok_or(Rejection::InvalidOutputs)?,
            })
        }
        rpc::Outcome::Failure if !has_success && body.tasks.is_empty() => {
            Ok(store::Outcome::Failure {
                reason: body.reason.take().ok_or(Rejection::InvalidFailure)?,
                help_request: body.help_request.take(),
            })
        }
        rpc::Outcome::Split if !has_failure && !has_success => {
            let scopes = body
                .tasks
                .iter()
                .map(|task| {
                    if task.payload.is_none() {
                        return Err(Rejection::InvalidPayload);
                    }
                    tasks::scope(&task.scope)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let tasks = std::mem::take(&mut body.tasks)
                .into_iter()
                .zip(scopes)
                .map(|(child, scope)| store::ProposedTask {
                    id: child.id,
                    task: store::NewTask {
                        depends_on: child.depends_on,
                        payload: child.payload.expect("checked presence"),
                        scope,
                    },
                })
                .collect();
            Ok(store::Outcome::Split { tasks })
        }
        _ => Err(Rejection::InvalidDelivery),
    }
}

impl From<rpc::ArtifactChange> for store::ArtifactChange {
    fn from(item: rpc::ArtifactChange) -> Self {
        Self {
            id: item.id,
            base_revision: item.base_revision,
            result_revision: item.result_revision,
            uri: item.uri,
            paths: item.paths,
        }
    }
}

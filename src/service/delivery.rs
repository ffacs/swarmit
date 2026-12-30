use prost::Message;
use tokio_util::sync::CancellationToken;

use super::*;
use store::{DeliveryPreflight, Rejection};

impl Master {
    pub async fn deliver_task(
        &self,
        request: Request<rpc::DeliverTaskRequest>,
    ) -> Result<Response<rpc::DeliverTaskResponse>, Status> {
        self.deliver_with_capacity(request, Ok(self.response_limit))
            .await
    }

    pub(super) async fn deliver_with_capacity(
        &self,
        request: Request<rpc::DeliverTaskRequest>,
        capacity: Result<usize, Status>,
    ) -> Result<Response<rpc::DeliverTaskResponse>, Status> {
        let (auth, mut body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        if body.outcome() == rpc::Outcome::Split {
            // Reconnecting on a smaller channel cannot turn the transport
            // capability into a durable rejection of a valid split.
            self.require_capacity(capacity)?;
        }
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
                    diagnostics: body.diagnostics,
                };
                let limit = self.response_limit;
                match auth
                    .execute(move |s, c| match result {
                        store::Outcome::Split { tasks } => s
                            .deliver_split(c, &binding, tasks, &extras, |receipt| {
                                if split_bytes(receipt) > limit {
                                    return Err(Rejection::SplitTooLarge.into());
                                }
                                Ok(())
                            })
                            .map(DeliveryPreflight::Complete),
                        other => s.begin_delivery(c, binding, other, extras),
                    })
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
        let reply = rpc::DeliverTaskResponse::from(saved);
        if reply.encoded_len() > self.response_limit {
            // Only possible when replaying a previously accepted mapping
            // under a smaller configuration. The receipt is immutable.
            return Err(Status::resource_exhausted(format!(
                "recorded delivery requires a Master response limit of at least {} bytes",
                reply.encoded_len()
            )));
        }
        Ok(Response::new(reply))
    }
}

// Measure the replacements map (field 4) directly in the writer without
// cloning every local ID and permanent UUID. A split has no revision.
fn split_bytes(receipt: &store::Delivered) -> usize {
    use prost::encoding::{btree_map, string::encoded_len};
    let fixed = rpc::DeliverTaskResponse {
        delivery_id: receipt.delivery_id.clone(),
        status: rpc::TaskState::from(receipt.status).into(),
        ..Default::default()
    };
    fixed.encoded_len() + btree_map::encoded_len(encoded_len, encoded_len, 4, &receipt.replacements)
}

impl From<store::Delivered> for rpc::DeliverTaskResponse {
    fn from(saved: store::Delivered) -> Self {
        Self {
            delivery_id: saved.delivery_id,
            status: rpc::TaskState::from(saved.status).into(),
            integrated_revision: saved.integrated_revision,
            replacements: saved.replacements,
        }
    }
}

// Do not move any fields until all fallible conversions have succeeded.
// On rejection we fingerprint the entire wire model, including presence.
fn outcome(body: &mut rpc::DeliverTaskRequest) -> Result<store::Outcome, Rejection> {
    let has_success =
        body.outputs.is_some() || !body.attachment_ids.is_empty() || !body.artifacts.is_empty();
    let has_failure =
        body.reason.is_some() || body.help_request.is_some() || body.diagnostics.is_some();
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
                    name: child.name,
                    task: store::NewTask {
                        depends_on: child.depends_on,
                        payload: child.payload.expect("checked presence"),
                        scope,
                    },
                    options: store::TaskOptions {
                        timeout_ms: child.timeout_ms,
                        priority: child.priority.unwrap_or(0),
                        tags: child.tags,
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn split_size_matches_generated_wire_encoding_across_varint_lengths() {
        let receipt = store::Delivered {
            delivery_id: uuid::Uuid::new_v4().to_string(),
            status: crate::schedule::Status::Replaced,
            integrated_revision: None,
            replacements: [1, 90, 127, 128, 255, 16_384]
                .into_iter()
                .map(|n| ("名".repeat(n), uuid::Uuid::new_v4().to_string()))
                .collect(),
        };
        assert_eq!(
            split_bytes(&receipt),
            rpc::DeliverTaskResponse::from(receipt)
                .encode_to_vec()
                .len()
        );
    }
}

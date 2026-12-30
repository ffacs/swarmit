use std::collections::HashSet;

use prost::Message;

use super::*;
use crate::schedule::Status;
use store::{ArtifactChange, Assignment, Delivered, Outcome};

/// The request, project and authenticated transport travel together. If a
/// reply is lost, resend this value even if the lease has since ended.
#[must_use = "send this submission to complete the attempt"]
pub struct Submission {
    client: service::Client,
    body: rpc::DeliverTaskRequest,
}

impl std::fmt::Debug for Submission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Submission")
            .field("request_id", &self.request_id())
            .finish_non_exhaustive()
    }
}

impl Remote {
    /// The Slave supplies the snapshot and lease. A Worker can only propose
    /// an outcome, selected files and changes from this attempt's workspace.
    pub fn delivery(
        &self,
        request_id: &str,
        task: &Assignment,
        outcome: Outcome,
        attachment_ids: Vec<String>,
        artifacts: Vec<ArtifactChange>,
    ) -> Result<Submission> {
        self.delivery_with_diagnostics(request_id, task, outcome, attachment_ids, artifacts, None)
    }

    pub fn delivery_with_diagnostics(
        &self,
        request_id: &str,
        task: &Assignment,
        outcome: Outcome,
        attachment_ids: Vec<String>,
        artifacts: Vec<ArtifactChange>,
        diagnostics: Option<String>,
    ) -> Result<Submission> {
        const MAX_DIAGNOSTICS_BYTES: usize = 16 * 1024;
        if request_id.trim().is_empty() {
            return Err(Error::InvalidDelivery("missing request ID"));
        }
        if !matches!(outcome, Outcome::Success { .. })
            && (!attachment_ids.is_empty() || !artifacts.is_empty())
        {
            return Err(Error::InvalidDelivery(
                "only success can publish files or revisions",
            ));
        }
        let mut body = rpc::DeliverTaskRequest {
            project_id: self.project.clone(),
            request_id: request_id.into(),
            task_id: task.binding.task_id.clone(),
            lease_id: task.binding.lease_id.clone(),
            snapshot_id: Some(task.snapshot_id.clone()),
            attachment_ids,
            artifacts: artifacts.into_iter().map(Into::into).collect(),
            ..Default::default()
        };
        match outcome {
            Outcome::Success { outputs } => {
                body.outcome = rpc::Outcome::Success.into();
                body.outputs = Some(outputs);
            }
            Outcome::Failure {
                reason,
                help_request,
            } => {
                body.outcome = rpc::Outcome::Failure.into();
                body.reason = Some(reason);
                body.help_request = help_request;
                body.diagnostics = diagnostics.and_then(|d| {
                    let trimmed = d.trim();
                    if trimmed.is_empty() {
                        return None;
                    }
                    let mut end = trimmed.len().min(MAX_DIAGNOSTICS_BYTES);
                    while end > 0 && !trimmed.is_char_boundary(end) {
                        end -= 1;
                    }
                    Some(trimmed[..end].to_owned())
                });
            }
            Outcome::Split { tasks } => {
                body.outcome = rpc::Outcome::Split.into();
                body.tasks = tasks
                    .into_iter()
                    .map(|p| rpc::ProposedTask {
                        id: p.id,
                        name: p.name,
                        depends_on: p.task.depends_on,
                        payload: Some(p.task.payload),
                        scope: p.task.scope.into_iter().map(Into::into).collect(),
                        timeout_ms: p.options.timeout_ms,
                        priority: (p.options.priority != 0).then_some(p.options.priority),
                        tags: p.options.tags,
                    })
                    .collect();
            }
        }
        if body.encoded_len() > service::MAX_REQUEST_BYTES {
            return Err(Error::InvalidDelivery(
                "request exceeds the inline message limit",
            ));
        }
        Ok(Submission {
            client: self.client.clone(),
            body,
        })
    }
}

impl From<ArtifactChange> for rpc::ArtifactChange {
    fn from(change: ArtifactChange) -> Self {
        Self {
            id: change.id,
            base_revision: change.base_revision,
            result_revision: change.result_revision,
            uri: change.uri,
            paths: change.paths,
        }
    }
}

impl Submission {
    pub fn request_id(&self) -> &str {
        &self.body.request_id
    }

    pub async fn send(&self) -> Result<Delivered> {
        let reply = self
            .client
            .unary(&self.body, |mut stub, req| async move {
                stub.deliver_task(req).await
            })
            .await?;
        receipt(&self.body, reply.body)
    }

    pub(super) async fn send_once(&self) -> Result<Delivered> {
        let reply = self
            .client
            .unary_once(&self.body, None, |mut stub, req| async move {
                stub.deliver_task(req).await
            })
            .await?;
        receipt(&self.body, reply.body)
    }
}

fn receipt(
    request: &rpc::DeliverTaskRequest,
    reply: rpc::DeliverTaskResponse,
) -> Result<Delivered> {
    use rpc::{Outcome as Kind, TaskState as State};
    let invalid = || Error::InvalidReply("delivery receipt");
    if reply.delivery_id.trim().is_empty() {
        return Err(invalid());
    }
    let outcome = request.outcome();
    // A conflicting write is an accepted failure. The attempt ended even
    // though the proposed outputs and revisions were never published.
    let can_fail =
        outcome == Kind::Failure || (outcome == Kind::Success && !request.artifacts.is_empty());
    let status = match reply.status() {
        State::Done if outcome == Kind::Success => Status::Done,
        State::Pending if can_fail && request.help_request.is_none() => Status::Pending,
        State::Failed if can_fail => Status::Failed,
        State::Replaced if outcome == Kind::Split => Status::Replaced,
        _ => return Err(invalid()),
    };
    match (&reply.integrated_revision, status) {
        (Some(revision), Status::Done) if !revision.trim().is_empty() => (),
        (Some(_), _) | (None, Status::Done) => return Err(invalid()),
        _ => (),
    }
    if status == Status::Replaced {
        let mut ids = HashSet::new();
        if request.tasks.is_empty() || reply.replacements.len() != request.tasks.len() {
            return Err(invalid());
        }
        for child in &request.tasks {
            let id = reply.replacements.get(&child.id).ok_or_else(invalid)?;
            if id.trim().is_empty() || *id == request.task_id || !ids.insert(id) {
                return Err(invalid());
            }
        }
    } else if !reply.replacements.is_empty() {
        return Err(invalid());
    }
    Ok(Delivered {
        delivery_id: reply.delivery_id,
        status,
        integrated_revision: reply.integrated_revision,
        replacements: reply.replacements,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rpc::{DeliverTaskRequest as Request, DeliverTaskResponse as Reply, TaskState as State};

    #[test]
    fn partial_or_ambiguous_receipts_are_never_successes() {
        let mut req = Request {
            task_id: "parent".into(),
            outcome: rpc::Outcome::Split.into(),
            tasks: ["a", "b"]
                .map(|id| rpc::ProposedTask {
                    id: id.into(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        };
        let mut reply = Reply {
            delivery_id: "receipt".into(),
            status: State::Replaced.into(),
            replacements: [("a".into(), "left".into())].into(),
            ..Default::default()
        };
        for bad in [None, Some("left"), Some("parent"), Some(" ")] {
            if let Some(id) = bad {
                reply.replacements.insert("b".into(), id.into());
            }
            assert!(receipt(&req, reply.clone()).is_err());
        }
        reply.replacements.insert("b".into(), "right".into());
        assert!(receipt(&req, reply.clone()).is_ok());
        reply.status = State::Done.into();
        assert!(receipt(&req, reply.clone()).is_err());
        req.outcome = rpc::Outcome::Success.into();
        req.tasks.clear();
        reply.replacements.clear();
        assert!(receipt(&req, reply.clone()).is_err());
        reply.integrated_revision = Some("s1".into());
        assert!(receipt(&req, reply.clone()).is_ok());
        reply.status = State::Failed.into();
        assert!(receipt(&req, reply.clone()).is_err());
        req.artifacts.push(rpc::ArtifactChange::default());
        reply.integrated_revision = None;
        assert_eq!(receipt(&req, reply).unwrap().status, Status::Failed);
    }
}

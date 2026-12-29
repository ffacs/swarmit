//! A delivery can span two visits to the writer. Only the second may publish.
//! Keep the input opaque so verification cannot be reused for another result.
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::*;
use crate::artifact::{Error as ArtifactError, Shared};

pub enum DeliveryPreflight {
    Complete(Delivered),
    Verify(Box<RevisionCheck>),
}

pub struct RevisionCheck {
    shared: Arc<Shared>,
    project: String,
    holder: String,
    request: String,
    binding: Binding,
    outcome: Outcome,
    extras: DeliveryExtras,
    pins: Vec<PinnedArtifact>,
    scope: Vec<Grant>,
}

pub struct CheckedDelivery {
    job: Box<RevisionCheck>,
    result: Result<()>,
}

impl RevisionCheck {
    /// Blocking I/O outside the writer. Even a failure goes back to the
    /// writer, where a concurrent receipt or a lost lease takes precedence.
    pub fn verify(self: Box<Self>, cancel: &CancellationToken) -> CheckedDelivery {
        let result = self
            .extras
            .artifacts
            .iter()
            .zip(&self.pins)
            .try_for_each(|(change, pin)| {
                self.shared
                    .verify_change(&self.project, pin, &self.scope, change, cancel)
                    .map_err(|err| match err {
                        ArtifactError::InvalidScope => Rejection::InvalidScope.into(),
                        ArtifactError::InvalidRevision
                        | ArtifactError::InvalidFile
                        | ArtifactError::InvalidTree
                        | ArtifactError::MissingRevision => Rejection::InvalidRevision.into(),
                        other => Error::Artifact(other),
                    })
            });
        CheckedDelivery { job: self, result }
    }
}

impl Store {
    pub fn enable_shared(&mut self, shared: Shared) -> Result<()> {
        if self.shared.is_some() {
            return Err(Error::SharedUnavailable);
        }
        self.shared = Some(Arc::new(shared));
        Ok(())
    }

    pub(in crate::store) fn has_delivery_receipt(&self, call: Call<'_>) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM receipts WHERE project_id=?1 AND caller_id=?2
             AND method='DeliverTask' AND request_id=?3)",
            [call.project, call.caller, call.request_id],
            |r| r.get(0),
        )?)
    }

    pub fn begin_delivery(
        &mut self,
        call: Call<'_>,
        binding: Binding,
        outcome: Outcome,
        extras: DeliveryExtras,
    ) -> Result<DeliveryPreflight> {
        call.authorize(Role::Slave)?;
        let outputs = match &outcome {
            Outcome::Success { outputs } if !extras.artifacts.is_empty() => outputs,
            _ => {
                return self
                    .deliver_with(call, &binding, &outcome, &extras)
                    .map(DeliveryPreflight::Complete);
            }
        };
        if self.has_delivery_receipt(call)? {
            return self
                .deliver_checked(
                    call,
                    &binding,
                    &outcome,
                    &extras,
                    Err(Error::SharedUnavailable),
                )
                .map(DeliveryPreflight::Complete);
        }

        let prepared = (|| {
            self.check_transfer(call, &binding)?;
            let pins = assigned(&self.db, call.project, &binding, &outcome, &extras)?;
            if !crate::json::valid(outputs) {
                return Err(Rejection::InvalidOutputs.into());
            }
            attachments::check_selection(&self.db, call, &binding, &extras.attachment_ids)?;
            let (scope, matched) =
                integration::validate_changes(&self.db, call.project, &binding, &pins, &extras)?;
            let shared = self.shared.clone().ok_or(Error::SharedUnavailable)?;
            Ok((shared, scope, matched.into_iter().cloned().collect()))
        })();
        match prepared {
            Ok((shared, scope, pins)) => Ok(DeliveryPreflight::Verify(Box::new(RevisionCheck {
                shared,
                project: call.project.into(),
                holder: call.caller.into(),
                request: call.request_id.into(),
                binding,
                outcome,
                extras,
                pins,
                scope,
            }))),
            // Record deterministic rejections using the normal fingerprint and
            // the same validation order as the final delivery transaction.
            Err(error) => self
                .deliver_checked(call, &binding, &outcome, &extras, Err(error))
                .map(DeliveryPreflight::Complete),
        }
    }

    pub fn commit_delivery(
        &mut self,
        call: Call<'_>,
        checked: CheckedDelivery,
    ) -> Result<Delivered> {
        call.authorize(Role::Slave)?;
        let CheckedDelivery { job, result } = checked;
        if job.project != call.project
            || job.holder != call.caller
            || job.request != call.request_id
            || !self
                .shared
                .as_ref()
                .is_some_and(|root| Arc::ptr_eq(root, &job.shared))
        {
            return Err(Error::Forbidden);
        }
        self.deliver_checked(call, &job.binding, &job.outcome, &job.extras, result)
    }
}

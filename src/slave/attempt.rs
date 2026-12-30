//! One lease, one Worker invocation and one committed outcome.
use std::{sync::Arc, time::Duration};

use tokio::time::{self, Instant};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{transfer::active, *};
use crate::{
    agent::{Agent, AgentError},
    process::ProcessError,
    store::{Assignment, Delivered, Outcome},
};
use std::borrow::Cow;

impl<A: Agent> Runner<A> {
    /// Keep renewing from checkout through delivery. An unconfirmed
    /// delivery must never trigger a different result under the same lease.
    pub async fn run_attempt(
        &self,
        lease: Lease,
        shutdown: &CancellationToken,
    ) -> Result<Delivered> {
        self.finish_attempt(lease, None, shutdown).await
    }

    pub(super) async fn finish_attempt(
        &self,
        lease: Lease,
        prior_rejection: Option<String>,
        shutdown: &CancellationToken,
    ) -> Result<Delivered> {
        let progress_temp = if prior_rejection.is_none() {
            tempfile::Builder::new()
                .prefix("progress-")
                .tempfile_in(&self.scratch)
                .ok()
        } else {
            None
        };
        let progress_path = progress_temp.as_ref().map(|f| f.path().to_path_buf());
        let heartbeat =
            self.remote
                .heartbeat_with_progress(&lease, progress_path.clone(), shutdown)?;
        let signal = heartbeat.cancellation();
        let span = tracing::info_span!(
            "attempt",
            project_id = self.remote.project(),
            task_id = %lease.task.binding.task_id,
            lease_id = %lease.task.binding.lease_id,
        );
        let result = async {
            match prior_rejection {
                Some(code) => {
                    self.report(&lease.task, rejected(&code), None, &signal, shutdown)
                        .await
                }
                None => {
                    self.complete(Arc::new(lease.task), progress_path, &signal, shutdown)
                        .await
                }
            }
        }
        .instrument(span)
        .await;
        let renewal = heartbeat.finish().await;
        drop(progress_temp);
        // Only cancellation needs a cause from the heartbeat. A renewal
        // can observe LEASE_LOST after a commit even if every reply to the
        // delivery is lost. Only delivery itself can settle that question.
        if matches!(result, Err(Error::Cancelled)) {
            renewal?;
        }
        result
    }

    async fn complete(
        &self,
        task: Arc<Assignment>,
        progress_file: Option<std::path::PathBuf>,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<Delivered> {
        let (reason, diagnostics, refusal) = match self
            .execute_with_progress(task.clone(), progress_file, cancel)
            .await
        {
            Ok(submission) => match publish(submission, cancel, shutdown).await {
                Err(Error::Rpc(status)) => match correctable(&status) {
                    Some(code) => (
                        rejected_with_detail(&code, status.message()),
                        None,
                        Some(status),
                    ),
                    None => return Err(status.into()),
                },
                other => return other,
            },
            Err(Error::Agent(AgentError::ProcessWithDiagnostics {
                source,
                diagnostics,
            })) => (
                local_failure(Error::Agent(AgentError::Process(source)))?.into_owned(),
                Some(diagnostics),
                None,
            ),
            Err(e) => (local_failure(e)?.into_owned(), None, None),
        };
        let reported = self
            .report(&task, reason, diagnostics, cancel, shutdown)
            .await;
        // The final lookup can recover a rejection *after* renewal has
        // stopped. If the correction never went out, keep the refusal so
        // the cycle can check for the same live binding. A sent report
        // would instead carry its own receipt or Unconfirmed request.
        match (reported, refusal) {
            (Err(Error::Cancelled), Some(status)) if !shutdown.is_cancelled() => Err(status.into()),
            (result, _) => result,
        }
    }

    async fn report(
        &self,
        task: &Assignment,
        reason: String,
        diagnostics: Option<String>,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<Delivered> {
        active(cancel)?;
        tracing::warn!(%reason, "reporting attempt failure");
        // No delivery was sent, or its rejection has a durable receipt.
        // Report once with a new ID and never invent a request for help.
        let failure = self.remote.delivery_with_diagnostics(
            &uuid::Uuid::new_v4().to_string(),
            task,
            Outcome::Failure {
                reason,
                help_request: None,
            },
            vec![],
            vec![],
            diagnostics,
        )?;
        publish(failure, cancel, shutdown).await
    }
}

// Don't store process output, local paths or arbitrary remote messages.
// Preserve static contract locations (field names, JSON line/col, static reasons)
// so a Worker can self-correct on retry without leaking private data.
fn local_failure(error: Error) -> Result<Cow<'static, str>> {
    if error.lost_authority() || matches!(&error, Error::Rpc(s) if service::retryable(s)) {
        return Err(error);
    }
    Ok(match error {
        Error::Agent(AgentError::Process(ProcessError::Timeout))
        | Error::Agent(AgentError::ProcessWithDiagnostics {
            source: ProcessError::Timeout,
            ..
        }) => Cow::Borrowed("Worker timed out"),
        Error::Agent(AgentError::Process(ProcessError::TooLarge))
        | Error::Agent(AgentError::ProcessWithDiagnostics {
            source: ProcessError::TooLarge,
            ..
        }) => Cow::Borrowed("Worker output exceeded the configured limit"),
        Error::Agent(AgentError::Process(_))
        | Error::Agent(AgentError::ProcessWithDiagnostics { .. }) => {
            Cow::Borrowed("Worker process failed")
        }
        Error::Agent(AgentError::Json { part, line, column }) => Cow::Owned(format!(
            "Invalid Worker JSON in {part} at line {line}, column {column}"
        )),
        Error::Agent(AgentError::Object) => {
            Cow::Borrowed("Invalid Worker response: expected one JSON object")
        }
        Error::Agent(AgentError::Missing(field)) => Cow::Owned(format!(
            "Invalid Worker response: missing required field '{field}'"
        )),
        Error::Agent(AgentError::Unexpected) => {
            Cow::Borrowed("Invalid Worker response: unexpected or duplicate field")
        }
        Error::Agent(AgentError::Array) => {
            Cow::Borrowed("Invalid Worker response: expected JSON array of objects")
        }
        Error::Agent(AgentError::Outcome) => {
            Cow::Borrowed("Invalid Worker response: outcome must be SUCCESS, FAILURE, or SPLIT")
        }
        Error::Agent(AgentError::InvalidFailure) => Cow::Borrowed(
            "Invalid Worker response: failure reason and any help_request must be nonblank",
        ),
        Error::Agent(AgentError::MissingInput) => {
            Cow::Borrowed("Attempt input missing from local workspace")
        }
        Error::Agent(AgentError::Stopped) => {
            Cow::Borrowed("Worker protocol task stopped unexpectedly")
        }
        Error::InvalidDelivery(detail) => Cow::Owned(format!("Invalid Worker result: {detail}")),
        Error::InvalidOutput => Cow::Borrowed(
            "Invalid Worker output path or file (must be an existing regular relative file inside workspace)",
        ),
        Error::WorkspaceChanged | Error::Io(_) => Cow::Borrowed("Attempt workspace unavailable"),
        Error::CorruptInput => Cow::Borrowed("Attachment verification failed"),
        Error::Artifact(_) | Error::MissingShared => Cow::Borrowed(
            "Shared artifact preparation or staging failed (check artifact paths and write scope)",
        ),
        Error::Rpc(_) => Cow::Borrowed("Attachment transfer failed"),
        Error::InvalidReply(_)
        | Error::Stopped
        | Error::LeaseLost
        | Error::Cancelled
        | Error::MissingProject
        | Error::Unconfirmed { .. } => {
            return Err(error);
        }
    })
}

fn rejected(code: &str) -> String {
    format!("Master rejected Worker result ({code})")
}

fn rejected_with_detail(code: &str, message: &str) -> String {
    let trimmed = message.trim();
    if trimmed.is_empty() || trimmed == code {
        rejected(code)
    } else {
        format!("Master rejected Worker result ({code}): {trimmed}")
    }
}

pub(super) fn correctable(status: &tonic::Status) -> Option<String> {
    let code = service::rejection(status)?.code;
    match code.as_str() {
        "INVALID_PAYLOAD"
        | "INVALID_OUTPUTS"
        | "INVALID_FAILURE"
        | "INVALID_DELIVERY"
        | "INVALID_SCOPE"
        | "INVALID_ARTIFACT"
        | "INVALID_REVISION"
        | "INVALID_ATTACHMENT"
        | "UNAVAILABLE_ATTACHMENT"
        | "SPLIT_TOO_LARGE"
        | "EMPTY_SPLIT"
        | "INVALID_LOCAL_ID"
        | "CYCLE"
        | "MISSING_PREREQUISITE"
        | "DUPLICATE_PREREQUISITE" => Some(code),
        _ => None,
    }
}

async fn publish(
    submission: Submission,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
) -> Result<Delivered> {
    active(cancel)?;
    match exchange(
        submission.request_id(),
        cancel,
        shutdown,
        || submission.send_once(),
        || submission.send(),
    )
    .await
    {
        Err(error) => Err(submission.unconfirmed(error)),
        success => success,
    }
}

impl Submission {
    pub(super) fn unconfirmed(self, error: Error) -> Error {
        let uncertain = match &error {
            // Revocation prevents reading a previous receipt. It
            // cannot prove that the original delivery did not commit.
            Error::Rpc(status) => service::rejection(status).is_none(),
            Error::InvalidReply(_) | Error::Cancelled => true,
            _ => false,
        };
        if !uncertain {
            return error;
        }
        Error::Unconfirmed {
            submission: Box::new(self),
            cause: Box::new(error),
        }
    }
}

async fn exchange<F: Future<Output = Result<Delivered>>, G: Future<Output = Result<Delivered>>>(
    request_id: &str,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
    mut send: impl FnMut() -> F,
    final_lookup: impl FnOnce() -> G,
) -> Result<Delivered> {
    // Retry only this immutable request during a disconnect. Bound the
    // window even if a broken Master still accepts every renewal.
    let until = Instant::now() + Duration::from_secs(180);
    let retry = async {
        let mut delay = Duration::from_secs(1);
        loop {
            match send().await {
                Err(Error::Rpc(status)) if service::retryable(&status) => {
                    tracing::warn!(request_id, code=?status.code(), "delivery unconfirmed, replaying");
                    time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
                other => return other,
            }
        }
    };
    let interrupted = || Error::Rpc(tonic::Status::deadline_exceeded("delivery unconfirmed"));
    let result = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return Err(Error::Cancelled),
        result = retry => result,
        _ = cancel.cancelled() => Err(Error::Cancelled),
        _ = time::sleep_until(until) => return Err(interrupted()),
    };
    if !matches!(result, Err(Error::Cancelled)) {
        return result;
    }
    // Renewal might have seen a committed request whose reply was lost.
    // Make a final bounded lookup with the original ID. Never start a new
    // proposal after losing the lease.
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => Err(Error::Cancelled),
        result = time::timeout(Duration::from_secs(5), final_lookup()) =>
            result.map_err(|_| interrupted())?,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{access::AccessError, store::Rejection};

    #[tokio::test(start_paused = true)]
    async fn a_renewing_lease_allows_replay_but_does_not_disable_the_delivery_timeout() {
        for recovers in [true, false] {
            let cancel = CancellationToken::new();
            let start = Instant::now();
            let mut sent = Vec::new();
            let result = exchange(
                "delivery",
                &cancel,
                &cancel,
                || {
                    sent.push(start.elapsed().as_secs());
                    std::future::ready(if recovers && sent.len() == 4 {
                        Ok(Delivered {
                            delivery_id: "accepted".into(),
                            status: crate::schedule::Status::Done,
                            integrated_revision: Some("S0".into()),
                            replacements: Default::default(),
                        })
                    } else {
                        Err(tonic::Status::unavailable("offline").into())
                    })
                },
                || std::future::ready(Err(tonic::Status::unavailable("offline").into())),
            )
            .await;
            assert_eq!(sent[..4], [0, 1, 3, 7]);
            if recovers {
                assert_eq!(result.unwrap().delivery_id, "accepted");
                assert_eq!(sent.len(), 4);
            } else {
                assert_eq!(start.elapsed(), Duration::from_secs(180));
                assert!(
                    matches!(result, Err(Error::Rpc(s)) if s.code()==tonic::Code::DeadlineExceeded)
                );
            }
        }
    }

    #[test]
    fn only_a_known_rejection_allows_correcting_a_sent_result() {
        for status in [
            tonic::Status::unavailable("CYCLE"),
            tonic::Status::invalid_argument("INVALID_DELIVERY"),
            tonic::Status::permission_denied("denied"),
            AccessError::Rejected(Rejection::RequestConflict).into(),
            AccessError::Rejected(Rejection::LeaseLost).into(),
            AccessError::Rejected(Rejection::WrongSnapshot).into(),
        ] {
            assert_eq!(correctable(&status), None);
        }
        let status = AccessError::Rejected(Rejection::InvalidLocalId("private".into())).into();
        assert_eq!(correctable(&status).as_deref(), Some("INVALID_LOCAL_ID"));
    }

    #[test]
    fn failure_reasons_omit_private_details_and_suppress_denials() {
        let reason = local_failure(Error::Io(std::io::Error::other("private"))).unwrap();
        assert!(!reason.contains("private"));
        let reason = local_failure(tonic::Status::invalid_argument("private").into()).unwrap();
        assert!(!reason.contains("private"));
        for e in [
            Error::LeaseLost,
            Error::InvalidReply("malformed reply"),
            Error::Stopped,
            tonic::Status::unavailable("offline").into(),
            Error::Cancelled,
            tonic::Status::permission_denied("private").into(),
        ] {
            assert!(local_failure(e).is_err());
        }
        assert!(
            local_failure(Error::Agent(AgentError::Missing("outputs")))
                .unwrap()
                .contains("'outputs'")
        );
        assert!(
            local_failure(Error::InvalidDelivery("read-only artifact"))
                .unwrap()
                .contains("read-only artifact")
        );
        assert!(
            rejected_with_detail("INVALID_SCOPE", "invalid artifact scope")
                .contains("INVALID_SCOPE")
        );
    }
}

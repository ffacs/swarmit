use std::time::Duration;
use tokio::time::Instant;

use super::*;
use rpc::{claim_task_response::Result as Poll, wait_for_task_response::Result as Event};
use store::Claim;

#[derive(Debug, PartialEq, Eq)]
pub struct Lease {
    pub task: store::Assignment,
    pub deadline: Instant,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Renewal {
    pub expires_at: i64,
    pub deadline: Instant,
}

// On a replay observed_at is fresh, expires_at may be unchanged. Charge
// the entire round trip to the remaining lifetime, including decoding.
fn deadline(sent: Instant, observed: i64, expires: i64) -> Result<Instant> {
    let ms = expires
        .checked_sub(observed)
        .ok_or(Error::InvalidReply("lease interval"))?;
    // The Master truncates its observation to whole milliseconds. A
    // reported last millisecond may already be almost entirely spent.
    if ms <= 1 {
        return Err(Error::LeaseLost);
    }
    sent.checked_add(Duration::from_millis(ms as u64 - 1))
        .ok_or(Error::InvalidReply("lease duration"))
}

impl Remote {
    fn identify<T>(&self, mut request: tonic::Request<T>) -> tonic::Request<T> {
        request.metadata_mut().insert(
            service::INSTANCE_ID,
            self.instance.to_string().parse().expect("UUID is ASCII"),
        );
        request
    }

    /// The stream can outlive a lease by any amount. Only the short
    /// exchange fetching the committed assignment counts toward its TTL.
    pub(super) async fn wait_for_task(&self, request_id: &str) -> Result<Option<Lease>> {
        let request = rpc::WaitForTaskRequest {
            project_id: self.project.clone(),
            request_id: request_id.into(),
            capabilities: self.capabilities.clone(),
        };
        let mut stream = self
            .client
            .stream()
            .wait_for_task(self.identify(tonic::Request::new(request)))
            .await?
            .into_inner();
        let project_id = self.project();
        while let Some(event) = stream.message().await? {
            match event.result {
                Some(Event::Assigned(dispatch)) => {
                    let Claim::Assigned(lease) = self.claim(request_id).await? else {
                        return Err(Error::InvalidReply("missing dispatched lease"));
                    };
                    let binding = &lease.task.binding;
                    if binding.task_id != dispatch.task_id || binding.lease_id != dispatch.lease_id
                    {
                        return Err(Error::InvalidReply("mismatched dispatched lease"));
                    }
                    return Ok(Some(*lease));
                }
                Some(Event::Complete(_)) => tracing::info!(project_id, "project complete"),
                Some(Event::Blocked(blocked)) => {
                    tracing::warn!(project_id, tasks = ?blocked.blockers, truncated = blocked.truncated, "project blocked");
                }
                Some(Event::Wait(_)) => (),
                None => return Err(Error::InvalidReply("missing dispatch event")),
            }
        }
        // A failed preparation consumes this ID without issuing a lease.
        Ok(None)
    }

    /// Keep the same ID while recovering a lost reply. WAIT, BLOCKED and
    /// COMPLETE are receipts too. A new poll needs a fresh ID.
    pub async fn claim(&self, request_id: &str) -> Result<Claim<Box<Lease>>> {
        let request = rpc::ClaimTaskRequest {
            project_id: self.project.clone(),
            request_id: request_id.into(),
            capabilities: self.capabilities.clone(),
        };
        let reply = self
            .client
            .unary(&request, |mut stub, req| async move {
                stub.claim_task(self.identify(req)).await
            })
            .await?;
        match reply.body.result {
            Some(Poll::Assigned(wire)) => {
                let end = deadline(reply.sent_at, wire.observed_at, wire.expires_at)?;
                if end <= Instant::now() {
                    return Err(Error::LeaseLost);
                }
                // Large inline values must not monopolize the async executor.
                let project = self.project.clone();
                let task = tokio::task::spawn_blocking(move || assignment::decode(&project, *wire))
                    .await
                    .map_err(|_| Error::Stopped)??;
                if end <= Instant::now() {
                    return Err(Error::LeaseLost);
                }
                Ok(Claim::Assigned(Box::new(Lease {
                    task,
                    deadline: end,
                })))
            }
            Some(Poll::Wait(wait)) if wait.retry_after_ms != 0 => Ok(Claim::Wait {
                retry_after_ms: wait.retry_after_ms,
            }),
            Some(Poll::Blocked(blocked)) if blocked.retry_after_ms != 0 => Ok(Claim::Blocked {
                blockers: blocked
                    .blockers
                    .into_iter()
                    .map(|b| store::Blocker {
                        task_id: b.task_id,
                        reason: b.reason,
                    })
                    .collect(),
                retry_after_ms: blocked.retry_after_ms,
            }),
            Some(Poll::Complete(_)) => Ok(Claim::Complete),
            _ => Err(Error::InvalidReply("claim result or polling delay")),
        }
    }

    /// One heartbeat transmission. The monitor owns the backoff so a
    /// short remaining lifetime still leaves room for reconnection.
    pub async fn renew(
        &self,
        request_id: &str,
        binding: &store::Binding,
        until: Instant,
    ) -> Result<Renewal> {
        self.renew_with_progress(request_id, binding, None, until)
            .await
    }

    pub async fn renew_with_progress(
        &self,
        request_id: &str,
        binding: &store::Binding,
        progress: Option<&store::Progress>,
        until: Instant,
    ) -> Result<Renewal> {
        if Instant::now() >= until {
            return Err(Error::LeaseLost);
        }
        let request = rpc::RenewLeaseRequest {
            project_id: self.project.clone(),
            request_id: request_id.into(),
            task_id: binding.task_id.clone(),
            lease_id: binding.lease_id.clone(),
            progress_message: progress.and_then(|p| p.message.clone()),
            progress_percent: progress.and_then(|p| p.percent),
        };
        let result = self
            .client
            .unary_once(&request, Some(until), |mut stub, req| async move {
                stub.renew_lease(req).await
            })
            .await;
        renewal(binding, until, result)
    }
}

fn renewal(
    binding: &store::Binding,
    until: Instant,
    result: std::result::Result<service::Reply<rpc::RenewLeaseResponse>, tonic::Status>,
) -> Result<Renewal> {
    // A reply ready at the deadline can win the timeout poll. A
    // confirmed extension has its own fresh observation and deadline.
    let reply = match result {
        Err(status) if service::retryable(&status) && Instant::now() >= until => {
            return Err(Error::LeaseLost);
        }
        result => result?,
    };
    if reply.body.lease_id != binding.lease_id {
        return Err(Error::InvalidReply("renewed lease ID"));
    }
    let expires_at = reply.body.expires_at;
    let end = deadline(reply.sent_at, reply.body.observed_at, expires_at)?;
    if Instant::now() >= end {
        return Err(Error::LeaseLost);
    }
    Ok(Renewal {
        expires_at,
        deadline: end,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_the_advertised_remaining_lifetime_counts() {
        let sent = Instant::now();
        for observed in [0, 1_900_000_000_000] {
            assert_eq!(
                deadline(sent, observed, observed + 123).unwrap(),
                sent + Duration::from_millis(122)
            );
            assert!(matches!(
                deadline(sent, observed, observed + 1),
                Err(Error::LeaseLost)
            ));
        }
        for (observed, expires) in [(100, 100), (100, 99)] {
            assert!(matches!(
                deadline(sent, observed, expires),
                Err(Error::LeaseLost)
            ));
        }
        assert!(matches!(
            deadline(sent, i64::MIN, i64::MAX),
            Err(Error::InvalidReply(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_confirmed_extension_at_the_old_deadline_uses_the_new_observation() {
        let binding = store::Binding {
            task_id: "t".into(),
            lease_id: "l".into(),
        };
        let old = Instant::now();
        let response = |id: &str, expires_at| {
            Ok(service::Reply {
                sent_at: old - Duration::from_millis(100),
                body: rpc::RenewLeaseResponse {
                    lease_id: id.into(),
                    observed_at: 900,
                    expires_at,
                },
            })
        };
        let fresh = renewal(&binding, old, response("l", 2000)).unwrap();
        assert_eq!(fresh.deadline, old + Duration::from_millis(999));
        assert!(matches!(
            renewal(&binding, old, response("l", 1000)),
            Err(Error::LeaseLost)
        ));
        assert!(matches!(
            renewal(&binding, old, response("other", 2000)),
            Err(Error::InvalidReply(_))
        ));
        assert!(matches!(
            renewal(
                &binding,
                old,
                Err(tonic::Status::deadline_exceeded("timeout"))
            ),
            Err(Error::LeaseLost)
        ));
    }
}

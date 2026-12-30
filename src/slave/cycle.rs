//! Wait for the Master to dispatch one task at a time until shutdown.
use std::time::Duration;

use tokio::time::{self, Instant};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{agent::Agent, store::Delivered};

impl<A: Agent> Runner<A> {
    /// Cancellation interrupts idle waits and requests a
    /// clean Worker shutdown. An unresolved delivery retains its request.
    pub async fn run(mut self, shutdown: &CancellationToken) -> Result<()> {
        // Independent runners can be built from clones of the same Remote.
        // Keep this ID through every reconnect and recovery in this loop.
        self.remote.instance = uuid::Uuid::new_v4();
        let project_id = self.remote.project();
        let mut stopped = None;
        let mut rejected = None;
        let mut empty_delay = Duration::ZERO;
        loop {
            let id = uuid::Uuid::new_v4().to_string();
            let lease = match reconnect(shutdown, &id, || self.remote.wait_for_task(&id)).await {
                // A replayed claim or a reply at the deadline cannot be
                // used. Never spin on a nearly expired assignment.
                Err(Error::LeaseLost) => {
                    pause(shutdown, Duration::from_millis(250)).await?;
                    continue;
                }
                Ok(Some(lease)) => {
                    empty_delay = Duration::ZERO;
                    lease
                }
                Ok(None) => {
                    empty_delay = if empty_delay.is_zero() {
                        Duration::from_millis(100)
                    } else {
                        (empty_delay * 2).min(Duration::from_secs(1))
                    };
                    pause(shutdown, transfer::jitter(empty_delay)).await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let binding = lease.task.binding.clone();
            if stopped.as_ref() == Some(&binding) {
                // A renewal may have committed before disconnection. The
                // Master may return that lease until it expires. Don't run
                // another process in a stopped attempt or extend its life.
                let remaining = lease.deadline.saturating_duration_since(Instant::now());
                pause(shutdown, remaining.max(Duration::from_millis(50))).await?;
                continue;
            }
            let task_id = binding.task_id.as_str();
            let lease_id = binding.lease_id.as_str();
            let correction = match rejected.take() {
                Some((old, code)) if old == binding => Some(code),
                _ => None,
            };
            let running = correction.is_none();
            tracing::info!(
                project_id,
                task_id,
                lease_id,
                running,
                "handling assignment"
            );
            // Do not race this await against shutdown: the process must
            // stop and its workspace must be closed before returning.
            let result = self.finish_attempt(lease, correction, shutdown).await;
            let confirmed = confirm(result, shutdown).await;
            if running
                && let Err(Error::Rpc(status)) = &confirmed
                && let Some(code) = attempt::correctable(status)
            {
                // The delayed receipt is a definitive rejection. Reclaim
                // first: report it only if the same lease is still live,
                // with renewal restarted and without rerunning the Worker.
                rejected = Some((binding, code));
                continue;
            }
            match confirmed {
                Ok(receipt) => {
                    stopped = None;
                    tracing::info!(project_id, task_id, lease_id, delivery_id=%receipt.delivery_id, status=?receipt.status, "delivery confirmed");
                }
                Err(Error::LeaseLost) => {
                    tracing::warn!(project_id, task_id, lease_id, "lease lost");
                    stopped = Some(binding);
                }
                // An interrupted transfer can outlast its retry window.
                // No delivery was sent and the heartbeat has stopped.
                Err(Error::Rpc(s)) if service::retryable(&s) => {
                    tracing::warn!(project_id, task_id, lease_id, code=?s.code(), "attempt interrupted");
                    stopped = Some(binding);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

// Resolve a lost receipt *before* any new claim. Even after losing the
// heartbeat, replaying this exact request cannot commit a second result.
async fn confirm(result: Result<Delivered>, shutdown: &CancellationToken) -> Result<Delivered> {
    match result {
        Err(Error::Unconfirmed { submission, cause }) if matches!(&*cause, Error::Rpc(s) if service::retryable(s)) =>
        {
            let replay =
                reconnect(shutdown, submission.request_id(), || submission.send_once()).await;
            replay.map_err(|error| submission.unconfirmed(error))
        }
        other => other,
    }
}

async fn reconnect<T, F: Future<Output = Result<T>>>(
    shutdown: &CancellationToken,
    request_id: &str,
    mut send: impl FnMut() -> F,
) -> Result<T> {
    let mut delay = Duration::from_secs(1);
    loop {
        let result = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(Error::Cancelled),
            result = send() => result,
        };
        match result {
            Err(Error::Rpc(s)) if service::retryable(&s) => {
                let wait = transfer::jitter(delay);
                tracing::warn!(request_id, code=?s.code(), delay=?wait, "reconnecting to Master");
                pause(shutdown, wait).await?;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
            other => return other,
        }
    }
}

async fn pause(shutdown: &CancellationToken, duration: Duration) -> Result<()> {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => Err(Error::Cancelled),
        _ = time::sleep(duration) => Ok(()),
    }
}

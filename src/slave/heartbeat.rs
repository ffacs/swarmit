//! Renew independently of Worker I/O and transfer backpressure.
use std::time::Duration;

use tokio::{
    task::JoinHandle,
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;

use super::*;

#[must_use = "dropping the heartbeat cancels this attempt"]
pub struct Heartbeat {
    stop: CancellationToken,
    handle: JoinHandle<Result<()>>,
}

impl Heartbeat {
    /// Pass the same signal to preparation, transfers and the Worker.
    /// It fires on shutdown, loss of authority, local expiry or task exit.
    pub fn cancellation(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Stop renewing and wait for the monitor. A concurrently accepted
    /// delivery remains authoritative even if a late renewal lost the lease.
    pub async fn finish(mut self) -> Result<()> {
        self.stop.cancel();
        (&mut self.handle).await.map_err(|_| Error::Stopped)?
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Remote {
    pub fn heartbeat(&self, lease: &Lease, shutdown: &CancellationToken) -> Result<Heartbeat> {
        self.heartbeat_with_progress(lease, None, shutdown)
    }

    pub(super) fn heartbeat_with_progress(
        &self,
        lease: &Lease,
        progress_file: Option<std::path::PathBuf>,
        shutdown: &CancellationToken,
    ) -> Result<Heartbeat> {
        if shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if Instant::now() >= lease.deadline {
            return Err(Error::LeaseLost);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Stopped)?;
        let remote = self.clone();
        let binding = lease.task.binding.clone();
        let deadline = lease.deadline;
        let stop = shutdown.child_token();
        let signal = stop.clone();
        // Construct before spawning so even a task dropped before its first
        // poll wakes the Worker. Never propagate cancellation to the parent.
        let on_exit = stop.clone().drop_guard();
        let handle = runtime.spawn(async move {
            let _guard = on_exit;
            let (remote, binding) = (&remote, &binding);
            tokio::select! {
                biased;
                _ = signal.cancelled() => Ok(()),
                result = maintain(deadline, |id, until| {
                    let progress = progress_file.as_deref().and_then(read_progress);
                    async move {
                        remote
                            .renew_with_progress(&id, binding, progress.as_ref(), until)
                            .await
                    }
                }) => result,
            }
        });
        Ok(Heartbeat { stop, handle })
    }
}

pub(super) fn read_progress(path: &std::path::Path) -> Option<store::Progress> {
    use std::io::Read;
    const MAX_FILE_BYTES: u64 = 4096;
    const MAX_MSG_BYTES: usize = 512;
    let file = std::fs::File::open(path).ok()?;
    let mut raw = Vec::new();
    file.take(MAX_FILE_BYTES).read_to_end(&mut raw).ok()?;
    let text = String::from_utf8_lossy(&raw);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let sanitize_msg = |s: &str| -> Option<String> {
        let cleaned: String = s
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let cleaned = cleaned.trim();
        if cleaned.is_empty() {
            return None;
        }
        let mut end = cleaned.len().min(MAX_MSG_BYTES);
        while end > 0 && !cleaned.is_char_boundary(end) {
            end -= 1;
        }
        Some(cleaned[..end].to_owned())
    };
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed)
        && let Some(obj) = val.as_object()
    {
        let message = obj
            .get("message")
            .and_then(|v| v.as_str())
            .and_then(sanitize_msg);
        let percent = obj
            .get("percent")
            .and_then(|v| v.as_u64())
            .filter(|&p| p <= 100)
            .map(|p| p as u32);
        let progress = store::Progress { message, percent };
        return (!progress.is_empty()).then_some(progress);
    }
    let line = trimmed.lines().last().and_then(sanitize_msg)?;
    Some(store::Progress {
        message: Some(line),
        percent: None,
    })
}

async fn maintain<F: Future<Output = Result<Renewal>>>(
    mut deadline: Instant,
    mut renew: impl FnMut(String, Instant) -> F,
) -> Result<()> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::LeaseLost);
        }
        // A partial or replayed lease can be much shorter than the policy.
        let interval = ((deadline - now) / 5).min(Duration::from_secs(60));
        time::sleep_until(now + interval).await;
        let id = uuid::Uuid::new_v4().to_string();
        loop {
            if Instant::now() >= deadline {
                return Err(Error::LeaseLost);
            }
            let result = time::timeout_at(deadline, renew(id.clone(), deadline))
                .await
                .map_err(|_| Error::LeaseLost)?;
            match result {
                Ok(beat) => {
                    deadline = beat.deadline;
                    break;
                }
                Err(Error::Rpc(status)) if service::retryable(&status) => {
                    // The previous heartbeat may have committed. Keep its key
                    // through reconnects until the last confirmed deadline.
                    let now = Instant::now();
                    let remaining = deadline.saturating_duration_since(now);
                    let delay =
                        (remaining / 5).clamp(Duration::from_millis(10), Duration::from_secs(1));
                    tracing::debug!(code=?status.code(), "renewal interrupted");
                    time::sleep_until(deadline.min(now + delay)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_reconnect_replays_the_heartbeat_then_uses_a_fresh_id() {
        let start = Instant::now();
        let end = start + Duration::from_secs(500);
        let mut sent = vec![];
        let result = maintain(end, |id, until| {
            sent.push((id, Instant::now(), until));
            std::future::ready(match sent.len() {
                1 => Err(tonic::Status::unavailable("offline").into()),
                2 => Ok(Renewal {
                    expires_at: 0,
                    deadline: Instant::now() + Duration::from_secs(5),
                }),
                _ => Err(Error::LeaseLost),
            })
        })
        .await;
        assert!(matches!(result, Err(Error::LeaseLost)));
        assert_eq!(sent.len(), 3);
        assert_eq!(sent[0].0, sent[1].0);
        assert_ne!(sent[1].0, sent[2].0);
        assert_eq!(sent[0].1, start + Duration::from_secs(60));
        assert_eq!(sent[1].1, start + Duration::from_secs(61));
        assert_eq!(sent[0].2, sent[1].2);
        assert_eq!(sent[2].1, start + Duration::from_secs(62));
        assert_eq!(sent[2].2, start + Duration::from_secs(66));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_delay_shrinks_enough_to_reconnect_near_expiry() {
        let client = service::Client::new(
            tonic::transport::Channel::from_static("http://127.0.0.1:1").connect_lazy(),
            service::DEFAULT_RESPONSE_BYTES,
        );
        let client = &client;
        let start = Instant::now();
        let end = start + Duration::from_millis(850);
        let mut attempts = vec![];
        let result = maintain(end, |id, until| {
            attempts.push((id.clone(), Instant::now()));
            async move {
                let reply = client
                    .unary_once(&id, Some(until), |_, _| async move {
                        if Instant::now() < start + Duration::from_millis(625) {
                            Err(tonic::Status::unavailable("offline"))
                        } else {
                            Ok(tonic::Response::new(()))
                        }
                    })
                    .await?;
                if until > end {
                    return Err(Error::LeaseLost);
                }
                Ok(Renewal {
                    expires_at: 0,
                    deadline: reply.sent_at + Duration::from_secs(5),
                })
            }
        })
        .await;
        assert!(matches!(result, Err(Error::LeaseLost)));
        let (next, _) = attempts.pop().unwrap();
        let (key, renewed_at) = attempts.last().unwrap();
        assert_ne!(next, *key);
        assert!(attempts.iter().all(|(id, _)| id == key));
        assert!(*renewed_at >= start + Duration::from_millis(625) && *renewed_at < end);
    }

    #[tokio::test(start_paused = true)]
    async fn neither_a_hung_renewal_nor_an_outage_outlives_the_last_confirmed_deadline() {
        for hung in [true, false] {
            let end = Instant::now() + Duration::from_secs(2);
            let mut sent = 0;
            let result = maintain(end, |_, _| {
                sent += 1;
                async move {
                    if hung {
                        std::future::pending::<()>().await;
                    }
                    Err(tonic::Status::unavailable("offline").into())
                }
            })
            .await;
            assert!(matches!(result, Err(Error::LeaseLost)));
            assert_eq!(Instant::now(), end);
            if hung {
                assert_eq!(sent, 1);
            } else {
                assert!((2..32).contains(&sent));
            }
        }
    }
}

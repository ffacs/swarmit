//! Common stream boundaries. Never abandon a running disk write on
//! cancellation: close its handle before removing a partial file.
use std::time::Duration;

use tokio::time;
use tokio_util::sync::CancellationToken;

use super::*;

pub(super) const IDLE: Duration = Duration::from_secs(60);
pub(super) const CHUNK: usize = 256 * 1024;

/// Spread synchronized retries upward by [0%, +25%] so backoff floors stay
/// deterministic while breaking up thundering herds across parallel Slaves.
pub(super) fn jitter(base: Duration) -> Duration {
    let mut byte = [0u8; 1];
    let _ = getrandom::fill(&mut byte);
    let extra = base.mul_f64(f64::from(byte[0]) / 1024.0);
    base.saturating_add(extra)
}

pub(super) fn active(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(())
}

pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| Error::Stopped)?
}

pub(super) async fn progress<T>(
    cancel: &CancellationToken,
    next: impl Future<Output = std::result::Result<T, Status>>,
) -> Result<T> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Error::Cancelled),
        result = time::timeout(IDLE, next) => Ok(result
            .map_err(|_| Status::deadline_exceeded("attachment stream idle"))??),
    }
}

// Callers allocate one request ID outside this loop. A repeated digest
// mismatch is different from a disconnect: allow reconnection for up to
// three minutes without rerunning the Worker or changing the upload ID.
pub(super) async fn retry<T, F: Future<Output = Result<T>>>(
    cancel: &CancellationToken,
    mut start: impl FnMut() -> F,
) -> Result<T> {
    let mut transport_delays = [250, 750].into_iter();
    let mut integrity_delays = [250, 750].into_iter();
    let reconnect = time::Instant::now() + Duration::from_secs(180);
    let mut backoff = 1500;
    loop {
        active(cancel)?;
        let error = match start().await {
            Ok(value) => return active(cancel).map(|_| value),
            Err(e @ Error::CorruptInput) => e,
            Err(Error::Rpc(s)) if service::retryable(&s) => Error::Rpc(s),
            Err(e) => return Err(e),
        };
        active(cancel)?;
        let short = match &error {
            Error::CorruptInput => integrity_delays.next(),
            _ => transport_delays.next(),
        };
        let ms = match short {
            Some(ms) => ms,
            None if matches!(error, Error::Rpc(_))
                && time::Instant::now() + Duration::from_millis(backoff) < reconnect =>
            {
                let ms = jitter(Duration::from_millis(backoff)).as_millis() as u64;
                backoff = (2 * backoff).min(10_000);
                ms
            }
            None => return Err(error),
        };
        tracing::debug!(ms, "restarting attachment stream");
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            _ = time::sleep(Duration::from_millis(ms)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_corrupt_file_after_reconnection_still_gets_its_own_retries() {
        let mut calls = 0;
        retry(&CancellationToken::new(), || {
            calls += 1;
            std::future::ready(match calls {
                1 | 2 => Err(tonic::Status::unavailable("offline").into()),
                3 | 4 => Err(Error::CorruptInput),
                _ => Ok(()),
            })
        })
        .await
        .unwrap();
        assert_eq!(calls, 5);
    }

    #[tokio::test(start_paused = true)]
    async fn only_transport_failures_extend_the_reconnect_window() {
        for corrupt in [false, true] {
            let start = time::Instant::now();
            let mut calls = 0;
            let result = retry(&CancellationToken::new(), || {
                calls += 1;
                std::future::ready(if corrupt {
                    Err(Error::CorruptInput)
                } else if calls < 6 {
                    Err(tonic::Status::unavailable("offline").into())
                } else {
                    Ok(())
                })
            })
            .await;
            if corrupt {
                assert!(matches!(result, Err(Error::CorruptInput)));
                assert_eq!(calls, 3);
            } else {
                result.unwrap();
                assert_eq!(calls, 6);
                assert!(start.elapsed() > Duration::from_secs(10));
            }
        }
    }

    #[tokio::test]
    async fn cancellation_cannot_mask_a_definitive_lease_rejection() {
        let cancel = CancellationToken::new();
        let result = retry(&cancel, || async {
            cancel.cancel();
            Err::<(), _>(Error::LeaseLost)
        })
        .await;
        assert!(matches!(result, Err(Error::LeaseLost)));
    }
}

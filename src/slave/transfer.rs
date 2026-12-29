//! Common stream boundaries. Never abandon a running disk write on
//! cancellation: close its handle before removing a partial file.
use std::time::Duration;

use tokio::time;
use tokio_util::sync::CancellationToken;

use super::*;

pub(super) const IDLE: Duration = Duration::from_secs(60);
pub(super) const CHUNK: usize = 256 * 1024;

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

// Callers allocate one request ID outside this loop. Bound retries per
// file so a permanently damaged object can't hold a renewing lease forever.
pub(super) async fn retry<T, F: Future<Output = Result<T>>>(
    cancel: &CancellationToken,
    mut start: impl FnMut() -> F,
) -> Result<T> {
    let mut delays = [250, 750].into_iter();
    loop {
        active(cancel)?;
        let error = match start().await {
            Ok(value) => return active(cancel).map(|_| value),
            Err(e @ Error::CorruptInput) => e,
            Err(Error::Rpc(s)) if service::retryable(&s) => Error::Rpc(s),
            Err(e) => return Err(e),
        };
        active(cancel)?;
        let Some(ms) = delays.next() else {
            return Err(error);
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

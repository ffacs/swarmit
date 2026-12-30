//! Authenticated transport shared by the Slave and command-line clients.
use std::{future::Future, time::Duration};

use tokio::time::{self, Instant};
use tonic::{Code, Request, Response, Status, metadata::MetadataValue, transport::Channel};

use super::{GrpcClient, ResponseLimit, error::has_rejection, transport};
use crate::access::{AccessError, Credential};

const TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_MS: [u64; 2] = [250, 750];

#[derive(Debug, Clone)]
pub struct Client {
    stub: GrpcClient,
    limit: ResponseLimit,
}

#[derive(Debug)]
pub struct Reply<T> {
    /// Monotonic start of the successful exchange. Add only the remaining
    /// lifetime (expires_at - observed_at) from this specific reply. Replays
    /// refresh the Master's observed_at without extending the original lease.
    pub sent_at: Instant,
    pub body: T,
}

/// Transport faults can have an unknown commit outcome. Only replay the
/// same logical operation, never a new request ID or a partial upload.
pub fn retryable(status: &Status) -> bool {
    !has_rejection(status)
        && matches!(
            status.code(),
            Code::Unavailable
                | Code::DeadlineExceeded
                | Code::Cancelled
                | Code::Unknown
                | Code::Aborted
                | Code::Internal
        )
}

impl Client {
    /// The caller selects the trusted channel and how to protect it.
    /// Bearer credentials are added only at the transport boundary.
    pub fn new(channel: Channel, limit: ResponseLimit, token: &str) -> Result<Self, AccessError> {
        Credential::from_token(token)?;
        let mut authorization = MetadataValue::try_from(format!("Bearer {token}"))
            .map_err(|_| AccessError::Unauthenticated)?;
        authorization.set_sensitive(true);
        Ok(Self {
            stub: transport::with_headers(channel, limit, Some(authorization)),
            limit,
        })
    }

    /// A cheap authenticated handle for one stream. Stream retries must
    /// restart the transfer and verify the byte count and digest again.
    pub fn stream(&self) -> GrpcClient {
        self.stub.clone()
    }

    /// A single stream can tighten, but never enlarge, the configured cap.
    pub(crate) fn bounded_stream(&self, bytes: usize) -> GrpcClient {
        self.stream()
            .max_decoding_message_size(bytes.min(self.limit.get() as usize))
    }

    /// Call exactly one unary method. Construct the complete body, including
    /// its logical request ID, once before entering this function. An outer
    /// deadline (such as the lease expiry) can cancel this future at any time.
    pub async fn unary<I: Clone, O, F: Future<Output = Result<Response<O>, Status>>>(
        &self,
        body: &I,
        invoke: impl FnMut(GrpcClient, Request<I>) -> F,
    ) -> Result<Reply<O>, Status> {
        self.unary_until(body, None, invoke).await
    }

    /// Call one long-running unary method (e.g. WaitForStatus) with an explicit timeout.
    pub async fn unary_with_timeout<
        I: Clone,
        O,
        F: Future<Output = Result<Response<O>, Status>>,
    >(
        &self,
        body: &I,
        timeout: Duration,
        invoke: impl FnOnce(GrpcClient, Request<I>) -> F,
    ) -> Result<Reply<O>, Status> {
        let mut request = Request::new(body.clone());
        let sent_at = Instant::now();
        let end = sent_at + timeout;
        request.set_timeout(timeout);
        let reply = time::timeout_at(end, invoke(self.stub.clone(), request))
            .await
            .map_err(|_| Status::deadline_exceeded("Master request timed out"))??;
        Ok(Reply {
            sent_at,
            body: reply.into_inner(),
        })
    }

    /// Bound attempts and backoff by the same local deadline. A timeout
    /// does not say whether a request has already committed.
    pub async fn unary_until<I: Clone, O, F: Future<Output = Result<Response<O>, Status>>>(
        &self,
        body: &I,
        deadline: Option<Instant>,
        mut invoke: impl FnMut(GrpcClient, Request<I>) -> F,
    ) -> Result<Reply<O>, Status> {
        let mut delays = RETRY_MS.into_iter();
        loop {
            match self.unary_once(body, deadline, &mut invoke).await {
                Ok(reply) => return Ok(reply),
                Err(status) => {
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        return Err(status);
                    }
                    let Some(base) = delays.next().filter(|_| retryable(&status)) else {
                        return Err(status);
                    };
                    // Spread reconnects after a Master restart.
                    let sample = u64::from(uuid::Uuid::new_v4().as_bytes()[0]);
                    let delay = Duration::from_millis(base + base * sample / 512);
                    tracing::debug!(code=?status.code(), ?delay, "retrying Master request");
                    let wake = Instant::now() + delay;
                    time::sleep_until(wake.min(deadline.unwrap_or(wake))).await;
                }
            }
        }
    }

    /// One bounded exchange for callers that own their own retry schedule.
    pub(crate) async fn unary_once<I: Clone, O, F: Future<Output = Result<Response<O>, Status>>>(
        &self,
        body: &I,
        deadline: Option<Instant>,
        invoke: impl FnOnce(GrpcClient, Request<I>) -> F,
    ) -> Result<Reply<O>, Status> {
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(Status::deadline_exceeded("request deadline elapsed"));
        }
        let mut request = Request::new(body.clone());
        let sent_at = Instant::now();
        let timeout = sent_at + TIMEOUT;
        let end = deadline.map_or(timeout, |limit| limit.min(timeout));
        if end <= sent_at {
            return Err(Status::deadline_exceeded("request deadline elapsed"));
        }
        request.set_timeout(end - sent_at);
        let reply = time::timeout_at(end, invoke(self.stub.clone(), request))
            .await
            .map_err(|_| Status::deadline_exceeded("Master request timed out"))??;
        Ok(Reply {
            sent_at,
            body: reply.into_inner(),
        })
    }
}

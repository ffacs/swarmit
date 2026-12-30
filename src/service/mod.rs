//! Authenticated gRPC handlers. Transport fields never choose a caller.
//! The same gateway and Store operations are available to the Web UI.
use std::{num::NonZeroU16, sync::Arc};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, metadata::MetadataMap};

use crate::{
    access::{AccessError, Authorized, Credential, Gateway},
    rpc, schedule,
    store::{self, Role},
};

mod batch;
mod client;
mod delivery;
mod error;
mod leases;
mod results;
mod tasks;
mod transfer;
mod transport;

pub(crate) const INSTANCE_ID: &str = "swarmit-instance-id";

pub use client::{Client, Reply, retryable};
pub use error::rejection;
pub(crate) use results::decode_attachments;
pub(crate) use tasks::scope;
pub use transport::{
    DEFAULT_RESPONSE_BYTES, GrpcClient, MAX_REQUEST_BYTES, ResponseLimit, grpc_client,
    grpc_client_with_limit,
};

#[derive(Clone)]
pub struct Master {
    gateway: Gateway,
    verification: Arc<Semaphore>,
    uploads: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    response_limit: usize,
    shutdown: CancellationToken,
}

fn credential(metadata: &MetadataMap) -> Result<Credential, AccessError> {
    Credential::from_headers(
        metadata
            .get_all("authorization")
            .iter()
            .map(|header| header.as_bytes()),
    )
}

// Fingerprint a complete Protobuf request that cannot be represented by
// the typed Store input. Keep even unknown enum numbers and presence bits.
async fn rejected_digest<T: prost::Message + Send + 'static>(body: T) -> Result<[u8; 32], Status> {
    use sha2::{Digest, Sha256};
    tokio::task::spawn_blocking(move || Sha256::digest(body.encode_to_vec()).into())
        .await
        .map_err(|_| Status::unavailable("could not fingerprint request"))
}

impl Master {
    pub fn new(gateway: Gateway) -> Self {
        Self::with_verification_limit(gateway, NonZeroU16::new(4).unwrap())
    }

    /// All clones share the same limit. Busy callers can retry with the same
    /// request ID without parking entire delivery bodies in a waiting queue.
    pub fn with_verification_limit(gateway: Gateway, limit: NonZeroU16) -> Self {
        Self {
            gateway,
            verification: Arc::new(Semaphore::new(limit.get().into())),
            uploads: Arc::new(Semaphore::new(64)),
            reads: Arc::new(Semaphore::new(64)),
            response_limit: DEFAULT_RESPONSE_BYTES.get() as usize,
            shutdown: CancellationToken::new(),
        }
    }

    fn request<T>(
        &self,
        request: Request<T>,
        required: Role,
        identity: fn(&T) -> (&str, &str),
    ) -> Result<(Authorized, T), AccessError> {
        let key = credential(request.metadata())?;
        let (project, id) = identity(request.get_ref());
        let binding = self.gateway.authorize(&key, project, id, required)?;
        Ok((binding, request.into_inner()))
    }

    pub async fn get_project_metrics(
        &self,
        request: Request<rpc::GetProjectMetricsRequest>,
    ) -> Result<Response<rpc::GetProjectMetricsResponse>, Status> {
        let (auth, _) = self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let m = auth.execute(|s, c| s.project_metrics(c)).await?;
        Ok(Response::new(rpc::GetProjectMetricsResponse {
            project_id: m.project_id,
            observed_at: m.observed_at,
            attempts: m.attempts,
            finished_attempts: m.finished_attempts,
            failed_attempts: m.failed_attempts,
            expired_attempts: m.expired_attempts,
            retry_attempts: m.retry_attempts,
            queue_samples: m.queue_samples,
            mean_queue_ms: m.mean_queue_ms,
            execution_samples: m.execution_samples,
            mean_execution_ms: m.mean_execution_ms,
            failure_rate: m.failure_rate,
            retry_rate: m.retry_rate,
        }))
    }

    pub async fn list_artifacts(
        &self,
        request: Request<rpc::ListArtifactsRequest>,
    ) -> Result<Response<rpc::ListArtifactsResponse>, Status> {
        let (auth, _) = self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let listed = auth.execute(|s, c| s.list_artifacts(c)).await?;
        let reply = rpc::ListArtifactsResponse {
            project_id: listed.project_id,
            observed_at: listed.observed_at,
            artifacts: listed
                .artifacts
                .into_iter()
                .map(|a| rpc::ArtifactSummary {
                    id: a.id,
                    kind: match a.kind {
                        store::ArtifactKind::File => rpc::ArtifactKind::File,
                        store::ArtifactKind::Git => rpc::ArtifactKind::Git,
                    }
                    .into(),
                    revision: a.revision,
                })
                .collect(),
        };
        auth.check()?;
        Ok(Response::new(reply))
    }

    pub async fn get_project_status(
        &self,
        request: Request<rpc::GetProjectStatusRequest>,
    ) -> Result<Response<rpc::GetProjectStatusResponse>, Status> {
        let (auth, _) = self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let status = auth.execute(|s, c| s.project_status(c)).await?;
        let reply = status.into();
        // Recheck access after converting a potentially large task graph.
        auth.check()?;
        Ok(Response::new(reply))
    }
}

impl From<schedule::Status> for rpc::TaskState {
    fn from(state: schedule::Status) -> Self {
        match state {
            schedule::Status::Pending => Self::Pending,
            schedule::Status::Running => Self::Running,
            schedule::Status::Done => Self::Done,
            schedule::Status::Failed => Self::Failed,
            schedule::Status::Replaced => Self::Replaced,
            schedule::Status::Deleted => Self::Deleted,
        }
    }
}

impl From<store::Decision> for rpc::Decision {
    fn from(decision: store::Decision) -> Self {
        let store::Decision::Task {
            task_id,
            needs_answer,
        } = decision;
        Self {
            kind: Some(rpc::decision::Kind::Task(rpc::TaskDecision {
                task_id,
                needs_answer,
            })),
        }
    }
}

impl From<store::ProjectStatus> for rpc::GetProjectStatusResponse {
    fn from(status: store::ProjectStatus) -> Self {
        Self {
            project_id: status.project_id,
            observed_at: status.observed_at,
            graph_version: status.graph_version,
            project_complete: status.project_complete,
            pending_decisions: status
                .pending_decisions
                .into_iter()
                .map(Into::into)
                .collect(),
            tasks: status
                .tasks
                .into_iter()
                .map(|t| rpc::TaskStatus {
                    task_id: t.task_id,
                    name: t.name,
                    node_version: t.node_version,
                    status: rpc::TaskState::from(t.status).into(),
                    depends_on: t.depends_on,
                    unfinished: t.unfinished,
                    replacements: t.replacements,
                    needs_answer: t.needs_answer,
                })
                .collect(),
        }
    }
}

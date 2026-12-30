//! Authenticated gRPC handlers. Transport fields never choose a caller.
//! The same gateway and Store operations are available to the Web UI.
use std::{collections::HashMap, num::NonZeroU16, sync::Arc};
use tokio::sync::{Notify, Semaphore};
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
pub(crate) const WORKER_SLOT: &str = "swarmit-worker-slot";

pub(super) fn worker_slot(metadata: &MetadataMap) -> Result<Option<u8>, Status> {
    let mut values = metadata.get_all(WORKER_SLOT).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let invalid = || Status::invalid_argument("expected slot 1..=64 in swarmit-worker-slot");
    if values.next().is_some() {
        return Err(invalid());
    }
    let slot: u8 = value
        .to_str()
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| (1..=64).contains(&n))
        .ok_or_else(invalid)?;
    Ok(Some(slot))
}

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
    maintenance_triggers: Arc<HashMap<String, Arc<Notify>>>,
    response_limit: usize,
    shutdown: CancellationToken,
}

fn credential<T>(request: &Request<T>) -> Result<Credential, AccessError> {
    if request.metadata().contains_key("authorization") {
        return Err(AccessError::Unauthenticated);
    }
    request
        .extensions()
        .get::<Credential>()
        .cloned()
        .ok_or(AccessError::Unauthenticated)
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
            maintenance_triggers: Arc::new(HashMap::new()),
            response_limit: DEFAULT_RESPONSE_BYTES.get() as usize,
            shutdown: CancellationToken::new(),
        }
    }

    pub fn with_maintenance_triggers(mut self, triggers: HashMap<String, Arc<Notify>>) -> Self {
        self.maintenance_triggers = Arc::new(triggers);
        self
    }

    fn request<T>(
        &self,
        request: Request<T>,
        required: Role,
        identity: fn(&T) -> (&str, &str),
    ) -> Result<(Authorized, T), Status> {
        let key = credential(&request)?;
        let slot = if required == Role::Slave {
            worker_slot(request.metadata())?
        } else {
            None
        };
        let (project, id) = identity(request.get_ref());
        let mut binding = self.gateway.authorize(&key, project, id, required)?;
        if let Some(slot) = slot {
            binding = binding.with_slave_slot(slot);
        }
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

    pub async fn get_project_activity(
        &self,
        request: Request<rpc::GetProjectActivityRequest>,
    ) -> Result<Response<rpc::GetProjectActivityResponse>, Status> {
        let required = if request.get_ref().details {
            Role::Admin
        } else {
            Role::Member
        };
        let (auth, body) = self.request(request, required, |r| (&r.project_id, &r.request_id))?;
        let details = body.details;
        let project_id = body.project_id.clone();
        let activity = auth
            .execute(move |s, c| s.project_activity(c, details))
            .await?;
        let has_slave_details = activity.slaves.is_some();
        let slaves = activity
            .slaves
            .unwrap_or_default()
            .into_iter()
            .map(|slave| rpc::SlaveActivity {
                holder: slave.holder,
                waiting_connections: slave.waiting_connections,
                task_id: slave.task_id,
                started_at: slave.started_at,
                last_heartbeat_at: slave.last_heartbeat_at,
                expires_at: slave.expires_at,
                progress_message: slave.progress_message,
                progress_percent: slave.progress_percent,
                progress_updated_at: slave.progress_updated_at,
            })
            .collect();
        auth.check()?;
        Ok(Response::new(rpc::GetProjectActivityResponse {
            project_id,
            observed_at: activity.observed_at,
            waiting_connections: activity.waiting_connections,
            active_leases: activity.active_leases,
            slaves,
            has_slave_details,
        }))
    }

    pub async fn get_task_history(
        &self,
        request: Request<rpc::GetTaskHistoryRequest>,
    ) -> Result<Response<rpc::GetTaskHistoryResponse>, Status> {
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let history = auth
            .execute(move |s, c| s.task_history(c, &body.task_id))
            .await?;
        let reply = rpc::GetTaskHistoryResponse {
            task_id: history.task_id,
            node_version: history.node_version,
            observed_at: history.observed_at,
            attempts: history
                .attempts
                .into_iter()
                .map(|a| rpc::Attempt {
                    attempt_no: a.attempt_no,
                    attempt_limit: a.attempt_limit,
                    holder: a.holder,
                    started_at: a.started_at,
                    expires_at: a.expires_at,
                    ended_at: a.ended_at,
                    outcome: a.outcome,
                    reason: a.reason,
                    help_request: a.help_request,
                    diagnostics: a.diagnostics,
                    progress_message: a.progress_message,
                    progress_percent: a.progress_percent,
                })
                .collect(),
        };
        auth.check()?;
        Ok(Response::new(reply))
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
        let (auth, body) =
            self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        let reply = if body.current_only || body.since.is_some() {
            let dash = auth
                .execute(move |s, c| s.dashboard(c, body.since.as_deref(), body.current_only))
                .await?;
            rpc::GetProjectStatusResponse::from(dash)
        } else {
            let status = auth.execute(|s, c| s.project_status(c)).await?;
            rpc::GetProjectStatusResponse::from(status)
        };
        // Recheck access after converting a potentially large task graph.
        auth.check()?;
        Ok(Response::new(reply))
    }

    pub async fn wait_for_status(
        &self,
        request: Request<rpc::WaitForStatusRequest>,
    ) -> Result<Response<rpc::WaitForStatusResponse>, Status> {
        const MAX_WAIT_MS: u32 = 300_000;
        let (auth, body) =
            self.request(request, Role::Member, |r| (&r.project_id, &r.request_id))?;
        if body.timeout_ms > MAX_WAIT_MS {
            return Err(Status::invalid_argument(format!(
                "timeout_ms must be at most {MAX_WAIT_MS}"
            )));
        }
        let wait = Arc::new(store::StatusWait {
            since_cursor: body.since_cursor,
            since_graph_version: body.since_graph_version,
            task_ids: body.task_ids,
            until_complete: body.until_complete,
            current_only: body.current_only,
        });
        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_millis(u64::from(body.timeout_ms));
        let mut access = auth.access_changes();
        let mut final_check = body.timeout_ms == 0;
        loop {
            let spec = wait.clone();
            let immediate = final_check || tokio::time::Instant::now() >= deadline;
            match auth
                .execute(move |s, c| s.status_wait_check(c, &spec, immediate))
                .await?
            {
                store::StatusWaitCheck::Ready(dash) => {
                    let reply = rpc::WaitForStatusResponse {
                        status: Some(dash.into()),
                        timed_out: false,
                    };
                    auth.check()?;
                    return Ok(Response::new(reply));
                }
                store::StatusWaitCheck::TimedOut(dash) => {
                    let reply = rpc::WaitForStatusResponse {
                        status: Some(dash.into()),
                        timed_out: true,
                    };
                    auth.check()?;
                    return Ok(Response::new(reply));
                }
                store::StatusWaitCheck::Pending {
                    mut changes,
                    expiry,
                } => {
                    let wake_expiry = async {
                        match expiry {
                            Some(end) => tokio::time::sleep_until(end.into()).await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::pin!(wake_expiry);
                    let wait_deadline = tokio::time::sleep_until(deadline);
                    tokio::pin!(wait_deadline);
                    loop {
                        tokio::select! {
                            biased;
                            _ = self.shutdown.cancelled() => return Err(Status::unavailable("Master stopping")),
                            _ = access.changed() => {
                                auth.check()?;
                            }
                            _ = &mut wait_deadline => {
                                final_check = true;
                                break;
                            }
                            result = changes.changed() => {
                                result.map_err(|_| Status::unavailable("writer stopped"))?;
                                break;
                            }
                            _ = &mut wake_expiry => break,
                        }
                    }
                }
            }
        }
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
                    priority: t.priority,
                    tags: t.tags,
                })
                .collect(),
            cursor: None,
            delta: false,
        }
    }
}

impl From<store::Dashboard> for rpc::GetProjectStatusResponse {
    fn from(dash: store::Dashboard) -> Self {
        let mut reply = Self::from(dash.status);
        reply.cursor = Some(dash.cursor);
        reply.delta = dash.delta;
        reply
    }
}

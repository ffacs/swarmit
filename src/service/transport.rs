//! The generated service delegates to the same authenticated operations
//! used in-process. No request identity is derived from a network address.
use tokio::net::TcpListener;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{
    Streaming,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    service::{Interceptor, interceptor::InterceptedService},
    transport::{Channel, Server, server::TcpIncoming},
};

use super::*;
use rpc::{
    master_service_client::MasterServiceClient,
    master_service_server::{MasterService, MasterServiceServer},
};

/// Limits apply per Protobuf message. Attachments span multiple messages.
/// An assignment can combine several independent prerequisite results.
pub const MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_RESPONSE_BYTES: ResponseLimit = ResponseLimit(256 * 1024 * 1024);
const RESPONSE_LIMIT: &str = "swarmit-response-bytes";

/// Transport capability only. Changing it cannot change a claim fingerprint.
#[derive(Clone, Copy, Debug)]
pub struct ResponseLimit(u32);

impl ResponseLimit {
    pub fn new(bytes: u32) -> Option<Self> {
        (bytes >= 1024).then_some(Self(bytes))
    }

    pub fn get(self) -> u32 {
        self.0
    }
}

#[derive(Clone)]
pub struct Headers {
    limit: ResponseLimit,
    authorization: Option<MetadataValue<Ascii>>,
}

impl std::fmt::Debug for Headers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Headers")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl Interceptor for Headers {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let meta = request.metadata_mut();
        meta.insert(RESPONSE_LIMIT, self.limit.get().into());
        if let Some(value) = &self.authorization {
            if meta.contains_key("authorization") {
                return Err(Status::invalid_argument("conflicting client credentials"));
            }
            meta.insert("authorization", value.clone());
        }
        Ok(request)
    }
}

pub type GrpcClient = MasterServiceClient<InterceptedService<Channel, Headers>>;

pub fn grpc_client(channel: Channel) -> GrpcClient {
    grpc_client_with_limit(channel, DEFAULT_RESPONSE_BYTES)
}

/// To claim work, the peer must accommodate the configured Master limit.
/// Use at least 1 KiB even when testing with smaller servers.
pub fn grpc_client_with_limit(channel: Channel, limit: ResponseLimit) -> GrpcClient {
    with_headers(channel, limit, None)
}

pub(super) fn with_headers(
    channel: Channel,
    limit: ResponseLimit,
    authorization: Option<MetadataValue<Ascii>>,
) -> GrpcClient {
    MasterServiceClient::with_interceptor(
        channel,
        Headers {
            limit,
            authorization,
        },
    )
    .max_encoding_message_size(MAX_REQUEST_BYTES)
    .max_decoding_message_size(limit.get() as usize)
}

pub(super) fn receive_limit(headers: &MetadataMap) -> Result<usize, Status> {
    let mut values = headers.get_all(RESPONSE_LIMIT).iter();
    let Some(value) = values.next() else {
        // An unconfigured tonic client uses a 4 MiB receive limit.
        return Ok(4 * 1024 * 1024);
    };
    value
        .to_str()
        .ok()
        .and_then(|s| s.parse().ok())
        .and_then(ResponseLimit::new)
        .filter(|_| values.next().is_none())
        .map(|n| n.get() as usize)
        .ok_or_else(|| Status::invalid_argument("invalid response size limit"))
}

impl Master {
    pub(super) fn require_capacity(&self, capacity: Result<usize, Status>) -> Result<(), Status> {
        let limit = self.response_limit;
        if capacity? < limit {
            return Err(Status::resource_exhausted(format!(
                "configure the Slave to receive at least {limit} bytes and advertise swarmit-response-bytes"
            )));
        }
        Ok(())
    }

    /// Project-wide ceiling for gRPC replies. Fresh assignments beyond this
    /// limit fail preparation and are listed for administrative intervention.
    /// A smaller per-client receive limit never causes a task to fail.
    /// Keep this high enough for all previously accepted split mappings.
    pub fn with_response_limit(mut self, limit: ResponseLimit) -> Self {
        self.response_limit = limit.get() as usize;
        self
    }

    pub fn grpc_service(self) -> MasterServiceServer<Self> {
        let limit = self.response_limit;
        MasterServiceServer::new(self)
            .max_decoding_message_size(MAX_REQUEST_BYTES)
            .max_encoding_message_size(limit)
    }

    /// Serve a pre-bound listener. The process owns the bind policy and
    /// shuts the writer down only after all frontends have stopped.
    pub async fn serve_grpc(
        self,
        listener: TcpListener,
        stop: CancellationToken,
    ) -> Result<(), tonic::transport::Error> {
        self.serve_grpc_with(Server::builder(), listener, stop)
            .await
    }

    /// Accept an initialized Tonic server, including its TLS identity.
    pub async fn serve_grpc_with(
        mut self,
        server: Server,
        listener: TcpListener,
        stop: CancellationToken,
    ) -> Result<(), tonic::transport::Error> {
        self.shutdown = stop.clone();
        let incoming =
            TcpIncoming::from(listener)
                .with_nodelay(Some(true))
                .then(|accepted| async move {
                    if let Err(error) = &accepted {
                        tracing::warn!(%error, "could not accept gRPC connection");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    accepted
                });
        server
            // Detect disconnected Slaves even on a quiet project.
            .http2_keepalive_interval(Some(std::time::Duration::from_secs(30)))
            .http2_keepalive_timeout(Some(std::time::Duration::from_secs(10)))
            .add_service(self.grpc_service())
            .serve_with_incoming_shutdown(incoming, stop.cancelled_owned())
            .await
    }
}

#[tonic::async_trait]
impl MasterService for Master {
    async fn get_project_status(
        &self,
        request: Request<rpc::GetProjectStatusRequest>,
    ) -> Result<Response<rpc::GetProjectStatusResponse>, Status> {
        Master::get_project_status(self, request).await
    }

    async fn wait_for_status(
        &self,
        request: Request<rpc::WaitForStatusRequest>,
    ) -> Result<Response<rpc::WaitForStatusResponse>, Status> {
        Master::wait_for_status(self, request).await
    }

    async fn get_project_metrics(
        &self,
        request: Request<rpc::GetProjectMetricsRequest>,
    ) -> Result<Response<rpc::GetProjectMetricsResponse>, Status> {
        Master::get_project_metrics(self, request).await
    }

    async fn get_project_activity(
        &self,
        request: Request<rpc::GetProjectActivityRequest>,
    ) -> Result<Response<rpc::GetProjectActivityResponse>, Status> {
        Master::get_project_activity(self, request).await
    }

    async fn list_artifacts(
        &self,
        request: Request<rpc::ListArtifactsRequest>,
    ) -> Result<Response<rpc::ListArtifactsResponse>, Status> {
        Master::list_artifacts(self, request).await
    }

    async fn get_task(
        &self,
        request: Request<rpc::GetTaskRequest>,
    ) -> Result<Response<rpc::GetTaskResponse>, Status> {
        Master::get_task(self, request).await
    }

    async fn get_task_history(
        &self,
        request: Request<rpc::GetTaskHistoryRequest>,
    ) -> Result<Response<rpc::GetTaskHistoryResponse>, Status> {
        Master::get_task_history(self, request).await
    }

    async fn export_task(
        &self,
        request: Request<rpc::ExportTaskRequest>,
    ) -> Result<Response<rpc::ExportTaskResponse>, Status> {
        Master::export_task(self, request).await
    }

    async fn get_task_result(
        &self,
        request: Request<rpc::GetTaskResultRequest>,
    ) -> Result<Response<rpc::GetTaskResultResponse>, Status> {
        Master::get_task_result(self, request).await
    }

    type DownloadTaskAttachmentStream = BoxStream<rpc::AttachmentChunk>;

    async fn download_task_attachment(
        &self,
        request: Request<rpc::DownloadTaskAttachmentRequest>,
    ) -> Result<Response<Self::DownloadTaskAttachmentStream>, Status> {
        Master::download_task_attachment(self, request).await
    }

    async fn add_task(
        &self,
        request: Request<rpc::AddTaskRequest>,
    ) -> Result<Response<rpc::AddTaskResponse>, Status> {
        Master::add_task(self, request).await
    }

    async fn add_tasks(
        &self,
        request: Request<rpc::AddTasksRequest>,
    ) -> Result<Response<rpc::AddTasksResponse>, Status> {
        Master::add_tasks(self, request).await
    }

    async fn rebuild_tasks(
        &self,
        request: Request<rpc::RebuildTasksRequest>,
    ) -> Result<Response<rpc::RebuildTasksResponse>, Status> {
        Master::rebuild_tasks(self, request).await
    }

    async fn delete_task(
        &self,
        request: Request<rpc::DeleteTaskRequest>,
    ) -> Result<Response<rpc::DeleteTaskResponse>, Status> {
        Master::delete_task(self, request).await
    }

    async fn cancel_task(
        &self,
        request: Request<rpc::CancelTaskRequest>,
    ) -> Result<Response<rpc::CancelTaskResponse>, Status> {
        Master::cancel_task(self, request).await
    }

    async fn list_failed_tasks(
        &self,
        request: Request<rpc::ListFailedTasksRequest>,
    ) -> Result<Response<rpc::ListFailedTasksResponse>, Status> {
        Master::list_failed_tasks(self, request).await
    }

    type WaitForTaskStream = BoxStream<rpc::WaitForTaskResponse>;

    async fn wait_for_task(
        &self,
        request: Request<rpc::WaitForTaskRequest>,
    ) -> Result<Response<Self::WaitForTaskStream>, Status> {
        let limit = receive_limit(request.metadata());
        self.wait_with_capacity(request, limit)
    }

    async fn claim_task(
        &self,
        request: Request<rpc::ClaimTaskRequest>,
    ) -> Result<Response<rpc::ClaimTaskResponse>, Status> {
        let limit = receive_limit(request.metadata());
        self.claim_with_capacity(request, limit).await
    }

    async fn deliver_task(
        &self,
        request: Request<rpc::DeliverTaskRequest>,
    ) -> Result<Response<rpc::DeliverTaskResponse>, Status> {
        let capacity = receive_limit(request.metadata());
        self.deliver_with_capacity(request, capacity).await
    }

    async fn renew_lease(
        &self,
        request: Request<rpc::RenewLeaseRequest>,
    ) -> Result<Response<rpc::RenewLeaseResponse>, Status> {
        Master::renew_lease(self, request).await
    }

    async fn upload_attachment(
        &self,
        request: Request<Streaming<rpc::UploadAttachmentRequest>>,
    ) -> Result<Response<rpc::Attachment>, Status> {
        Master::upload_attachment(self, request).await
    }

    type DownloadAttachmentStream = BoxStream<rpc::AttachmentChunk>;

    async fn download_attachment(
        &self,
        request: Request<rpc::DownloadAttachmentRequest>,
    ) -> Result<Response<Self::DownloadAttachmentStream>, Status> {
        Master::download_attachment(self, request).await
    }
}

//! Controlled streaming failures in front of the real Master.
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use swarmit::{
    rpc::{
        Attachment, UploadAttachmentRequest as Frame, UploadHeader, upload_attachment_request::Part,
    },
    service::Master,
};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{ClientStreamingService, NamedService},
};

#[derive(Default)]
pub struct Trace {
    pub calls: Vec<(UploadHeader, Vec<u8>)>,
    pub lost: Option<Attachment>,
}

#[derive(Clone)]
pub enum Fault {
    InterruptThenLose,
    EarlySuccess,
    Stall {
        started: CancellationToken,
        resume: CancellationToken,
    },
}

pub struct Endpoint {
    pub remote: swarmit::slave::Remote,
    pub trace: Arc<Mutex<Trace>>,
    stop: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Endpoint {
    pub async fn start(master: Master, fault: Fault) -> Self {
        use swarmit::service::{Client, DEFAULT_RESPONSE_BYTES};
        use tonic::transport::{Channel, Server, server::TcpIncoming};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let trace = Arc::new(Mutex::new(Trace::default()));
        let stop = CancellationToken::new();
        let handle = tokio::spawn(
            Server::builder()
                .layer(axum::Extension(crate::support::credential("worker")))
                .add_service(Interrupted(master, trace.clone(), fault))
                .serve_with_incoming_shutdown(
                    TcpIncoming::from(listener),
                    stop.clone().cancelled_owned(),
                ),
        );
        let channel = Channel::from_shared(url).unwrap().connect().await.unwrap();
        let remote =
            swarmit::slave::Remote::new("survey", Client::new(channel, DEFAULT_RESPONSE_BYTES))
                .unwrap();
        Self {
            remote,
            trace,
            stop,
            handle,
        }
    }
    pub async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), self.handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[derive(Clone)]
struct Interrupted(Master, Arc<Mutex<Trace>>, Fault);

impl NamedService for Interrupted {
    const NAME: &'static str = "swarmit.v1.MasterService";
}

impl Service<http::Request<Body>> for Interrupted {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let upload = self.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.client_streaming(upload, request).await)
        })
    }
}

impl ClientStreamingService<Frame> for Interrupted {
    type Response = Attachment;
    type Future = BoxFuture<Response<Self::Response>, Status>;
    fn call(&mut self, mut request: Request<Streaming<Frame>>) -> Self::Future {
        let Self(master, trace, fault) = self.clone();
        Box::pin(async move {
            let header = request.get_mut().message().await?.unwrap();
            let chunk = request.get_mut().message().await?.unwrap();
            let (Some(Part::Header(h)), Some(Part::Chunk(c))) = (&header.part, &chunk.part) else {
                panic!("expected a header and a chunk");
            };
            let count = {
                let mut trace = trace.lock().unwrap();
                trace.calls.push((h.clone(), c.clone()));
                trace.calls.len()
            };
            match fault {
                Fault::EarlySuccess => {
                    return Ok(Response::new(Attachment {
                        attachment_id: "uncommitted".into(),
                        name: h.name.clone(),
                        size_bytes: h.size_bytes,
                        sha256: h.sha256.clone(),
                    }));
                }
                Fault::Stall { started, resume } => {
                    started.cancel();
                    resume.cancelled().await;
                    return Err(Status::cancelled("resumed"));
                }
                Fault::InterruptThenLose => (),
            }
            let start = tokio_stream::iter([Ok(header), Ok(chunk)]);
            if count == 1 {
                let lost = tokio_stream::iter([Err(Status::unavailable("stream interrupted"))]);
                return master
                    .upload_attachment(request.map(|_| start.chain(lost)))
                    .await;
            }
            let reply = master
                .upload_attachment(request.map(|tail| start.chain(tail)))
                .await?;
            if count == 2 {
                trace.lock().unwrap().lost = Some(reply.into_inner());
                return Err(Status::unavailable("reply lost"));
            }
            Ok(reply)
        })
    }
}

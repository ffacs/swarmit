#![allow(dead_code)]
use std::time::Duration;
use swarmit::service::{GrpcClient, Master, grpc_client};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

pub type Client = GrpcClient;

pub struct Running {
    pub client: Client,
    pub endpoint: String,
    pub raw_endpoint: String,
    ssh_handle: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
    pub stop: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Running {
    pub async fn start(server: Master) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ssh = format!("ssh://{}", listener.local_addr().unwrap());
        let raw = server.clone();
        let mut running = Self::launch(move |listener, stop| {
            let service = raw.with_shutdown(stop.clone()).grpc_service();
            let fixture = tonic::service::interceptor::InterceptedService::new(
                service,
                |mut req: tonic::Request<()>| {
                    if let Some(id) = req
                        .metadata()
                        .get("test-identity")
                        .and_then(|id| id.to_str().ok())
                    {
                        let identity = crate::support::credential(id);
                        req.extensions_mut().insert(identity);
                    }
                    Ok(req)
                },
            );
            tonic::transport::Server::builder()
                .add_service(fixture)
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    stop.cancelled_owned(),
                )
        })
        .await;
        running.endpoint = ssh;
        running.ssh_handle = Some(tokio::spawn(swarmit::ssh::serve(
            listener,
            crate::support::key("host"),
            server,
            None,
            running.stop.clone(),
        )));
        running
    }
    pub async fn channel(&self, who: &str) -> Channel {
        if self.ssh_handle.is_none() {
            return Channel::from_shared(self.endpoint.clone())
                .unwrap()
                .connect()
                .await
                .unwrap();
        }
        swarmit::ssh::Target::new(
            self.endpoint.trim_start_matches("ssh://").to_owned(),
            crate::support::key(who),
            crate::support::credential("host").sha256().to_owned(),
        )
        .unwrap()
        .connect()
        .await
        .unwrap()
    }

    pub async fn launch<F>(serve: impl FnOnce(TcpListener, CancellationToken) -> F) -> Self
    where
        F: Future<Output = Result<(), tonic::transport::Error>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let handle = tokio::spawn(serve(listener, stop.clone()));
        let channel = Channel::from_shared(endpoint.clone())
            .unwrap()
            .connect_timeout(Duration::from_secs(5))
            .connect()
            .await
            .unwrap();
        Self {
            raw_endpoint: endpoint.clone(),
            ssh_handle: None,
            client: grpc_client(channel),
            endpoint,
            stop,
            handle,
        }
    }

    pub async fn close(self) {
        self.stop.cancel();
        if let Some(job) = self.ssh_handle {
            job.await.unwrap().unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), self.handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

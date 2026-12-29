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
    pub stop: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Running {
    pub async fn start(server: Master) -> Self {
        Self::launch(|listener, stop| server.serve_grpc(listener, stop)).await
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
            client: grpc_client(channel),
            endpoint,
            stop,
            handle,
        }
    }

    pub async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

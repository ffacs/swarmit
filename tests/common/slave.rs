#![allow(dead_code)]
use crate::grpc::Running;
use swarmit::{
    service::{Client, DEFAULT_RESPONSE_BYTES},
    slave::{Lease, Remote},
    store::Claim,
};
use tonic::transport::Channel;

pub async fn remote(live: &Running, who: &str) -> Remote {
    let channel = Channel::from_shared(live.endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let client = Client::new(channel, DEFAULT_RESPONSE_BYTES, &format!("test-{who}")).unwrap();
    Remote::new("survey", client).unwrap()
}

pub async fn take(remote: &Remote, key: &str) -> Lease {
    match remote.claim(key).await.unwrap() {
        Claim::Assigned(lease) => *lease,
        other => panic!("expected lease, got {other:?}"),
    }
}

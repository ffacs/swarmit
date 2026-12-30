#![allow(dead_code)]
use crate::grpc::Running;
use swarmit::{
    service::{Client, DEFAULT_RESPONSE_BYTES},
    slave::{Lease, Remote},
    store::Claim,
};

pub async fn remote(live: &Running, who: &str) -> Remote {
    let client = Client::new(live.channel(who).await, DEFAULT_RESPONSE_BYTES);
    Remote::new("survey", client).unwrap()
}

pub async fn take(remote: &Remote, key: &str) -> Lease {
    match remote.claim(key).await.unwrap() {
        Claim::Assigned(lease) => *lease,
        other => panic!("expected lease, got {other:?}"),
    }
}

//! Authenticated gRPC handlers. Transport fields never choose a caller.
//! The same gateway and Store operations are available to the Web UI.
use std::{num::NonZeroU16, sync::Arc};
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status, metadata::MetadataMap};

use crate::{
    access::{AccessError, Authorized, Credential, Gateway},
    rpc,
    store::{self, Role},
};

mod client;
mod delivery;
mod error;
mod leases;
mod requirements;
mod tasks;
mod transfer;
mod transport;

pub use client::{Client, Reply, retryable};
pub use error::rejection;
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
}

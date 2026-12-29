//! Authenticated gRPC handlers. Transport fields never choose a caller.
//! The same gateway and Store operations are available to the Web UI.
use tonic::{Request, Response, Status, metadata::MetadataMap};

use crate::{
    access::{AccessError, Authorized, Credential, Gateway},
    rpc,
    store::{self, Role},
};

mod error;
mod leases;
mod requirements;
mod tasks;

pub use error::rejection;

#[derive(Clone)]
pub struct Master {
    gateway: Gateway,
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
        Self { gateway }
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

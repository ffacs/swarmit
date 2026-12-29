//! Authenticated gRPC handlers. Transport fields never choose a caller.
//! The same gateway and Store operations are available to the Web UI.
use tonic::{Request, Response, Status, metadata::MetadataMap};

use crate::{
    access::{AccessError, Authorized, Credential, Gateway},
    rpc,
    store::{self, Role},
};

mod error;
mod requirements;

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

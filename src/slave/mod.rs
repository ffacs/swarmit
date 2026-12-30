//! One enrolled Slave works in one project and holds at most one live lease.
//! Only the Master interprets wall-clock time. All local timers are monotonic.
use thiserror::Error;
use tonic::Status;

use crate::{rpc, service, store};

mod assignment;
mod attempt;
mod cycle;
mod delivery;
mod download;
mod execute;
mod heartbeat;
mod leases;
mod prepare;
mod stage;
mod transfer;
mod upload;
mod workspace;
pub use delivery::Submission;
pub use execute::Runner;
pub use heartbeat::Heartbeat;
pub use leases::{Lease, Renewal};
pub use prepare::Prepared;
pub use upload::Upload;
pub use workspace::Workspace;

#[derive(Debug, Error)]
pub enum Error {
    #[error("a project ID is required")]
    MissingProject,
    #[error("the lease is no longer usable")]
    LeaseLost,
    #[error("Slave operation cancelled")]
    Cancelled,
    #[error("invalid Master response ({0})")]
    InvalidReply(&'static str),
    #[error("cannot prepare delivery ({0})")]
    InvalidDelivery(&'static str),
    #[error("attempt workspace has been moved or replaced")]
    WorkspaceChanged,
    #[error("missing or invalid output in the attempt workspace")]
    InvalidOutput,
    #[error("attachment download failed size or digest verification")]
    CorruptInput,
    #[error("this assignment requires shared artifact storage")]
    MissingShared,
    #[error("shared artifact operation failed: {0}")]
    Artifact(#[source] crate::artifact::Error),
    #[error("agent invocation failed: {0}")]
    Agent(#[from] crate::agent::AgentError),
    #[error("workspace I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Master request failed with {0}")]
    Rpc(#[source] Status),
    #[error("delivery {} remains unconfirmed", .submission.request_id())]
    Unconfirmed {
        submission: Box<Submission>,
        #[source]
        cause: Box<Error>,
    },
    #[error("Slave background task stopped unexpectedly")]
    Stopped,
}

impl Error {
    fn lost_authority(&self) -> bool {
        match self {
            Self::LeaseLost => true,
            Self::Rpc(status) => matches!(
                status.code(),
                tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
            ),
            _ => false,
        }
    }
}

impl From<crate::artifact::Error> for Error {
    fn from(error: crate::artifact::Error) -> Self {
        match error {
            crate::artifact::Error::Cancelled => Self::Cancelled,
            other => Self::Artifact(other),
        }
    }
}

impl From<Status> for Error {
    fn from(status: Status) -> Self {
        if service::rejection(&status).is_some_and(|r| r.code == store::Rejection::LeaseLost.code())
        {
            Self::LeaseLost
        } else {
            Self::Rpc(status)
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone)]
pub struct Remote {
    project: String,
    client: service::Client,
    instance: uuid::Uuid,
    capabilities: Vec<String>,
}

impl Remote {
    pub fn new(project: impl Into<String>, client: service::Client) -> Result<Self> {
        let project = project.into();
        if project.trim().is_empty() {
            return Err(Error::MissingProject);
        }
        Ok(Self {
            project,
            client,
            instance: uuid::Uuid::new_v4(),
            capabilities: Vec::new(),
        })
    }

    pub fn with_capabilities(mut self, capabilities: Vec<String>) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub fn project(&self) -> &str {
        &self.project
    }
}

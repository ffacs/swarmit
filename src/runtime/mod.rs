//! Project background tasks. The dedicated writer owns each reservation.
//! A driver holds its agent and finalizes the ticket before shutting down.
use std::sync::Arc;
use thiserror::Error;
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;

use crate::{
    agent::{Agent, AgentError, AgentRequest, AgentResult},
    writer::WriterError,
};

mod maintenance;
mod planner;
pub use maintenance::start_maintainer;
pub use planner::start_planner;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("maintenance period must be positive and fit the monotonic clock")]
    InvalidPeriod,
    #[error(transparent)]
    Writer(#[from] WriterError),
    #[error("project background task failed: {0}")]
    Task(#[from] JoinError),
}

type Result<T> = std::result::Result<T, RuntimeError>;

/// A process receives an empty working directory per invocation. Construct
/// large contexts and remove workspaces away from the writer and async pool.
/// An agent panic must also have a normal ticket finalization path.
async fn invoke<A: Agent>(
    agent: Arc<A>,
    build: impl FnOnce() -> std::result::Result<AgentRequest, AgentError> + Send + 'static,
    cancel: CancellationToken,
) -> std::result::Result<AgentResult, String> {
    tokio::spawn(async move {
        if cancel.is_cancelled() {
            return Err("agent invocation cancelled".into());
        }
        let mut prepare = tokio::task::spawn_blocking(move || {
            let request = build().map_err(|e| e.to_string())?;
            let directory = tempfile::Builder::new()
                .prefix("swarmit-")
                .tempdir()
                .map_err(|e| format!("could not create agent workspace: {e}"))?;
            Ok::<_, String>((request, directory))
        });
        let (request, directory) = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                prepare.abort();
                return Err("agent invocation cancelled".into());
            }
            result = &mut prepare => result.map_err(|_| "could not prepare agent request")??,
        };
        // Never race an active process against a dropped invocation. Its
        // supervisor must observe cancellation and finish reaping first.
        let response = if cancel.is_cancelled() {
            Err("agent invocation cancelled".into())
        } else {
            agent
                .invoke(request, directory.path(), &cancel)
                .await
                .map_err(|error| error.to_string())
        };
        let cleanup = tokio::task::spawn_blocking(move || {
            if directory.close().is_err() {
                tracing::warn!("failed to remove temporary agent directory");
            }
        });
        // Cleanup owns the unique path and has no further state effects.
        // Let it finish independently if a full pool would delay shutdown.
        tokio::select! {
            _ = cleanup => (),
            _ = cancel.cancelled() => (),
        }
        response
    })
    .await
    .map_err(|_| "agent invocation stopped unexpectedly".to_owned())?
}

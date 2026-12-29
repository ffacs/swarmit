#![allow(dead_code)]

use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use swarmit::{
    agent::{Agent, AgentError, AgentRequest, AgentResult},
    process::ProcessError,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

pub struct Invocation {
    pub request: AgentRequest,
    pub path: PathBuf,
    pub cancel: CancellationToken,
    response: oneshot::Sender<std::result::Result<AgentResult, AgentError>>,
}

impl Invocation {
    pub fn send(self, result: AgentResult) {
        self.response.send(Ok(result)).unwrap();
    }
    pub fn fail(self) {
        self.response
            .send(Err(AgentError::Process(ProcessError::Timeout)))
            .unwrap();
    }
}

pub struct FakeAgent(mpsc::UnboundedSender<Invocation>);
pub struct Calls(mpsc::UnboundedReceiver<Invocation>);

pub fn agent() -> (FakeAgent, Calls) {
    let (tx, rx) = mpsc::unbounded_channel();
    (FakeAgent(tx), Calls(rx))
}

impl Calls {
    pub async fn next(&mut self) -> Invocation {
        tokio::time::timeout(Duration::from_secs(6), self.0.recv())
            .await
            .expect("agent should start")
            .expect("agent is still running")
    }

    pub fn none(&mut self) -> bool {
        self.0.try_recv().is_err()
    }
}

impl Agent for FakeAgent {
    async fn invoke(
        &self,
        request: AgentRequest,
        workspace: &Path,
        cancel: &CancellationToken,
    ) -> std::result::Result<AgentResult, AgentError> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send(Invocation {
                request,
                path: workspace.to_owned(),
                cancel: cancel.clone(),
                response: tx,
            })
            .unwrap();
        tokio::select! {
            _ = cancel.cancelled() => Err(AgentError::Process(ProcessError::Cancelled)),
            outcome = rx => outcome.map_err(|_|AgentError::Stopped)?,
        }
    }
}

//! Run one stateless Worker through result preparation. Delivery is a
//! separate operation: retries must reuse the submission, never rerun a
//! process merely because the Master lost a reply.
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use tokio_util::sync::CancellationToken;

use super::{
    transfer::{active, blocking},
    *,
};
use crate::{
    agent::{Agent, AgentRequest, AgentResult},
    artifact::Shared,
    store::{Assignment, Outcome},
};

pub struct Runner<A> {
    pub(super) remote: Remote,
    agent: Arc<A>,
    pub(super) scratch: PathBuf,
    shared: Option<Shared>,
    git_metadata: bool,
    caches: BTreeMap<String, String>,
    stage_ignore: Vec<String>,
}

impl<A: Agent> Runner<A> {
    pub fn new(
        remote: Remote,
        agent: A,
        scratch: impl Into<PathBuf>,
        shared: Option<Shared>,
    ) -> Self {
        Self {
            remote,
            agent: Arc::new(agent),
            scratch: scratch.into(),
            shared,
            git_metadata: false,
            caches: BTreeMap::new(),
            stage_ignore: Vec::new(),
        }
    }

    pub fn with_git_metadata(mut self, enabled: bool) -> Self {
        self.git_metadata = enabled;
        self
    }

    pub fn with_caches(mut self, caches: BTreeMap<String, String>) -> Self {
        self.caches = caches;
        self
    }

    pub fn with_stage_ignore(mut self, patterns: Vec<String>) -> Self {
        self.stage_ignore = patterns;
        self
    }

    /// Use the token from a live heartbeat, and keep renewing through
    /// delivery. A local execution error has not sent a DeliverTask RPC.
    /// Explicit cancellation waits for process termination and cleanup.
    pub async fn execute(
        &self,
        task: Arc<Assignment>,
        cancel: &CancellationToken,
    ) -> Result<Submission> {
        self.execute_with_progress(task, None, cancel).await
    }

    pub(super) async fn execute_with_progress(
        &self,
        task: Arc<Assignment>,
        progress_file: Option<PathBuf>,
        cancel: &CancellationToken,
    ) -> Result<Submission> {
        active(cancel)?;
        let remote = self.remote.clone();
        let shared = self.shared.clone();
        let scratch = self.scratch.clone();
        let agent = self.agent.clone();
        let git_metadata = self.git_metadata;
        let caches = self.caches.clone();
        let stage_ignore = self.stage_ignore.clone();
        let stop = cancel.child_token();
        let _guard = stop.clone().drop_guard();
        // The supervisor retains the working directory while the process
        // is being reaped, even if the caller drops the execute future.
        let result = tokio::spawn(async move {
            let (work, mut request) = remote
                .prepare_inputs_with_options(
                    task.clone(),
                    &scratch,
                    shared,
                    git_metadata,
                    stage_ignore,
                    &stop,
                )
                .await?;
            request.progress_file = progress_file;
            request.extra_env = caches;
            let project = remote.project.clone();
            let result = work.collect(remote, agent, request, &stop).await;
            if let Err(error) = work.close().await {
                tracing::warn!(
                    project_id = project,
                    task_id = %task.binding.task_id,
                    %error,
                    "Worker workspace cleanup failed"
                );
            }
            result
        })
        .await
        .unwrap_or(Err(Error::Stopped));
        // Cancellation during cleanup supersedes local faults, but never
        // hide an explicit denial from the Master.
        if !result.as_ref().is_err_and(|error| error.lost_authority()) {
            active(cancel)?;
        }
        result
    }
}

impl Prepared {
    async fn collect<A: Agent>(
        &self,
        remote: Remote,
        agent: Arc<A>,
        request: AgentRequest,
        cancel: &CancellationToken,
    ) -> Result<Submission> {
        active(cancel)?;
        let path = self.path().to_owned();
        let stop = cancel.clone();
        // A panicking Agent implementation should still take the normal
        // cleanup path. Never race this join against cancellation.
        let reply = tokio::spawn(async move {
            active(&stop)?;
            Ok::<_, Error>(agent.invoke(request, &path, &stop).await?)
        })
        .await;
        active(cancel)?;
        let AgentResult::Worker(result) = reply.map_err(|_| Error::Stopped)?? else {
            return Err(Error::InvalidDelivery("expected a Worker response"));
        };

        let (files, artifacts) = if matches!(result.outcome, Outcome::Success { .. }) {
            let files = remote
                .upload_outputs(
                    &self.task.binding,
                    self.workspace.clone(),
                    &result.files,
                    cancel,
                )
                .await?;
            let changes = self.stage_artifacts(result.artifacts, cancel).await?;
            (files, changes)
        } else {
            if !result.files.is_empty() || !result.artifacts.is_empty() {
                return Err(Error::InvalidDelivery(
                    "only success can publish files or revisions",
                ));
            }
            (vec![], vec![])
        };
        active(cancel)?;
        let task = self.task.clone();
        let id = uuid::Uuid::new_v4().to_string();
        blocking(move || {
            remote.delivery_with_diagnostics(
                &id,
                &task,
                result.outcome,
                files,
                artifacts,
                result.diagnostics,
            )
        })
        .await
    }
}

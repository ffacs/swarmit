//! Prepare the Worker context and its private inputs as one operation.
//! Only the Slave retains the assignment, locations, and local path mapping.
use std::{path::Path, sync::Arc};

use tokio_util::sync::CancellationToken;

use super::{
    transfer::{active, blocking},
    *,
};
use crate::{
    agent::{AgentRequest, LocalInputs},
    artifact::Shared,
};
use store::{Access, ArtifactKind, Assignment, allows};

pub struct Prepared {
    pub(super) project: String,
    pub(super) task: Arc<Assignment>,
    pub(super) workspace: Arc<Workspace>,
    pub(super) shared: Option<Shared>,
    pub(super) local: LocalInputs,
    pub(super) git_metadata: bool,
    pub(super) stage_ignore: Vec<String>,
}

impl Remote {
    /// Accept only a validated claim. The caller supplies a trusted scratch
    /// parent, an optional configured mount, and the live heartbeat token.
    pub async fn prepare_inputs(
        &self,
        task: Arc<Assignment>,
        scratch: &Path,
        shared: Option<Shared>,
        cancel: &CancellationToken,
    ) -> Result<(Prepared, AgentRequest)> {
        self.prepare_inputs_with_options(task, scratch, shared, false, Vec::new(), cancel)
            .await
    }

    pub(super) async fn prepare_inputs_with_options(
        &self,
        task: Arc<Assignment>,
        scratch: &Path,
        shared: Option<Shared>,
        git_metadata: bool,
        stage_ignore: Vec<String>,
        cancel: &CancellationToken,
    ) -> Result<(Prepared, AgentRequest)> {
        active(cancel)?;
        let shared = if task.artifacts.is_empty() {
            None
        } else {
            Some(shared.ok_or(Error::MissingShared)?)
        };
        let parent = scratch.to_owned();
        let (workspace, shared) = blocking(move || {
            if let Some(storage) = &shared {
                storage.check_root()?;
            }
            Ok((Arc::new(Workspace::create(parent)?), shared))
        })
        .await?;
        let step = cancel.child_token();
        let download_stop = step.clone();
        let checkout_stop = step.clone();
        let project = self.project.clone();
        let checkout_ws = workspace.clone();
        let checkout_task = task.clone();
        let checkout_shared = shared.clone();

        let (attachments, checked_out) = tokio::join!(
            async {
                let res = self
                    .download_inputs(&task, workspace.clone(), &download_stop)
                    .await;
                if res.is_err() {
                    download_stop.cancel();
                }
                res
            },
            async {
                let stop = checkout_stop.clone();
                let res = blocking(move || {
                    active(&stop)?;
                    let mut prepared = Prepared {
                        project,
                        task: checkout_task,
                        workspace: checkout_ws,
                        shared: checkout_shared,
                        local: LocalInputs::default(),
                        git_metadata,
                        stage_ignore,
                    };
                    prepared.checkout(&stop)?;
                    Ok(prepared)
                })
                .await;
                if res.is_err() {
                    checkout_stop.cancel();
                }
                res
            }
        );

        let signal = cancel.clone();
        // On any error, including a failed download or checkout, drop the
        // entire workspace on the blocking pool before reporting the failure.
        blocking(move || {
            let _workspace = workspace;
            let (attachments, mut prepared) = match (attachments, checked_out) {
                (Ok(attachments), Ok(prepared)) => (attachments, prepared),
                (Err(Error::Cancelled), Err(err)) if !signal.is_cancelled() => return Err(err),
                (Err(err), _) | (_, Err(err)) => return Err(err),
            };
            prepared.local.attachments = attachments;
            active(&signal)?;
            let request = AgentRequest::worker(&prepared.project, &prepared.task, &prepared.local)?;
            active(&signal)?;
            Ok((prepared, request))
        })
        .await
    }
}

impl Prepared {
    /// Working directory for the single Worker invocation.
    pub fn path(&self) -> &Path {
        self.workspace.path()
    }

    pub async fn close(self) -> Result<()> {
        blocking(move || {
            Arc::try_unwrap(self.workspace)
                .map_err(|_| Error::Stopped)?
                .close()
        })
        .await
    }

    fn checkout(&mut self, cancel: &CancellationToken) -> Result<()> {
        self.workspace.check()?;
        if self.task.artifacts.is_empty() {
            return Ok(());
        }
        let shared = self.shared.as_ref().ok_or(Error::MissingShared)?;
        shared.check_root()?;
        let scope = &self.task.scope;
        for (index, pin) in self.task.artifacts.iter().enumerate() {
            active(cancel)?;
            let name = match pin.kind {
                ArtifactKind::File => {
                    let readable = allows(scope, &pin.id, Access::Read, None);
                    let writable = allows(scope, &pin.id, Access::Write, None);
                    if !readable && !writable {
                        return Err(Error::InvalidReply("unassigned file"));
                    }
                    // A write grant alone must never expose the old bytes.
                    // A null base represents absence, not a zero-byte file.
                    let name = file_workspace_name(&pin.id, index);
                    if readable && pin.base_revision.is_some() {
                        let destination = self.path().join(&name);
                        shared.checkout_file(&self.project, pin, &destination, writable, cancel)?;
                    }
                    name
                }
                ArtifactKind::Git => {
                    let checkout = shared.checkout_git_with_metadata(
                        &self.project,
                        pin,
                        scope,
                        self.path(),
                        self.git_metadata,
                        cancel,
                    )?;
                    let name = checkout
                        .path()
                        .file_name()
                        .and_then(|s| s.to_str())
                        .ok_or(Error::WorkspaceChanged)?
                        .to_owned();
                    // The enclosing Workspace owns cleanup through staging.
                    let _ = checkout.keep();
                    name
                }
            };
            if self.local.artifacts.insert(pin.id.clone(), name).is_some() {
                return Err(Error::InvalidReply("duplicate artifact"));
            }
        }
        shared.check_root()?;
        self.workspace.check()
    }
}

fn file_workspace_name(id: &str, index: usize) -> String {
    let mut slug: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(32)
        .collect();
    slug = slug.trim_matches('_').to_owned();
    if slug.is_empty() {
        format!("file-{index}")
    } else {
        format!("file-{slug}-{index}")
    }
}

//! A Worker selects opaque artifact IDs. Only the Slave knows the local
//! paths and published bases. The Master verifies and publishes at delivery.
use std::collections::{HashMap, HashSet};

use tokio_util::sync::CancellationToken;

use super::{
    transfer::{active, blocking},
    *,
};
use store::{Access, ArtifactChange, ArtifactKind};

impl Prepared {
    /// After the Worker exits, stage only the selected, actual changes.
    /// Preserve their order for the delivery fingerprint. Staging itself
    /// advances neither the project's snapshot nor a Git branch.
    pub async fn stage_artifacts(
        &self,
        ids: Vec<String>,
        cancel: &CancellationToken,
    ) -> Result<Vec<ArtifactChange>> {
        active(cancel)?;
        if ids.is_empty() {
            return Ok(vec![]);
        }
        if ids.len() > self.local.artifacts.len() {
            return Err(Error::InvalidDelivery("too many selected artifacts"));
        }
        let mut selection = Vec::with_capacity(ids.len());
        for id in ids {
            if !selection.is_empty() && selection.len().is_multiple_of(256) {
                tokio::task::yield_now().await;
                active(cancel)?;
            }
            let relative = self
                .local
                .artifacts
                .get(&id)
                .ok_or(Error::InvalidDelivery("unassigned artifact"))?;
            selection.push((id, relative.clone()));
        }
        let project = self.project.clone();
        let task = self.task.clone();
        let workspace = self.workspace.clone();
        let shared = self.shared.clone().ok_or(Error::MissingShared)?;
        let git_metadata = self.git_metadata;
        let stage_ignore = self.stage_ignore.clone();
        let signal = cancel.clone();
        blocking(move || {
            active(&signal)?;
            // Check the full selection before creating immutable objects.
            let mut pins: HashMap<_, _> = task
                .artifacts
                .iter()
                .map(|pin| (pin.id.as_str(), pin))
                .collect();
            let writable: HashSet<_> = task
                .scope
                .iter()
                .filter(|g| g.access == Access::Write)
                .map(|g| g.id.as_str())
                .collect();
            let mut checked = Vec::new();
            for (id, path) in selection {
                active(&signal)?;
                let pin = pins
                    .remove(id.as_str())
                    .ok_or(Error::InvalidDelivery("duplicate artifact"))?;
                if !writable.contains(id.as_str()) {
                    return Err(Error::InvalidDelivery("read-only artifact"));
                }
                checked.push((pin, path));
            }

            let mut changes = Vec::new();
            shared.check_root()?;
            // Catch missing or substituted outputs before creating any
            // objects. Keep descriptor use bounded even for a long list.
            for (pin, path) in &checked {
                active(&signal)?;
                match pin.kind {
                    ArtifactKind::File => drop(workspace.open_output(path)?),
                    ArtifactKind::Git => workspace.check_checkout(path)?,
                }
            }
            for (pin, path) in checked {
                active(&signal)?;
                workspace.check()?;
                let change = match pin.kind {
                    ArtifactKind::File => {
                        let file = workspace.open_output(&path)?;
                        shared.stage_file(&project, pin, file, &signal)?
                    }
                    ArtifactKind::Git => shared.stage_git_with_options(
                        &project,
                        pin,
                        &task.scope,
                        &workspace.path().join(path),
                        git_metadata,
                        &stage_ignore,
                        &signal,
                    )?,
                };
                if let Some(change) = change {
                    changes.push(change);
                }
            }
            shared.check_root()?;
            workspace.check()?;
            active(&signal)?;
            Ok(changes)
        })
        .await
    }
}

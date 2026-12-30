//! Validate staged revision metadata before mutating the integration head.
//! The storage adapter verifies file contents and Git diffs outside the writer.
use std::collections::HashSet;

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactChange {
    pub id: String,
    pub base_revision: Option<String>,
    pub result_revision: String,
    pub uri: String,
    /// Changed paths in a Git revision, including the old side of a rename.
    #[serde(default)]
    pub paths: Vec<String>,
}

pub(super) enum Integration {
    Published {
        snapshot: String,
        changes: Vec<ArtifactChange>,
    },
    Conflict(String),
}

/// Return the authoritative scope and one pin per change, in request order.
pub(super) fn validate_changes<'a>(
    db: &Connection,
    project: &str,
    binding: &Binding,
    pins: &'a [PinnedArtifact],
    extras: &DeliveryExtras,
) -> Result<(Vec<Grant>, Vec<&'a PinnedArtifact>)> {
    let scope: Vec<u8> = db.query_row(
        "SELECT scope FROM tasks WHERE project_id=?1 AND task_id=?2",
        [project, &binding.task_id],
        |r| r.get(0),
    )?;
    let scope: Vec<Grant> = serde_json::from_slice(&scope)?;
    let pinned: HashMap<_, _> = pins.iter().map(|pin| (&pin.id, pin)).collect();
    let mut changed = HashSet::new();
    let mut matched = Vec::new();
    for change in &extras.artifacts {
        let pin = *pinned.get(&change.id).ok_or(Rejection::InvalidScope)?;
        if !changed.insert(&change.id) {
            return Err(Rejection::InvalidRevision.into());
        }
        validate(pin, change, &scope)?;
        matched.push(pin);
    }
    Ok((scope, matched))
}

pub(super) fn integrate(
    db: &Connection,
    shared: Option<&Shared>,
    project: &str,
    binding: &Binding,
    pins: &[PinnedArtifact],
    extras: &DeliveryExtras,
) -> Result<Integration> {
    if extras.artifacts.is_empty() {
        return Ok(Integration::Published {
            snapshot: artifacts::head(db, project)?,
            changes: Vec::new(),
        });
    }
    let (scope, matched) = validate_changes(db, project, binding, pins, extras)?;
    // Only a real race on a valid write consumes a retry. Reject invalid
    // metadata or claims of authority without ending the live lease.
    let mut current =
        db.prepare_cached("SELECT revision FROM artifacts WHERE project_id=?1 AND artifact_id=?2")?;
    let mut conflict = None;
    let mut pending_merges: Vec<(usize, &PinnedArtifact, String)> = Vec::new();
    let mut updates = Vec::with_capacity(extras.artifacts.len());
    let mut published = extras.artifacts.clone();
    for (idx, (change, pin)) in extras.artifacts.iter().zip(matched).enumerate() {
        let revision: Option<String> = current.query_row([project, &change.id], |r| r.get(0))?;
        let stale = revision != change.base_revision;
        if stale {
            if pin.kind == ArtifactKind::Git
                && shared.is_some()
                && let Some(head_rev) = revision
            {
                pending_merges.push((idx, pin, head_rev));
            } else {
                conflict.get_or_insert(&change.id);
            }
        }
        if pin.kind == ArtifactKind::File {
            // A competing writer may have just established a new mapping.
            // A stale write must respect only mappings known at claim time.
            let through = if stale {
                extras.snapshot_id.as_deref()
            } else {
                None
            };
            check_file_history(db, project, change, through)?;
        }
        updates.push(Artifact {
            id: change.id.clone(),
            kind: pin.kind,
            revision: Some(change.result_revision.clone()),
            uri: Some(change.uri.clone()),
        });
    }
    if let Some(id) = conflict {
        return Ok(Integration::Conflict(format!(
            "Artifact write conflict for {id}"
        )));
    }
    if let Some(shared) = shared {
        let cancel = CancellationToken::new();
        for (idx, pin, head_rev) in pending_merges {
            let change = &extras.artifacts[idx];
            match shared.merge_git_change(project, pin, &scope, change, &head_rev, &cancel)? {
                crate::artifact::GitMerge::Merged(merged_rev) => {
                    updates[idx].revision = Some(merged_rev.clone());
                    published[idx].base_revision = Some(head_rev);
                    published[idx].result_revision = merged_rev;
                }
                crate::artifact::GitMerge::Conflict => {
                    return Ok(Integration::Conflict(format!(
                        "Artifact write conflict for {}",
                        change.id
                    )));
                }
            }
        }
    }
    // Update only the changed entries. A read-only dependency may have
    // advanced since this attempt was assigned. Its original pin is retained.
    for item in &updates {
        db.execute(
            "UPDATE artifacts SET revision=?3,uri=?4 WHERE project_id=?1 AND artifact_id=?2",
            params![project, item.id, item.revision, item.uri],
        )?;
    }
    Ok(Integration::Published {
        snapshot: artifacts::advance(db, project, &updates)?,
        changes: published,
    })
}

fn validate(pin: &PinnedArtifact, change: &ArtifactChange, scope: &[Grant]) -> Result<()> {
    let grant = Grant {
        id: change.id.clone(),
        access: Access::Write,
        paths: change.paths.clone(),
    };
    if (pin.kind == ArtifactKind::File && !change.paths.is_empty())
        || change.paths.iter().any(|path| !tasks::valid_path(path))
        || !tasks::covers(scope, &grant)
    {
        return Err(Rejection::InvalidScope.into());
    }
    if pin.base_revision != change.base_revision {
        return Err(Rejection::WrongSnapshot.into());
    }
    if change.result_revision.trim().is_empty()
        || change.uri.trim().is_empty()
        || change.result_revision.contains('\0')
        || change.uri.contains('\0')
        || Some(&change.result_revision) == change.base_revision.as_ref()
    {
        return Err(Rejection::InvalidRevision.into());
    }
    if pin.kind == ArtifactKind::Git && pin.uri.as_ref() != Some(&change.uri) {
        return Err(Rejection::InvalidRevision.into());
    }
    Ok(())
}

/// A versioned file cannot acquire a new meaning. Reusing an existing
/// revision at the original immutable location is valid (a rollback).
fn check_file_history(
    db: &Connection,
    project: &str,
    change: &ArtifactChange,
    through: Option<&str>,
) -> Result<()> {
    let inconsistent: bool = db.query_row(
        "WITH mismatched AS (
            SELECT project_id,delivery_id FROM artifact_publications
             WHERE project_id=?1 AND artifact_id=?2 AND result_revision=?3 AND uri<>?4
            UNION ALL
            SELECT project_id,delivery_id FROM artifact_publications
             WHERE project_id=?1 AND artifact_id=?2 AND uri=?4 AND result_revision<>?3
         )
         SELECT EXISTS(
            SELECT 1 FROM artifact_sources WHERE project_id=?1 AND artifact_id=?2
             AND ((initial_revision IS ?3) <> (initial_uri IS ?4))
            UNION ALL
            SELECT 1 FROM mismatched p
             JOIN integrated_deliveries d USING(project_id,delivery_id)
             JOIN integration_snapshots s USING(project_id,snapshot_id)
             WHERE (?5 IS NULL OR s.publication_order<=(
                 SELECT publication_order FROM integration_snapshots
                 WHERE project_id=?1 AND snapshot_id=?5
             ))
         )",
        params![
            project,
            change.id,
            change.result_revision,
            change.uri,
            through
        ],
        |r| r.get(0),
    )?;
    if inconsistent {
        return Err(Rejection::InvalidRevision.into());
    }
    Ok(())
}

pub(super) fn record(
    db: &Connection,
    project: &str,
    delivery_id: &str,
    snapshot: &str,
    changes: &[ArtifactChange],
) -> Result<()> {
    db.execute(
        "INSERT INTO integrated_deliveries(project_id,delivery_id,snapshot_id) VALUES (?1,?2,?3)",
        [project, delivery_id, snapshot],
    )?;
    for change in changes {
        db.execute(
            "INSERT INTO artifact_publications(project_id,delivery_id,artifact_id,base_revision,result_revision,uri,paths)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![project,delivery_id,change.id,change.base_revision,change.result_revision,change.uri,
                serde_json::to_vec(&change.paths)?],
        )?;
    }
    Ok(())
}

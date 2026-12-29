//! Verify the revisions needed for new claims and for replays of running
//! assignments. Never scan staged objects or promote them during recovery.
use super::*;
use crate::artifact;

fn check_cancel(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(artifact::Error::Cancelled.into());
    }
    Ok(())
}

impl Store {
    /// Blocking startup check. Call before the Master starts serving requests.
    pub fn enable_shared(&mut self, shared: Shared) -> Result<()> {
        self.enable_shared_with_cancel(shared, &CancellationToken::new())
    }

    pub fn enable_shared_with_cancel(
        &mut self,
        shared: Shared,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if self.shared.is_some() {
            return Err(Error::SharedUnavailable);
        }
        check_cancel(cancel)?;
        shared.check_root()?;
        // The operator may retry a failed check on the same instance after
        // a repair. A previously live assignment can have expired meanwhile.
        for project in self.schedules.keys().cloned().collect::<Vec<_>>() {
            check_cancel(cancel)?;
            self.reclaim_due(&project)?;
        }
        verify_required(&self.db, &shared, cancel, self.observed_at)?;
        self.shared = Some(shared.into());
        Ok(())
    }
}

type Revisions = HashSet<(String, PinnedArtifact)>;

pub(in crate::store) fn check_migration(
    db: &Connection,
    verified: &Revisions,
    cancel: &CancellationToken,
    observed_at: i64,
) -> Result<()> {
    // Reconstructed pins may refer only to material verified before the
    // transaction. No filesystem access is needed for this final check.
    if !required_revisions(db, cancel, observed_at)?.is_subset(verified) {
        return Err(Error::MissingSnapshot);
    }
    Ok(())
}

pub(in crate::store) fn verify_required(
    db: &Connection,
    shared: &Shared,
    cancel: &CancellationToken,
    observed_at: i64,
) -> Result<Revisions> {
    check_cancel(cancel)?;
    shared.check_root()?;
    let needed = required_revisions(db, cancel, observed_at)?;
    for (project, pin) in &needed {
        verify(shared, project, pin, cancel)?;
    }
    shared.check_root()?;
    check_cancel(cancel)?;
    Ok(needed)
}

fn required_revisions(
    db: &Connection,
    cancel: &CancellationToken,
    observed_at: i64,
) -> Result<Revisions> {
    let mut needed = HashSet::new();
    let mut current =
        db.prepare("SELECT project_id,artifact_id,kind,revision,uri FROM current_artifacts")?;
    let mut rows = current.query([])?;
    while let Some(row) = rows.next()? {
        check_cancel(cancel)?;
        needed.insert((
            row.get(0)?,
            PinnedArtifact {
                id: row.get(1)?,
                kind: row.get(2)?,
                base_revision: row.get(3)?,
                uri: row.get(4)?,
            },
        ));
    }
    let mut active = db.prepare(
        "SELECT a.project_id,s.artifacts FROM attempts a
         JOIN attempt_snapshots s USING(project_id,lease_id)
         WHERE a.ended_at IS NULL AND a.expires_at>?1",
    )?;
    let mut rows = active.query([observed_at])?;
    while let Some(row) = rows.next()? {
        check_cancel(cancel)?;
        let project: String = row.get(0)?;
        let pins: Vec<PinnedArtifact> = serde_json::from_slice(&row.get::<_, Vec<u8>>(1)?)?;
        needed.extend(pins.into_iter().map(|pin| (project.clone(), pin)));
    }
    Ok(needed)
}

pub(in crate::store) fn verify_additions(
    db: &Connection,
    shared: &Shared,
    project: &str,
    seeds: &[Artifact],
    cancel: &CancellationToken,
) -> Result<Revisions> {
    validate_sources(project, seeds)?;
    let mut added = Revisions::new();
    check_cancel(cancel)?;
    shared.check_root()?;
    let mut exists = db.prepare(
        "SELECT EXISTS(SELECT 1 FROM artifact_sources WHERE project_id=?1 AND artifact_id=?2)",
    )?;
    for seed in seeds {
        check_cancel(cancel)?;
        // register checks that existing IDs match the original configuration.
        if !exists.query_row([project, &seed.id], |r| r.get::<_, bool>(0))? {
            let pin = PinnedArtifact {
                id: seed.id.clone(),
                kind: seed.kind,
                base_revision: seed.revision.clone(),
                uri: seed.uri.clone(),
            };
            verify(shared, project, &pin, cancel)?;
            added.insert((project.into(), pin));
        }
    }
    check_cancel(cancel)?;
    shared.check_root()?;
    Ok(added)
}

fn verify(
    shared: &Shared,
    project: &str,
    pin: &PinnedArtifact,
    cancel: &CancellationToken,
) -> Result<()> {
    check_cancel(cancel)?;
    match (pin.kind, pin.base_revision.as_deref(), pin.uri.as_deref()) {
        (ArtifactKind::File, None, None) => Ok(()),
        (ArtifactKind::File, Some(rev), Some(uri)) => {
            shared.verify_file(project, &pin.id, rev, uri, cancel)
        }
        // Even an empty Git repository must have its configured bare store.
        (ArtifactKind::Git, rev, Some(uri)) => {
            shared.verify_git(project, &pin.id, rev, uri, cancel)
        }
        _ => Err(artifact::Error::InvalidRevision),
    }
    .map_err(|source| match source {
        artifact::Error::Cancelled => Error::Artifact(source),
        _ => Error::RecoverArtifact {
            project: project.into(),
            id: pin.id.clone(),
            source,
        },
    })
}

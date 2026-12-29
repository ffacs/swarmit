use super::*;

impl Shared {
    /// Reconstruct both trees from stored objects. Do not accept a Slave's
    /// list of changed paths as evidence about what a commit changed.
    pub(in crate::artifact) fn verify_git_change(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        change: &ArtifactChange,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if pin.uri.as_ref() != Some(&change.uri) {
            return Err(Error::InvalidRevision);
        }
        let (repo, base) = self.git_base(project, pin, scope)?;
        let id = retained(&repo, &change.result_revision)?;
        let commit = repo.find_commit(id)?;
        // A merge can introduce unreviewed history even when its final
        // tree looks like an ordinary edit. Each staged revision has just
        // its assigned base, or no parent for a first publication.
        if !commit.parent_ids().eq(base) {
            return Err(Error::InvalidRevision);
        }
        let before = base
            .map(|oid| manifest(&repo, oid, cancel))
            .transpose()?
            .unwrap_or_default();
        let after = manifest(&repo, id, cancel)?;
        let actual = stage::changes(&before, &after, scope, &pin.id, cancel)?;
        if actual.is_empty() || change.paths.len() != actual.len() {
            return Err(Error::InvalidRevision);
        }
        let mut declared: Vec<_> = change.paths.iter().collect();
        declared.sort_unstable();
        if !declared.into_iter().eq(&actual) {
            return Err(Error::InvalidRevision);
        }
        stage::verify_blobs(&repo, &after, &actual, cancel)?;
        active(cancel)
    }
}

//! Automatic disjoint-path Git merge during integration.
//! When two parallel Workers modify non-overlapping paths of the same Git
//! repository, apply the verified Worker diff cleanly onto the current head
//! commit as a 2-parent merge commit instead of discarding the work.
use std::collections::BTreeSet;

use super::*;

impl Shared {
    /// Merge a verified staged Git change onto `current_head` when the paths
    /// modified since `pin.base_revision` on both sides are strictly disjoint
    /// and free of file/directory collisions.
    pub fn merge_git_change(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        change: &ArtifactChange,
        current_head: &str,
        cancel: &CancellationToken,
    ) -> Result<GitMerge> {
        active(cancel)?;
        if pin.kind != ArtifactKind::Git || pin.uri.as_ref() != Some(&change.uri) {
            return Err(Error::InvalidRevision);
        }
        let (repo, base) = self.git_base(project, pin, scope)?;
        let worker_oid = retained(&repo, &change.result_revision)?;
        let head_oid = retained(&repo, current_head)?;

        let worker_diff = verify::diff_trees(&repo, base, worker_oid, scope, &pin.id, cancel)?;
        if worker_diff.is_empty() {
            return Err(Error::InvalidRevision);
        }
        let head_diff = verify::diff_trees_unscoped(&repo, base, head_oid, cancel)?;

        if paths_conflict(&head_diff, &worker_diff) {
            return Ok(GitMerge::Conflict);
        }

        let head_commit = repo.find_commit(head_oid)?;
        let head_tree = head_commit.tree()?;
        if tree_structure_conflicts(&head_tree, &worker_diff) {
            return Ok(GitMerge::Conflict);
        }

        let mut worker_manifest = Manifest::new();
        let mut worker_paths = Vec::with_capacity(worker_diff.len());
        for (path, entry) in &worker_diff {
            worker_paths.push(path.clone());
            if let Some(entry) = entry {
                worker_manifest.insert(path.clone(), *entry);
            }
        }

        let mut directories = BTreeSet::new();
        let merged_tree_oid = match stage::write_tree_incremental(
            &repo,
            &head_tree,
            &worker_manifest,
            &worker_paths,
            &mut directories,
            cancel,
        ) {
            Ok(oid) => oid,
            Err(Error::InvalidTree) => return Ok(GitMerge::Conflict),
            Err(other) => return Err(other),
        };

        let worker_commit = repo.find_commit(worker_oid)?;
        let author = git2::Signature::now("Swarmit", "worker@swarmit.invalid")?;
        let message = format!("Swarmit auto-merged revision {}", uuid::Uuid::new_v4());
        active(cancel)?;
        let merged_oid = repo.commit(
            None,
            &author,
            &author,
            &message,
            &repo.find_tree(merged_tree_oid)?,
            &[&head_commit, &worker_commit],
        )?;

        // Confirm the merged commit applies strictly the Worker's verified diff
        // on top of head_oid without dropping or altering any concurrent edit.
        let verified_diff =
            verify::diff_trees(&repo, Some(head_oid), merged_oid, scope, &pin.id, cancel)?;
        if verified_diff != worker_diff {
            return Ok(GitMerge::Conflict);
        }

        directories.insert(merged_oid.as_bytes()[0]);
        let objects = repo.path().join("objects");
        for prefix in directories {
            active(cancel)?;
            let dir = objects.join(format!("{prefix:02x}"));
            if dir.try_exists()? {
                sync_dir(&dir)?;
            }
        }
        sync_dir(&objects)?;
        active(cancel)?;
        repo.reference(
            &reference(merged_oid),
            merged_oid,
            false,
            "retain auto-merged revision",
        )?;
        #[cfg(unix)]
        regular(&repo.path().join(reference(merged_oid)))?.sync_all()?;
        for dir in ["refs/swarmit/revisions", "refs/swarmit", "refs"] {
            sync_dir(&repo.path().join(dir))?;
        }
        self.check_root()?;
        active(cancel)?;
        Ok(GitMerge::Merged(merged_oid.to_string()))
    }
}

fn paths_conflict<V1, V2>(a: &BTreeMap<String, V1>, b: &BTreeMap<String, V2>) -> bool {
    for path in b.keys() {
        if a.contains_key(path) {
            return true;
        }
        // Check if any proper ancestor of `path` was modified as a file in `a`.
        for (pos, _) in path.match_indices('/') {
            if a.contains_key(&path[..pos]) {
                return true;
            }
        }
        // Check if `a` has any descendant under `path/`.
        let prefix = format!("{path}/");
        if a.range(prefix.clone()..)
            .next()
            .is_some_and(|(k, _)| k.starts_with(&prefix))
        {
            return true;
        }
    }
    false
}

fn tree_structure_conflicts(
    head_tree: &git2::Tree<'_>,
    worker_diff: &BTreeMap<String, Option<Entry>>,
) -> bool {
    for (path, entry) in worker_diff {
        // Every proper ancestor directory must either be absent or be a Tree.
        for (pos, _) in path.match_indices('/') {
            if let Ok(existing) = head_tree.get_path(Path::new(&path[..pos]))
                && existing.kind() != Some(git2::ObjectType::Tree)
            {
                return true;
            }
        }
        // Adding/updating a file cannot replace an existing directory tree,
        // and deleting a file cannot delete a directory tree.
        if let Ok(existing) = head_tree.get_path(Path::new(path))
            && existing.kind() == Some(git2::ObjectType::Tree)
        {
            return true;
        }
        let _ = entry;
    }
    false
}

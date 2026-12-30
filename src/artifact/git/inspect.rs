//! Administrator remote inspection of Git artifact files and unified diffs.
use std::collections::BTreeSet;

use super::*;

impl Shared {
    /// Read a bounded preview of one file from a retained Git artifact revision.
    #[allow(clippy::too_many_arguments)]
    pub fn read_git_file(
        &self,
        project: &str,
        id: &str,
        revision: &str,
        location: &str,
        rel_path: &str,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<ArtifactFilePreview> {
        active(cancel)?;
        if !valid_path(rel_path) {
            return Err(Error::InvalidScope);
        }
        let repo = self.repository(project, id, location)?;
        let commit_oid = retained(&repo, revision)?;
        let tree = repo.find_commit(commit_oid)?.tree()?;
        let entry = tree.get_path(Path::new(rel_path)).map_err(|e| {
            if e.code() == git2::ErrorCode::NotFound {
                Error::MissingRevision
            } else {
                Error::from(e)
            }
        })?;
        if entry.kind() != Some(git2::ObjectType::Blob) {
            return Err(Error::InvalidFile);
        }
        let blob = repo.find_blob(entry.id())?;
        let bytes = blob.content();
        let total = bytes.len() as u64;
        let slice = &bytes[..bytes.len().min(max_bytes)];
        self.check_root()?;
        active(cancel)?;
        Ok(classify_preview(slice, total))
    }

    /// Compute a bounded unified diff between two retained Git revisions.
    #[allow(clippy::too_many_arguments)]
    pub fn diff_git_revisions(
        &self,
        project: &str,
        id: &str,
        location: &str,
        base_revision: Option<&str>,
        target_revision: &str,
        paths: &[String],
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<ArtifactDiff> {
        active(cancel)?;
        if paths.iter().any(|p| !valid_path(p)) {
            return Err(Error::InvalidScope);
        }
        let repo = self.repository(project, id, location)?;
        let base_tree = match base_revision {
            Some(rev) => Some(repo.find_commit(retained(&repo, rev)?)?.tree()?),
            None => None,
        };
        let target_tree = repo
            .find_commit(retained(&repo, target_revision)?)?
            .tree()?;

        let mut opts = git2::DiffOptions::new();
        for p in paths {
            opts.pathspec(p)?;
        }
        let diff =
            repo.diff_tree_to_tree(base_tree.as_ref(), Some(&target_tree), Some(&mut opts))?;

        let mut changed = BTreeSet::new();
        for delta in diff.deltas() {
            active(cancel)?;
            if let Some(p) = delta.old_file().path().and_then(Path::to_str) {
                changed.insert(p.to_owned());
            }
            if let Some(p) = delta.new_file().path().and_then(Path::to_str) {
                changed.insert(p.to_owned());
            }
        }

        let mut out = String::new();
        let mut truncated = false;
        let mut cancelled = false;
        let _ = diff.print(git2::DiffFormat::Patch, |_delta, _hunk, line| {
            if cancel.is_cancelled() {
                cancelled = true;
                return false;
            }
            if truncated {
                return false;
            }
            let prefix = match line.origin() {
                '+' | '-' | ' ' => Some(line.origin()),
                _ => None,
            };
            let chunk = String::from_utf8_lossy(line.content());
            let needed = prefix.map_or(0, char::len_utf8) + chunk.len();
            if out.len() + needed > max_bytes {
                truncated = true;
                return false;
            }
            if let Some(ch) = prefix {
                out.push(ch);
            }
            out.push_str(&chunk);
            true
        });
        if cancelled {
            return Err(Error::Cancelled);
        }
        self.check_root()?;
        active(cancel)?;
        Ok(ArtifactDiff {
            changed_paths: changed.into_iter().collect(),
            diff: out,
            truncated,
        })
    }
}

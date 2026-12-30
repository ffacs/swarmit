use super::*;
use std::collections::BTreeMap;

impl Shared {
    /// Compare base and staged trees in lockstep, skipping identical subtrees
    /// while validating all modified or added trees and blobs. Do not accept
    /// a Slave's list of changed paths as evidence about what a commit changed.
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
        let diff = diff_trees(&repo, base, id, scope, &pin.id, cancel)?;
        if diff.is_empty() || change.paths.len() != diff.len() {
            return Err(Error::InvalidRevision);
        }
        let mut declared: Vec<&str> = change.paths.iter().map(String::as_str).collect();
        declared.sort_unstable();
        if !declared.into_iter().eq(diff.keys().map(String::as_str)) {
            return Err(Error::InvalidRevision);
        }
        let mut seen = HashSet::new();
        for entry in diff.values().flatten() {
            active(cancel)?;
            if seen.insert(entry.oid) {
                repo.find_blob(entry.oid)?;
            }
        }
        active(cancel)
    }
}

/// Lockstep diff of `base` and `after` commits. Unchanged subtrees (matching
/// OID and mode) are skipped in O(1); all modified, added, or deleted entries
/// are validated against `scope` and tree invariants.
pub(super) fn diff_trees(
    repo: &Repository,
    base: Option<Oid>,
    after: Oid,
    scope: &[Grant],
    artifact_id: &str,
    cancel: &CancellationToken,
) -> Result<BTreeMap<String, Option<Entry>>> {
    diff_trees_inner(repo, base, after, Some((scope, artifact_id)), cancel)
}

/// Unscoped lockstep diff of `base` and `after` commits, used when comparing
/// an already-integrated head against a worker's base during auto-merge.
pub(super) fn diff_trees_unscoped(
    repo: &Repository,
    base: Option<Oid>,
    after: Oid,
    cancel: &CancellationToken,
) -> Result<BTreeMap<String, Option<Entry>>> {
    diff_trees_inner(repo, base, after, None, cancel)
}

fn diff_trees_inner(
    repo: &Repository,
    base: Option<Oid>,
    after: Oid,
    scope: Option<(&[Grant], &str)>,
    cancel: &CancellationToken,
) -> Result<BTreeMap<String, Option<Entry>>> {
    let check_write = |path: &str| -> Result<()> {
        if let Some((grants, artifact_id)) = scope
            && !allows(grants, artifact_id, Access::Write, Some(path))
        {
            return Err(Error::InvalidScope);
        }
        Ok(())
    };
    let before_root = base
        .map(|oid| repo.find_commit(oid).map(|c| c.tree_id()))
        .transpose()?;
    let after_root = repo.find_commit(after)?.tree_id();
    let mut changed = BTreeMap::new();
    let mut pending = vec![(String::new(), before_root, Some(after_root))];
    while let Some((prefix, before_id, after_id)) = pending.pop() {
        active(cancel)?;
        if before_id == after_id {
            continue;
        }
        let before_entries = match before_id {
            Some(oid) => read_tree_entries(repo, oid, !prefix.is_empty(), cancel)?,
            None => BTreeMap::new(),
        };
        let after_entries = match after_id {
            Some(oid) => read_tree_entries(repo, oid, !prefix.is_empty(), cancel)?,
            None => BTreeMap::new(),
        };

        let mut names = std::collections::BTreeSet::new();
        names.extend(before_entries.keys().cloned());
        names.extend(after_entries.keys().cloned());

        for name in names {
            active(cancel)?;
            let old = before_entries.get(&name).copied();
            let new = after_entries.get(&name).copied();
            if old == new {
                continue;
            }
            let path = format!("{prefix}{name}");
            match (old, new) {
                (Some(o), Some(n)) if o.mode == 0o040000 && n.mode == 0o040000 => {
                    pending.push((format!("{path}/"), Some(o.oid), Some(n.oid)));
                }
                (Some(o), Some(n)) if o.mode == 0o040000 => {
                    // Directory replaced by a file.
                    pending.push((format!("{path}/"), Some(o.oid), None));
                    check_write(&path)?;
                    changed.insert(path, Some(n));
                }
                (Some(_), Some(n)) if n.mode == 0o040000 => {
                    // File replaced by a directory.
                    check_write(&path)?;
                    changed.insert(path.clone(), None);
                    pending.push((format!("{path}/"), None, Some(n.oid)));
                }
                (_, Some(n)) if n.mode == 0o040000 => {
                    pending.push((format!("{path}/"), None, Some(n.oid)));
                }
                (Some(o), None) if o.mode == 0o040000 => {
                    pending.push((format!("{path}/"), Some(o.oid), None));
                }
                (_, Some(n)) => {
                    check_write(&path)?;
                    changed.insert(path, Some(n));
                }
                (Some(_), None) => {
                    check_write(&path)?;
                    changed.insert(path, None);
                }
                (None, None) => unreachable!(),
            }
        }
    }
    Ok(changed)
}

fn read_tree_entries(
    repo: &Repository,
    tree_id: Oid,
    require_non_empty: bool,
    cancel: &CancellationToken,
) -> Result<BTreeMap<String, Entry>> {
    let tree = repo.find_tree(tree_id)?;
    if require_non_empty && tree.is_empty() {
        return Err(Error::InvalidTree);
    }
    let mut entries = BTreeMap::new();
    for item in tree.iter() {
        active(cancel)?;
        let name = item.name().map_err(|_| Error::InvalidTree)?;
        if !valid_component(name) {
            return Err(Error::InvalidTree);
        }
        let mode = match item.filemode_raw() {
            m @ (0o040000 | 0o100644 | 0o100755) => m,
            _ => return Err(Error::InvalidTree),
        };
        if entries
            .insert(
                name.to_owned(),
                Entry {
                    oid: item.id(),
                    mode,
                },
            )
            .is_some()
        {
            return Err(Error::InvalidTree);
        }
    }
    Ok(entries)
}

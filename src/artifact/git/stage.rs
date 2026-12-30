use super::*;
use std::{collections::BTreeSet, io::Read};

impl Shared {
    /// Stage a commit without advancing any branch or integration snapshot.
    /// Call after the Worker has exited, on its private checkout. Files that
    /// were never readable are preserved unless explicitly overwritten.
    pub fn stage_git(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        checkout: &Path,
        cancel: &CancellationToken,
    ) -> Result<Option<ArtifactChange>> {
        self.stage_git_with_metadata(project, pin, scope, checkout, false, cancel)
    }

    /// Stage a commit from a checkout, optionally ignoring the synthetic
    /// top-level `.git` directory created by `checkout_git_with_metadata`.
    pub fn stage_git_with_metadata(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        checkout: &Path,
        ignore_top_level_git: bool,
        cancel: &CancellationToken,
    ) -> Result<Option<ArtifactChange>> {
        self.stage_git_with_options(
            project,
            pin,
            scope,
            checkout,
            ignore_top_level_git,
            &[],
            cancel,
        )
    }

    /// Stage a commit from a checkout with optional synthetic `.git` handling
    /// and untracked build-artifact ignore patterns (`stage_ignore`).
    /// Ignored patterns only skip untracked plain files/directories absent from
    /// the base revision and never skip `.git` or tracked files.
    #[allow(clippy::too_many_arguments)]
    pub fn stage_git_with_options(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        checkout: &Path,
        ignore_top_level_git: bool,
        stage_ignore: &[String],
        cancel: &CancellationToken,
    ) -> Result<Option<ArtifactChange>> {
        active(cancel)?;
        let (repo, base) = self.git_base(project, pin, scope)?;
        if !scope
            .iter()
            .any(|g| g.id == pin.id && g.access == Access::Write)
        {
            return Err(Error::InvalidScope);
        }
        let original = base
            .map(|id| manifest(&repo, id, cancel))
            .transpose()?
            .unwrap_or_default();
        let next = collect(
            &repo,
            &pin.id,
            scope,
            &original,
            checkout,
            ignore_top_level_git,
            stage_ignore,
            cancel,
        )?;
        let paths = changes(&original, &next, scope, &pin.id, cancel)?;
        if paths.is_empty() {
            return Ok(None);
        }
        // Hash locally and validate the entire diff before writing to the
        // shared store. Reused objects still undergo a full content check.
        let mut directories = BTreeSet::new();
        let mut written = HashSet::new();
        let db = repo.odb()?;
        for path in &paths {
            active(cancel)?;
            let Some(entry) = next.get(path) else {
                continue;
            };
            if !db.exists(entry.oid) {
                let source = output_file(&checkout.join(path))?;
                if write_blob(&db, source, cancel)? != entry.oid {
                    return Err(Error::InvalidFile);
                }
                written.insert(entry.oid);
                directories.insert(entry.oid.as_bytes()[0]);
            }
        }
        verify_reused_blobs(&repo, &next, &paths, &written, cancel)?;
        let base_tree = base
            .map(|id| repo.find_commit(id).and_then(|c| c.tree()))
            .transpose()?;
        let tree = match base_tree.as_ref() {
            Some(old) => {
                write_tree_incremental(&repo, old, &next, &paths, &mut directories, cancel)?
            }
            None => write_tree(&repo, &next, &mut directories, cancel)?,
        };
        let parents = base.map(|id| repo.find_commit(id)).transpose()?;
        let author = git2::Signature::now("Swarmit", "worker@swarmit.invalid")?;
        let message = format!("Swarmit staged revision {}", uuid::Uuid::new_v4());
        active(cancel)?;
        let id = repo.commit(
            None,
            &author,
            &author,
            &message,
            &repo.find_tree(tree)?,
            &parents.iter().collect::<Vec<_>>(),
        )?;
        // Ensure the serialized Git tree matches the exact intended diff,
        // including preserving every hidden path, before retaining the commit.
        let diff = verify::diff_trees(&repo, base, id, scope, &pin.id, cancel)?;
        if diff.len() != paths.len()
            || !paths
                .iter()
                .all(|p| diff.get(p).copied() == Some(next.get(p).copied()))
        {
            return Err(Error::InvalidTree);
        }
        // libgit2 syncs files and their parents with the private
        // fsyncObjectFiles setting. Also fence directory creation before
        // allowing the new ref to make the commit reachable.
        directories.insert(id.as_bytes()[0]);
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
        repo.reference(&reference(id), id, false, "retain staged revision")?;
        #[cfg(unix)]
        regular(&repo.path().join(reference(id)))?.sync_all()?;
        for dir in ["refs/swarmit/revisions", "refs/swarmit", "refs"] {
            sync_dir(&repo.path().join(dir))?;
        }
        active(cancel)?;
        Ok(Some(ArtifactChange {
            id: pin.id.clone(),
            base_revision: pin.base_revision.clone(),
            result_revision: id.to_string(),
            uri: pin.uri.clone().ok_or(Error::InvalidRevision)?,
            paths,
        }))
    }
}

// A successful ODB write can reuse an existing loose object. Read reused
// changed blobs back through libgit2's hash verification before retention.
fn verify_reused_blobs(
    repo: &Repository,
    files: &Manifest,
    paths: &[String],
    written: &HashSet<Oid>,
    cancel: &CancellationToken,
) -> Result<()> {
    let mut seen = HashSet::new();
    for path in paths {
        active(cancel)?;
        if let Some(entry) = files.get(path)
            && !written.contains(&entry.oid)
            && seen.insert(entry.oid)
        {
            repo.find_blob(entry.oid)?;
        }
    }
    Ok(())
}

fn changes(
    original: &Manifest,
    next: &Manifest,
    scope: &[Grant],
    id: &str,
    cancel: &CancellationToken,
) -> Result<Vec<String>> {
    let mut paths = BTreeSet::new();
    for (a, b) in [(original, next), (next, original)] {
        for (path, entry) in a {
            active(cancel)?;
            if b.get(path) != Some(entry) {
                if !allows(scope, id, Access::Write, Some(path)) {
                    return Err(Error::InvalidScope);
                }
                paths.insert(path.clone());
            }
        }
    }
    Ok(paths.into_iter().collect())
}

#[allow(clippy::too_many_arguments)]
fn collect(
    repo: &Repository,
    id: &str,
    scope: &[Grant],
    base: &Manifest,
    root: &Path,
    ignore_top_level_git: bool,
    stage_ignore: &[String],
    cancel: &CancellationToken,
) -> Result<Manifest> {
    let mut files = Manifest::new();
    for (path, entry) in base {
        active(cancel)?;
        if !allows(scope, id, Access::Read, Some(path)) {
            files.insert(path.clone(), *entry);
        }
    }
    let mut pending = vec![String::new()];
    while let Some(prefix) = pending.pop() {
        active(cancel)?;
        // A trailing separator would dereference a symlink replacing
        // the checkout itself before symlink_metadata can inspect it.
        let dir = if prefix.is_empty() {
            root.to_path_buf()
        } else {
            root.join(&prefix)
        };
        directory(&dir)?;
        for item in fs::read_dir(dir)? {
            active(cancel)?;
            let item = item?;
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| Error::InvalidTree)?;
            let kind = item.file_type()?;
            if ignore_top_level_git && prefix.is_empty() && name == ".git" && kind.is_dir() {
                continue;
            }
            if !valid_component(&name) {
                return Err(Error::InvalidTree);
            }
            let path = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}/{name}")
            };
            if !stage_ignore.is_empty()
                && !kind.is_symlink()
                && matches_stage_ignore(&name, &path, stage_ignore)
                && !is_tracked_in_base(base, &path, kind.is_dir())
            {
                continue;
            }
            if kind.is_dir() {
                pending.push(path);
                continue;
            }
            if !kind.is_file() {
                return Err(Error::InvalidFile);
            }
            let writable = allows(scope, id, Access::Write, Some(&path));
            let old = base.get(&path).copied();
            if !writable && (old.is_none() || !allows(scope, id, Access::Read, Some(&path))) {
                return Err(Error::InvalidScope);
            }
            let file = output_file(&item.path())?;
            let mode = mode(&file, old)?;
            let oid =
                Oid::hash_file_ext(git2::ObjectType::Blob, item.path(), repo.object_format())?;
            active(cancel)?;
            files.insert(path, Entry { oid, mode });
        }
    }
    Ok(files)
}

#[cfg(unix)]
fn mode(file: &File, _old: Option<Entry>) -> Result<i32> {
    use std::os::unix::fs::PermissionsExt;
    Ok(if file.metadata()?.permissions().mode() & 0o100 != 0 {
        0o100755
    } else {
        0o100644
    })
}
#[cfg(not(unix))]
fn mode(_file: &File, old: Option<Entry>) -> Result<i32> {
    Ok(old.map_or(0o100644, |entry| entry.mode))
}

fn write_blob(db: &git2::Odb<'_>, mut file: File, cancel: &CancellationToken) -> Result<Oid> {
    let mut left = usize::try_from(file.metadata()?.len()).map_err(|_| Error::InvalidFile)?;
    let mut writer = db.writer(left, git2::ObjectType::Blob)?;
    let mut buf = [0u8; 64 * 1024];
    while left > 0 {
        active(cancel)?;
        let n = left.min(buf.len());
        file.read_exact(&mut buf[..n])?;
        writer.write_all(&buf[..n])?;
        left -= n;
    }
    if file.read(&mut buf[..1])? != 0 {
        return Err(Error::InvalidFile);
    }
    active(cancel)?;
    Ok(writer.finalize()?)
}

fn split(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

/// Update only trees along ancestor paths of `paths`, reusing unchanged
/// subtrees directly from `base` and recording only newly written tree
/// object prefixes for `sync_dir`.
pub(super) fn write_tree_incremental(
    repo: &Repository,
    base: &git2::Tree<'_>,
    files: &Manifest,
    paths: &[String],
    directories: &mut BTreeSet<u8>,
    cancel: &CancellationToken,
) -> Result<Oid> {
    // Group changed files by parent directory and collect all dirty ancestors.
    let mut file_changes: BTreeMap<String, Vec<(&str, Option<Entry>)>> = BTreeMap::new();
    let mut dirty_dirs: BTreeSet<(usize, String)> = BTreeSet::new();
    dirty_dirs.insert((0, String::new()));
    for path in paths {
        active(cancel)?;
        let (parent, name) = split(path);
        file_changes
            .entry(parent.to_owned())
            .or_default()
            .push((name, files.get(path).copied()));
        let mut cur = parent;
        while !cur.is_empty() {
            let depth = cur.matches('/').count() + 1;
            if !dirty_dirs.insert((depth, cur.to_owned())) {
                break;
            }
            cur = split(cur).0;
        }
    }

    let mut subdir_updates: BTreeMap<String, Vec<(String, Option<Oid>)>> = BTreeMap::new();
    while let Some((_, dir)) = dirty_dirs.pop_last() {
        active(cancel)?;
        let old_tree = if dir.is_empty() {
            Some(base.clone())
        } else {
            match base.get_path(Path::new(&dir)) {
                Ok(entry) if entry.kind() == Some(git2::ObjectType::Tree) => {
                    Some(repo.find_tree(entry.id())?)
                }
                _ => None,
            }
        };
        let mut builder = repo.treebuilder(old_tree.as_ref())?;
        if let Some(children) = subdir_updates.remove(&dir) {
            for (name, child_oid) in children {
                active(cancel)?;
                match child_oid {
                    Some(oid) => {
                        builder.insert(&name, oid, 0o040000)?;
                    }
                    None => {
                        if builder
                            .get(&name)?
                            .is_some_and(|e| e.filemode_raw() == 0o040000)
                        {
                            builder.remove(&name)?;
                        }
                    }
                }
            }
        }
        if let Some(changes) = file_changes.remove(&dir) {
            for (name, entry) in changes {
                active(cancel)?;
                match entry {
                    Some(entry) => {
                        // A file replacing a non-empty directory must never
                        // silently drop an unobserved descendant.
                        if builder
                            .get(name)?
                            .is_some_and(|e| e.filemode_raw() == 0o040000)
                        {
                            return Err(Error::InvalidTree);
                        }
                        builder.insert(name, entry.oid, entry.mode)?;
                    }
                    None => {
                        if builder
                            .get(name)?
                            .is_some_and(|e| e.filemode_raw() != 0o040000)
                        {
                            builder.remove(name)?;
                        }
                    }
                }
            }
        }

        if dir.is_empty() {
            let oid = builder.write()?;
            if old_tree.as_ref().map(git2::Tree::id) != Some(oid) {
                directories.insert(oid.as_bytes()[0]);
            }
            return Ok(oid);
        }
        let next = if builder.is_empty() {
            None
        } else {
            let oid = builder.write()?;
            if old_tree.as_ref().map(git2::Tree::id) != Some(oid) {
                directories.insert(oid.as_bytes()[0]);
            }
            Some(oid)
        };
        let (parent, name) = split(&dir);
        subdir_updates
            .entry(parent.to_owned())
            .or_default()
            .push((name.to_owned(), next));
    }
    Err(Error::InvalidTree)
}

// Build from the leaves up, without a shared index. A file replacing a
// directory must never silently remove an unobserved descendant.
fn write_tree(
    repo: &Repository,
    files: &Manifest,
    directories: &mut BTreeSet<u8>,
    cancel: &CancellationToken,
) -> Result<Oid> {
    let mut dirs: BTreeMap<&str, Vec<(&str, Entry)>> = BTreeMap::new();
    dirs.insert("", Vec::new());
    for (path, entry) in files {
        active(cancel)?;
        let (parent, name) = split(path);
        dirs.entry(parent).or_default().push((name, *entry));
    }
    while let Some((dir, children)) = dirs.pop_last() {
        let mut tree = repo.treebuilder(None)?;
        for (name, entry) in children {
            active(cancel)?;
            if tree.get(name)?.is_some() {
                return Err(Error::InvalidTree);
            }
            tree.insert(name, entry.oid, entry.mode)?;
        }
        let oid = tree.write()?;
        directories.insert(oid.as_bytes()[0]);
        if dir.is_empty() {
            return Ok(oid);
        }
        let (parent, name) = split(dir);
        dirs.entry(parent).or_default().push((
            name,
            Entry {
                oid,
                mode: 0o040000,
            },
        ));
    }
    Err(Error::InvalidTree)
}

fn matches_stage_ignore(component: &str, rel_path: &str, patterns: &[String]) -> bool {
    patterns.iter().any(|pattern| {
        if pattern.contains('/') {
            rel_path == pattern
                || rel_path
                    .strip_prefix(pattern)
                    .is_some_and(|rest| rest.starts_with('/'))
        } else {
            component == pattern
        }
    })
}

fn is_tracked_in_base(base: &Manifest, rel_path: &str, is_dir: bool) -> bool {
    if !is_dir {
        return base.contains_key(rel_path);
    }
    let prefix = format!("{rel_path}/");
    base.keys().any(|k| k.starts_with(&prefix))
}

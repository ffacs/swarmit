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
        let next = collect(&repo, &pin.id, scope, &original, checkout, cancel)?;
        let paths = changes(&original, &next, scope, &pin.id, cancel)?;
        if paths.is_empty() {
            return Ok(None);
        }
        // Hash locally and validate the entire diff before writing to the
        // shared store. Reused objects still undergo a full content check.
        let mut directories = BTreeSet::new();
        let db = repo.odb()?;
        for path in &paths {
            active(cancel)?;
            let Some(entry) = next.get(path) else {
                continue;
            };
            if !db.exists(entry.oid) {
                let source = output_file(&checkout.join(path))?;
                if write_blob(&repo, source, cancel)? != entry.oid {
                    return Err(Error::InvalidFile);
                }
                directories.insert(entry.oid.as_bytes()[0]);
            }
        }
        verify_blobs(&repo, &next, &paths, cancel)?;
        let tree = write_tree(&repo, &next, &mut directories, cancel)?;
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
        // Ensure the serialized Git tree matches the exact intended files,
        // including every hidden path, before retaining a reachable commit.
        if manifest(&repo, id, cancel)? != next {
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

// A successful ODB write can reuse an existing loose object. Read the
// changed blobs back through libgit2's hash verification before retention.
pub(super) fn verify_blobs(
    repo: &Repository,
    files: &Manifest,
    paths: &[String],
    cancel: &CancellationToken,
) -> Result<()> {
    let mut seen = HashSet::new();
    for path in paths {
        active(cancel)?;
        if let Some(entry) = files.get(path)
            && seen.insert(entry.oid)
        {
            repo.find_blob(entry.oid)?;
        }
    }
    Ok(())
}

pub(super) fn changes(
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

fn collect(
    repo: &Repository,
    id: &str,
    scope: &[Grant],
    base: &Manifest,
    root: &Path,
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
            if !valid_component(&name) {
                return Err(Error::InvalidTree);
            }
            let path = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            let kind = item.file_type()?;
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

fn write_blob(repo: &Repository, mut file: File, cancel: &CancellationToken) -> Result<Oid> {
    let db = repo.odb()?;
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

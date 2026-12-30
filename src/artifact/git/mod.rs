//! Store the exact reachable history in an independent bare repository.
//! Never check out the source worktree or run Git hooks and clean filters.
use std::collections::{BTreeMap, HashSet};

use git2::{ObjectFormat, Oid, Repository, RepositoryInitOptions};

use super::*;
use crate::store::{valid_component, valid_path};

mod checkout;
mod inspect;
mod merge;
mod stage;
mod verify;

impl From<git2::Error> for Error {
    fn from(e: git2::Error) -> Self {
        if e.code() == git2::ErrorCode::NotFound {
            Self::MissingRevision
        } else if e.class() == git2::ErrorClass::Tree {
            Self::InvalidTree
        } else {
            Self::Git(e)
        }
    }
}

impl Shared {
    /// A seed is a trusted local repository and a full commit ID. An
    /// existing import is self-contained, including across Master restarts.
    /// A project can also start with an empty repository.
    pub fn import_git(
        &self,
        project: &str,
        id: &str,
        seed: Option<(&Path, &str)>,
        cancel: &CancellationToken,
    ) -> Result<Artifact> {
        active(cancel)?;
        let dir = self.namespace(project, id, "git")?;
        let location = uri(&dir)?;
        let mut installed = false;
        if !dir.try_exists()? {
            let scratch = tempfile::tempdir_in(&self.root)?;
            initialize(scratch.path(), seed, cancel)?;
            sync_import(scratch.path(), cancel)?;
            active(cancel)?;
            match fs::rename(scratch.path(), &dir) {
                Ok(()) => {
                    let _ = scratch.keep();
                    installed = true;
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::AlreadyExists | io::ErrorKind::DirectoryNotEmpty
                    ) => {}
                #[cfg(windows)]
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied && dir.is_dir() => {}
                Err(e) => return Err(e.into()),
            }
        }
        if installed {
            sync_dir(&self.root)?;
        }
        let revision = seed.map(|(_, revision)| revision.to_owned());
        let repo = self.repository(project, id, &location)?;
        // A repo seeded empty may now have any number of staged commits.
        // Compare the original seed, never the current count of refs.
        if repo.config()?.get_string("swarmit.seed")? != revision.as_deref().unwrap_or("empty") {
            return Err(Error::InvalidRevision);
        }
        if installed {
            // initialize verified the entire history in this directory.
            if let Some(rev) = &revision {
                retained(&repo, rev)?;
            }
            active(cancel)?;
        } else {
            verify_pin(&repo, revision.as_deref(), cancel)?;
        }
        Ok(Artifact {
            id: id.to_owned(),
            kind: ArtifactKind::Git,
            revision,
            uri: Some(location),
        })
    }

    fn repository(&self, project: &str, id: &str, location: &str) -> Result<Repository> {
        let dir = self.namespace(project, id, "git")?;
        if uri(&dir)? != location {
            return Err(Error::InvalidRevision);
        }
        directory(&dir)?;
        let repo = Repository::open_bare(&dir)?;
        if !repo.is_bare() || repo.path().canonicalize()? != dir {
            return Err(Error::InvalidRevision);
        }
        check_history(&repo)?;
        // libgit2 still uses the older fsync setting. Keep it private to
        // this handle, so the Git CLI only sees its current core.fsync key.
        let mut config = git2::Config::open(&dir.join("config"))?;
        config.add_file(&dir.join("swarmit.config"), git2::ConfigLevel::App, false)?;
        if !config.get_bool("core.fsyncObjectFiles")? {
            return Err(Error::InvalidRevision);
        }
        repo.set_config(&config)?;
        Ok(repo)
    }

    /// Confirm the retained reference, commit, trees and blob contents
    /// before serving a recovered revision. Do not resolve tags or branches.
    pub fn verify_git(
        &self,
        project: &str,
        id: &str,
        revision: Option<&str>,
        location: &str,
        cancel: &CancellationToken,
    ) -> Result<()> {
        active(cancel)?;
        let repo = self.repository(project, id, location)?;
        verify_pin(&repo, revision, cancel)
    }
}

fn verify_pin(repo: &Repository, revision: Option<&str>, cancel: &CancellationToken) -> Result<()> {
    if let Some(rev) = revision {
        verify_contents(repo, retained(repo, rev)?, cancel)?;
    } else if repo.config()?.get_string("swarmit.seed")? != "empty" {
        return Err(Error::InvalidRevision);
    }
    active(cancel)
}

fn oid(repo: &Repository, revision: &str) -> Result<Oid> {
    let id =
        Oid::from_str_ext(revision, repo.object_format()).map_err(|_| Error::InvalidRevision)?;
    if id.is_zero() || id.to_string() != revision {
        return Err(Error::InvalidRevision);
    }
    Ok(id)
}

fn reference(id: Oid) -> String {
    format!("refs/swarmit/revisions/{id}")
}

fn retained(repo: &Repository, revision: &str) -> Result<Oid> {
    let id = oid(repo, revision)?;
    let retained = repo.find_reference(&reference(id))?;
    if retained.kind() != Some(git2::ReferenceType::Direct) || retained.target() != Some(id) {
        return Err(Error::InvalidRevision);
    }
    Ok(id)
}

fn check_history(repo: &Repository) -> Result<()> {
    // revwalk applies local parent overrides. Those would make the
    // selected history differ from the ancestry in the commit objects.
    if repo.is_shallow()
        || repo.commondir().join("shallow").try_exists()?
        || repo.commondir().join("info/grafts").try_exists()?
        || repo.path().join("info/grafts").try_exists()?
    {
        return Err(Error::InvalidRevision);
    }
    Ok(())
}

fn initialize(dir: &Path, seed: Option<(&Path, &str)>, cancel: &CancellationToken) -> Result<()> {
    let input = seed
        .map(|(source, revision)| -> Result<_> {
            let repo = Repository::open(source)?;
            let id = oid(&repo, revision)?;
            check_history(&repo)?;
            manifest(&repo, id, cancel)?;
            Ok((repo, id))
        })
        .transpose()?;
    let format = input
        .as_ref()
        .map_or(ObjectFormat::Sha1, |(repo, _)| repo.object_format());
    let mut opts = RepositoryInitOptions::new();
    opts.bare(true)
        .external_template(false)
        .no_reinit(true)
        .object_format(format)
        .initial_head("main")?;
    let dst = Repository::init_opts(dir, &opts)?;
    dst.config()?.set_str("core.fsync", "committed")?;
    let seed_id = seed.map_or("empty", |(_, rev)| rev);
    fs::write(
        dir.join("swarmit.config"),
        format!("[core]\nfsyncObjectFiles = true\n[swarmit]\nseed = {seed_id}\n"),
    )?;
    let Some((src, id)) = input else {
        return Ok(());
    };

    // Import only the selected commit and its ancestors. No links,
    // alternates, extra branches, remotes or local repository settings.
    let mut walk = src.revwalk()?;
    walk.push(id)?;
    let mut pack = src.packbuilder()?;
    pack.set_threads(1);
    let stop = cancel.clone();
    pack.set_progress_callback(move |_, _, _| !stop.is_cancelled())?;
    let db = dst.odb()?;
    let mut writer = db.packwriter()?;
    writer.progress(|_| !cancel.is_cancelled());
    let mut failure = None;
    let written = pack.insert_walk(&mut walk).and_then(|()| {
        pack.foreach(|bytes| {
            for chunk in bytes.chunks(64 * 1024) {
                if cancel.is_cancelled() {
                    return false;
                }
                if let Err(e) = writer.write_all(chunk) {
                    failure = Some(e);
                    return false;
                }
            }
            true
        })
    });
    active(cancel)?;
    if let Some(e) = failure {
        return Err(e.into());
    }
    written?;
    let result = writer.commit();
    active(cancel)?;
    result?;
    drop(writer);
    db.refresh()?;
    verify_contents(&dst, id, cancel)?;
    dst.reference(&reference(id), id, false, "retain seed")?;
    Ok(())
}

// The new repository is still private. Sync the pack, index, reference
// and repository metadata, then install the complete directory in one move.
fn sync_import(path: &Path, cancel: &CancellationToken) -> Result<()> {
    for child in fs::read_dir(path)? {
        active(cancel)?;
        let child = child?;
        if child.file_type()?.is_dir() {
            sync_import(&child.path(), cancel)?;
        } else {
            #[cfg(not(windows))]
            regular(&child.path())?.sync_all()?;
            #[cfg(windows)]
            {
                // FlushFileBuffers needs a writable handle on Windows.
                let path = child.path();
                let original = child.metadata()?.permissions();
                if original.readonly() {
                    let mut writable = original.clone();
                    writable.set_readonly(false);
                    fs::set_permissions(&path, writable)?;
                }
                OpenOptions::new().write(true).open(&path)?.sync_all()?;
                fs::set_permissions(&path, original)?;
            }
        }
    }
    sync_dir(path)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    oid: Oid,
    mode: i32,
}
type Manifest = BTreeMap<String, Entry>;

fn manifest(repo: &Repository, commit: Oid, cancel: &CancellationToken) -> Result<Manifest> {
    let mut files = Manifest::new();
    let root = repo.find_commit(commit)?.tree_id();
    let mut pending = vec![(String::new(), root)];
    while let Some((prefix, id)) = pending.pop() {
        active(cancel)?;
        let tree = repo.find_tree(id)?;
        if !prefix.is_empty() && tree.is_empty() {
            return Err(Error::InvalidTree);
        }
        let mut names = HashSet::new();
        for item in tree.iter() {
            active(cancel)?;
            let name = item.name().map_err(|_| Error::InvalidTree)?;
            if !valid_component(name) || !names.insert(name.to_owned()) {
                return Err(Error::InvalidTree);
            }
            let path = format!("{prefix}{name}");
            match item.filemode_raw() {
                0o040000 => pending.push((format!("{path}/"), item.id())),
                mode @ (0o100644 | 0o100755) => {
                    if files
                        .insert(
                            path,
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
                _ => return Err(Error::InvalidTree),
            }
        }
    }
    Ok(files)
}

/// Check whether a directory `dir` can contain any path granted `Access::Read`.
fn dir_may_contain_read(scope: &[Grant], id: &str, dir: &str) -> bool {
    scope.iter().any(|grant| {
        grant.id == id
            && grant.access == Access::Read
            && (grant.paths.is_empty()
                || grant.paths.iter().any(|prefix| {
                    dir == prefix
                        || dir.starts_with(&format!("{prefix}/"))
                        || prefix.starts_with(&format!("{dir}/"))
                }))
    })
}

fn manifest_scoped(
    repo: &Repository,
    commit: Oid,
    scope: &[Grant],
    artifact_id: &str,
    cancel: &CancellationToken,
) -> Result<Manifest> {
    let mut files = Manifest::new();
    let root = repo.find_commit(commit)?.tree_id();
    let mut pending = vec![(String::new(), root)];
    while let Some((prefix, id)) = pending.pop() {
        active(cancel)?;
        let tree = repo.find_tree(id)?;
        if !prefix.is_empty() && tree.is_empty() {
            return Err(Error::InvalidTree);
        }
        let mut names = HashSet::new();
        for item in tree.iter() {
            active(cancel)?;
            let name = item.name().map_err(|_| Error::InvalidTree)?;
            if !valid_component(name) || !names.insert(name.to_owned()) {
                return Err(Error::InvalidTree);
            }
            let path = format!("{prefix}{name}");
            match item.filemode_raw() {
                0o040000 => {
                    if dir_may_contain_read(scope, artifact_id, &path) {
                        pending.push((format!("{path}/"), item.id()));
                    }
                }
                mode @ (0o100644 | 0o100755) => {
                    if allows(scope, artifact_id, Access::Read, Some(&path))
                        && files
                            .insert(
                                path,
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
                _ => return Err(Error::InvalidTree),
            }
        }
    }
    Ok(files)
}

fn verify_contents(repo: &Repository, id: Oid, cancel: &CancellationToken) -> Result<()> {
    // The selected tree must be exportable. Older trees need only be
    // complete Git history. Read shared objects once across all ancestors.
    let head = manifest(repo, id, cancel)?;
    let commit = repo.find_commit(id)?;
    let mut seen = std::collections::HashMap::new();
    seen.insert(id, git2::ObjectType::Commit);
    seen.insert(commit.tree_id(), git2::ObjectType::Tree);
    for entry in head.values() {
        active(cancel)?;
        if seen.insert(entry.oid, git2::ObjectType::Blob).is_none() {
            repo.find_blob(entry.oid)?;
        }
    }
    let mut pending: Vec<_> = commit
        .parent_ids()
        .map(|parent| (parent, git2::ObjectType::Commit))
        .collect();
    while let Some((id, kind)) = pending.pop() {
        active(cancel)?;
        if let Some(other) = seen.insert(id, kind) {
            if other != kind {
                return Err(Error::InvalidTree);
            }
            continue;
        }
        use git2::ObjectType::*;
        match kind {
            Commit => {
                let commit = repo.find_commit(id)?;
                pending.push((commit.tree_id(), Tree));
                pending.extend(commit.parent_ids().map(|id| (id, Commit)));
            }
            Tree => {
                let tree = repo.find_tree(id)?;
                for item in tree.iter() {
                    active(cancel)?;
                    match item.kind() {
                        Some(kind @ (Tree | Blob)) => pending.push((item.id(), kind)),
                        Some(Commit) => (), // A historical submodule belongs to a different repository.
                        _ => return Err(Error::InvalidTree),
                    }
                }
            }
            Blob => {
                repo.find_blob(id)?;
            }
            _ => return Err(Error::InvalidTree),
        }
    }
    active(cancel)
}

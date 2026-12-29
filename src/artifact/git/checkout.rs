use super::*;

impl Shared {
    /// Export exactly the readable part of the pinned tree. An empty or
    /// write-only assignment starts with a private, empty directory.
    /// The caller owns the attempt directory and keeps the handle until
    /// the worker and any publication have finished.
    pub fn checkout_git(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        attempt: &Path,
        cancel: &CancellationToken,
    ) -> Result<tempfile::TempDir> {
        active(cancel)?;
        let (repo, base) = self.git_base(project, pin, scope)?;
        let workspace = tempfile::Builder::new()
            .prefix("repo-")
            .tempdir_in(attempt)?;
        let mut directories = HashSet::new();
        if let Some(base) = base
            && scope
                .iter()
                .any(|g| g.id == pin.id && g.access == Access::Read)
        {
            let files = manifest(&repo, base, cancel)?;
            for (path, entry) in files {
                active(cancel)?;
                if !allows(scope, &pin.id, Access::Read, Some(&path)) {
                    continue;
                }
                // A second spelling that aliases an existing file or
                // directory on this filesystem must never merge with it.
                for (position, _) in path.match_indices('/') {
                    let parent = &path[..position];
                    if directories.insert(parent.to_owned()) {
                        fs::create_dir(workspace.path().join(parent)).map_err(collision)?;
                    }
                }
                let writable = allows(scope, &pin.id, Access::Write, Some(&path));
                let file = workspace.path().join(path);
                export(&repo, entry, &file, writable, cancel)?;
            }
        }
        active(cancel)?;
        Ok(workspace)
    }

    pub(super) fn git_base(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
    ) -> Result<(Repository, Option<Oid>)> {
        if pin.kind != ArtifactKind::Git {
            return Err(Error::InvalidRevision);
        }
        let location = pin.uri.as_ref().ok_or(Error::InvalidRevision)?;
        if !scope.iter().any(|g| g.id == pin.id)
            || scope
                .iter()
                .filter(|g| g.id == pin.id)
                .flat_map(|g| &g.paths)
                .any(|p| !valid_path(p))
        {
            return Err(Error::InvalidScope);
        }
        let repo = self.repository(project, &pin.id, location)?;
        let base = match pin.base_revision.as_ref() {
            Some(revision) => {
                let id = retained(&repo, revision)?;
                repo.find_commit(id)?;
                Some(id)
            }
            None if repo.config()?.get_string("swarmit.seed")? == "empty" => None,
            None => return Err(Error::InvalidRevision),
        };
        Ok((repo, base))
    }
}

fn collision(err: io::Error) -> Error {
    if err.kind() == io::ErrorKind::AlreadyExists {
        Error::InvalidTree
    } else {
        err.into()
    }
}

fn export(
    repo: &Repository,
    entry: Entry,
    path: &Path,
    writable: bool,
    cancel: &CancellationToken,
) -> Result<()> {
    let blob = repo.find_blob(entry.oid)?;
    let mut out = File::create_new(path).map_err(collision)?;
    for chunk in blob.content().chunks(64 * 1024) {
        active(cancel)?;
        out.write_all(chunk)?;
    }
    let mut mode = out.metadata()?.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let execute = if entry.mode == 0o100755 { 0o100 } else { 0 };
        mode.set_mode(0o600 | execute);
    }
    if !writable {
        mode.set_readonly(true);
    }
    out.set_permissions(mode)?;
    Ok(())
}

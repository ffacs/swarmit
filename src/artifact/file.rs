use tempfile::NamedTempFile;

use super::*;

impl Shared {
    /// Import a seed by value. Never pin the mutable source pathname.
    pub fn import_file(
        &self,
        project: &str,
        id: &str,
        source: impl AsRef<Path>,
        cancel: &CancellationToken,
    ) -> Result<Artifact> {
        active(cancel)?;
        let (revision, uri) =
            self.store_file(project, id, regular(source.as_ref())?, None, cancel)?;
        Ok(Artifact {
            id: id.to_owned(),
            kind: ArtifactKind::File,
            revision: Some(revision),
            uri: Some(uri),
        })
    }

    /// Import raw in-memory bytes as a File artifact seed into shared storage.
    pub fn import_file_bytes(
        &self,
        project: &str,
        id: &str,
        bytes: &[u8],
        cancel: &CancellationToken,
    ) -> Result<Artifact> {
        active(cancel)?;
        let mut tmp = tempfile::tempfile()?;
        tmp.write_all(bytes)?;
        tmp.flush()?;
        let (revision, uri) = self.store_file(project, id, tmp, None, cancel)?;
        Ok(Artifact {
            id: id.to_owned(),
            kind: ArtifactKind::File,
            revision: Some(revision),
            uri: Some(uri),
        })
    }

    /// The Slave opens the selected file inside the isolated workspace.
    /// Returning no change keeps a byte-for-byte identical base unpublished.
    pub fn stage_file(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        source: File,
        cancel: &CancellationToken,
    ) -> Result<Option<ArtifactChange>> {
        active(cancel)?;
        if pin.kind != ArtifactKind::File {
            return Err(Error::InvalidRevision);
        }
        // Avoid sending an unchanged file back to the shared mount. A
        // missing base is a storage failure, never an implicit restoration.
        let expected = match (&pin.base_revision, &pin.uri) {
            (Some(base), Some(location)) => {
                let base_path = self.file_path(project, &pin.id, base, location)?;
                let source_meta = source.metadata()?;
                if !source_meta.is_file() {
                    return Err(Error::InvalidFile);
                }
                let size_differs = fs::symlink_metadata(&base_path)
                    .ok()
                    .is_some_and(|meta| meta.is_file() && meta.len() != source_meta.len());
                if size_differs {
                    // Size mismatch proves content changed; skip the extra sink pass.
                    None
                } else {
                    let digest = copy_hash(&source, io::sink(), cancel)?;
                    if digest == *base {
                        self.verify_file(project, &pin.id, base, location, cancel)?;
                        return Ok(None);
                    }
                    Some(digest)
                }
            }
            (None, None) => None,
            _ => return Err(Error::InvalidRevision),
        };
        let (revision, uri) = self.store_file(project, &pin.id, source, expected, cancel)?;
        Ok(Some(ArtifactChange {
            id: pin.id.clone(),
            base_revision: pin.base_revision.clone(),
            result_revision: revision,
            uri,
            paths: vec![],
        }))
    }

    fn store_file(
        &self,
        project: &str,
        id: &str,
        source: File,
        expected: Option<String>,
        cancel: &CancellationToken,
    ) -> Result<(String, String)> {
        active(cancel)?;
        if !source.metadata()?.is_file() {
            return Err(Error::InvalidFile);
        }
        let dir = self.namespace(project, id, "files")?;
        let created = match fs::create_dir(&dir) {
            Ok(()) => true,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                directory(&dir)?;
                false
            }
            Err(e) => return Err(e.into()),
        };
        if created {
            sync_dir(&self.root)?;
        }
        let mut tmp = NamedTempFile::new_in(&dir)?;
        let rev = copy_hash(&source, &mut tmp, cancel)?;
        if expected.is_some_and(|digest| digest != rev) {
            return Err(Error::InvalidFile);
        }
        let path = dir.join(&rev);
        let location = uri(&path)?;
        #[cfg(unix)]
        {
            readonly(tmp.as_file())?;
            tmp.as_file().sync_all()?;
        }
        #[cfg(not(unix))]
        {
            tmp.as_file().sync_all()?;
            readonly(tmp.as_file())?;
        }
        active(cancel)?;
        match tmp.persist_noclobber(&path) {
            Ok(_) => (),
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
                // A concurrent publisher or an older delivery may already
                // own these bytes. Never replace a corrupt object in place.
                self.verify_file(project, id, &rev, &location, cancel)?;
            }
            Err(e) => return Err(e.error.into()),
        }
        sync_dir(&dir)?;
        Ok((rev, location))
    }

    /// Check an incoming change or an existing pin against the configured
    /// namespace. Never follow a location supplied by another machine.
    pub fn verify_file(
        &self,
        project: &str,
        id: &str,
        revision: &str,
        location: &str,
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.read_file(project, id, revision, location, io::sink(), cancel)
    }

    fn file_path(
        &self,
        project: &str,
        id: &str,
        revision: &str,
        location: &str,
    ) -> Result<PathBuf> {
        if revision.len() != 64
            || !revision
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(Error::InvalidRevision);
        }
        let dir = self.namespace(project, id, "files")?;
        let path = dir.join(revision);
        if location != uri(&path)? {
            return Err(Error::InvalidRevision);
        }
        Ok(path)
    }

    fn read_file(
        &self,
        project: &str,
        id: &str,
        revision: &str,
        location: &str,
        destination: impl Write,
        cancel: &CancellationToken,
    ) -> Result<()> {
        active(cancel)?;
        let path = self.file_path(project, id, revision, location)?;
        let file = directory(path.parent().expect("derived namespace"))
            .and_then(|()| regular(&path))
            .map_err(|err| match err {
                Error::Io(e) if e.kind() == io::ErrorKind::NotFound && self.root.is_dir() => {
                    Error::MissingRevision
                }
                other => other,
            })?;
        if copy_hash(&file, destination, cancel)? != revision {
            return Err(Error::InvalidRevision);
        }
        Ok(())
    }

    /// Read a verified, bounded preview of one published File artifact revision.
    pub fn read_file_preview(
        &self,
        project: &str,
        id: &str,
        revision: &str,
        location: &str,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<ArtifactFilePreview> {
        struct BoundedBuf {
            buf: Vec<u8>,
            limit: usize,
            total: u64,
        }
        impl Write for BoundedBuf {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                self.total += data.len() as u64;
                if self.buf.len() < self.limit {
                    let take = (self.limit - self.buf.len()).min(data.len());
                    self.buf.extend_from_slice(&data[..take]);
                }
                Ok(data.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut sink = BoundedBuf {
            buf: Vec::new(),
            limit: max_bytes,
            total: 0,
        };
        self.read_file(project, id, revision, location, &mut sink, cancel)?;
        self.check_root()?;
        Ok(classify_preview(&sink.buf, sink.total))
    }

    /// Make a private copy only after a full digest check. The destination
    /// must be a new pathname in an attempt directory owned by the Slave.
    pub fn checkout_file(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        destination: &Path,
        writable: bool,
        cancel: &CancellationToken,
    ) -> Result<()> {
        active(cancel)?;
        if pin.kind != ArtifactKind::File {
            return Err(Error::InvalidRevision);
        }
        let (Some(revision), Some(location)) = (&pin.base_revision, &pin.uri) else {
            return Err(Error::InvalidRevision);
        };
        let mut tmp = NamedTempFile::new_in(destination.parent().ok_or(Error::InvalidFile)?)?;
        self.read_file(project, &pin.id, revision, location, &mut tmp, cancel)?;
        if !writable {
            readonly(tmp.as_file())?;
        }
        active(cancel)?;
        tmp.persist_noclobber(destination).map_err(|e| e.error)?;
        Ok(())
    }
}

fn readonly(file: &File) -> Result<()> {
    let mut permissions = file.metadata()?.permissions();
    permissions.set_readonly(true);
    file.set_permissions(permissions)?;
    Ok(())
}

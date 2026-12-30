//! Immutable shared storage on a trusted filesystem mounted at the same
//! location by Master and Slaves. These synchronous operations run off the
//! SQLite writer and Tokio executor. Only delivery can publish a revision.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::{
    hex,
    store::{Access, Artifact, ArtifactChange, ArtifactKind, Grant, PinnedArtifact, allows},
};

mod file;
mod git;

#[derive(Debug, Error)]
pub enum Error {
    #[error("artifact transfer cancelled")]
    Cancelled,
    #[error("invalid artifact revision, location or contents")]
    InvalidRevision,
    #[error("artifact revision not found in shared storage")]
    MissingRevision,
    #[error("expected a regular file")]
    InvalidFile,
    #[error("artifact is outside the assigned scope")]
    InvalidScope,
    #[error("expected a Git tree of regular files with safe UTF-8 paths")]
    InvalidTree,
    #[error("Git storage operation failed")]
    Git(#[source] git2::Error),
    #[error("shared storage I/O failed: {0}")]
    Io(#[from] io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GitMerge {
    Merged(String),
    Conflict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactFilePreview {
    pub total_bytes: u64,
    pub truncated: bool,
    pub encoding: &'static str,
    pub content: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactDiff {
    pub changed_paths: Vec<String>,
    pub diff: String,
    pub truncated: bool,
}

pub(super) fn classify_preview(buf: &[u8], total_bytes: u64) -> ArtifactFilePreview {
    let truncated_by_size = (buf.len() as u64) < total_bytes;
    if buf.contains(&0) {
        return ArtifactFilePreview {
            total_bytes,
            truncated: total_bytes > 0,
            encoding: "binary",
            content: None,
        };
    }
    match std::str::from_utf8(buf) {
        Ok(text) => ArtifactFilePreview {
            total_bytes,
            truncated: truncated_by_size,
            encoding: "utf-8",
            content: Some(text.to_owned()),
        },
        Err(err) if truncated_by_size && err.error_len().is_none() => {
            let valid = err.valid_up_to();
            let text = std::str::from_utf8(&buf[..valid]).expect("valid utf-8 prefix");
            ArtifactFilePreview {
                total_bytes,
                truncated: true,
                encoding: "utf-8",
                content: Some(text.to_owned()),
            }
        }
        Err(_) => ArtifactFilePreview {
            total_bytes,
            truncated: total_bytes > 0,
            encoding: "binary",
            content: None,
        },
    }
}

#[derive(Debug, Clone)]
pub struct Shared {
    root: PathBuf,
    identity: RootIdentity,
}

// A disconnected mount can leave an ordinary empty directory at the
// configured path. Missing revisions on a different root are transient.
#[cfg(unix)]
type RootIdentity = (u64, u64);
#[cfg(not(unix))]
type RootIdentity = Option<std::time::SystemTime>;

fn root_identity(root: &Path) -> io::Result<RootIdentity> {
    let metadata = fs::symlink_metadata(root)?;
    if !metadata.is_dir() {
        return Err(io::Error::other("shared storage root is not a directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    Ok(metadata.created().ok())
}

impl Shared {
    /// The operator supplies an existing shared root. Never construct it
    /// from a request URI or from a Worker-provided path.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().canonicalize()?;
        if !root.metadata()?.is_dir() {
            return Err(Error::InvalidRevision);
        }
        let identity = root_identity(&root)?;
        Ok(Self { root, identity })
    }

    pub(crate) fn check_root(&self) -> Result<()> {
        if root_identity(&self.root)? != self.identity {
            return Err(io::Error::other("shared storage root changed").into());
        }
        Ok(())
    }

    /// Master-side check against the assignment, outside the project
    /// writer. The caller must still check the lease and current write
    /// bases when committing. Never resolve an arbitrary request URI.
    pub fn verify_change(
        &self,
        project: &str,
        pin: &PinnedArtifact,
        scope: &[Grant],
        change: &ArtifactChange,
        cancel: &CancellationToken,
    ) -> Result<()> {
        active(cancel)?;
        if pin.id != change.id
            || !scope
                .iter()
                .any(|g| g.id == pin.id && g.access == Access::Write)
        {
            return Err(Error::InvalidScope);
        }
        if pin.base_revision != change.base_revision
            || Some(&change.result_revision) == pin.base_revision.as_ref()
        {
            return Err(Error::InvalidRevision);
        }
        let result = match pin.kind {
            ArtifactKind::File => {
                if !change.paths.is_empty() || !allows(scope, &pin.id, Access::Write, None) {
                    return Err(Error::InvalidScope);
                }
                self.verify_file(
                    project,
                    &pin.id,
                    &change.result_revision,
                    &change.uri,
                    cancel,
                )
            }
            ArtifactKind::Git => self.verify_git_change(project, pin, scope, change, cancel),
        };
        self.check_root()?;
        result
    }

    // Use distinct, fixed-length names even on case-insensitive filesystems.
    // Length prefixing keeps ("a","bc") and ("ab","c") distinct.
    fn namespace(&self, project: &str, id: &str, kind: &str) -> Result<PathBuf> {
        if project.trim().is_empty() || id.trim().is_empty() || id.contains('\0') {
            return Err(Error::InvalidRevision);
        }
        self.check_root()?;
        let mut h = Sha256::new();
        h.update((project.len() as u64).to_be_bytes());
        h.update(project.as_bytes());
        h.update(id.as_bytes());
        Ok(self.root.join(format!("{kind}-{}", hex(&h.finalize()))))
    }
}

fn uri(path: &Path) -> Result<String> {
    url::Url::from_file_path(path)
        .map(String::from)
        .map_err(|_| Error::InvalidRevision)
}

fn active(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}

fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn directory(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(Error::InvalidRevision);
    }
    Ok(())
}

fn regular_with_meta(path: &Path) -> Result<(File, fs::Metadata)> {
    #[cfg(not(unix))]
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(Error::InvalidFile);
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|error| {
        #[cfg(unix)]
        if error.raw_os_error() == Some(libc::ELOOP) {
            return Error::InvalidFile;
        }
        Error::Io(error)
    })?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(Error::InvalidFile);
    }
    Ok((file, meta))
}

pub(crate) fn regular(path: &Path) -> Result<File> {
    regular_with_meta(path).map(|(file, _)| file)
}

/// Worker-selected outputs must belong to the attempt. In particular a
/// hard link to a file outside the attempt is still a regular file.
pub(crate) fn output_file(path: &Path) -> Result<File> {
    let (file, meta) = regular_with_meta(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 {
            return Err(Error::InvalidFile);
        }
    }
    #[cfg(not(unix))]
    let _ = meta;
    Ok(file)
}

// File::try_clone shares a cursor with the original handle. Seek + read
// would let concurrent transfers skip chunks and hash partial content.
pub(crate) fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_at(buffer, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        file.seek_read(buffer, offset)
    }
    #[cfg(not(any(unix, windows)))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut input = file;
        input.seek(SeekFrom::Start(offset))?;
        input.read(buffer)
    }
}

fn copy_hash(from: &File, mut to: impl Write, cancel: &CancellationToken) -> Result<String> {
    let meta = from.metadata()?;
    if !meta.is_file() {
        return Err(Error::InvalidFile);
    }
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    let length = meta.len();
    let mut offset = 0;
    while offset < length {
        active(cancel)?;
        let limit = (length - offset).min(buffer.len() as u64) as usize;
        let n = match read_at(from, &mut buffer[..limit], offset) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            value => value?,
        };
        if n == 0 {
            return Err(Error::InvalidFile);
        }
        hash.update(&buffer[..n]);
        to.write_all(&buffer[..n])?;
        offset += n as u64;
    }
    active(cancel)?;
    if from.metadata()?.len() != length {
        return Err(Error::InvalidFile);
    }
    Ok(hex(&hash.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_after_the_first_chunk_discards_the_partial_copy() {
        struct StopAfterWrite<'a>(tempfile::NamedTempFile, &'a CancellationToken);

        impl Write for StopAfterWrite<'_> {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                self.0.write_all(data)?;
                self.1.cancel();
                Ok(data.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.0.flush()
            }
        }

        let input = tempfile::tempfile().unwrap();
        input.set_len(1 << 20).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cancel = CancellationToken::new();
        let output = StopAfterWrite(tempfile::NamedTempFile::new_in(&dir).unwrap(), &cancel);
        assert!(matches!(
            copy_hash(&input, output, &cancel),
            Err(Error::Cancelled)
        ));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

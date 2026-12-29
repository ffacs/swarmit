//! Private, single-attempt scratch space. Operations including deletion are
//! blocking. Use the blocking pool and join the Worker before selecting files.
//! This isolates outputs by attempt. Local agent processes must be trusted.
use std::{fs::File, path::Path};
use tempfile::TempDir;

use super::{Error, Result, store};

// Keep genuine I/O failures (permissions, device errors, exhausted file
// descriptors) separate from a missing or invalid Worker-selected path.
fn path_error(error: std::io::Error, invalid: Error) -> Error {
    use std::io::ErrorKind;
    match error.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::InvalidFilename => invalid,
        _ => Error::Io(error),
    }
}

pub struct Workspace {
    owned: Option<(TempDir, File)>,
}

impl Workspace {
    /// The parent is a trusted operator-selected scratch directory.
    pub fn create(parent: impl AsRef<Path>) -> Result<Self> {
        let mut builder = tempfile::Builder::new();
        builder.prefix("swarmit-attempt-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let dir = builder.tempdir_in(parent.as_ref().canonicalize()?)?;
        let handle = platform::directory(dir.path())?;
        Ok(Self {
            owned: Some((dir, handle)),
        })
    }

    pub fn path(&self) -> &Path {
        self.parts().0.path()
    }

    fn parts(&self) -> &(TempDir, File) {
        self.owned.as_ref().expect("open workspace")
    }

    pub(super) fn check(&self) -> Result<()> {
        platform::check(self.path(), &self.parts().1)
    }

    pub fn attachment_name(relative: &str) -> Result<&str> {
        let name = relative.rsplit('/').next().ok_or(Error::InvalidOutput)?;
        if !store::valid_path(relative) || !store::valid_attachment_name(name) {
            return Err(Error::InvalidOutput);
        }
        Ok(name)
    }

    /// Use the returned handle for both hashing and transfer. Never reopen
    /// the Worker-provided name between these two operations.
    pub fn open_output(&self, relative: &str) -> Result<File> {
        Self::attachment_name(relative)?;
        self.check()?;
        platform::output(self.path(), &self.parts().1, relative)
    }

    /// Git checkouts are generated immediate children of this directory.
    pub(super) fn check_checkout(&self, name: &str) -> Result<()> {
        if !store::valid_component(name) {
            return Err(Error::InvalidOutput);
        }
        self.check()?;
        let path = self.path().join(name);
        if !std::fs::symlink_metadata(&path)
            .map_err(|e| path_error(e, Error::InvalidOutput))?
            .is_dir()
        {
            return Err(Error::InvalidOutput);
        }
        // Reject directory reparse points as well as symbolic links.
        #[cfg(windows)]
        platform::directory(&path)?;
        Ok(())
    }

    pub fn close(mut self) -> Result<()> {
        self.cleanup()
    }

    fn cleanup(&mut self) -> Result<()> {
        let Some((dir, handle)) = self.owned.take() else {
            return Ok(());
        };
        if let Err(error) = platform::check(dir.path(), &handle) {
            // Never recurse through a path whose ownership was lost.
            let _ = dir.keep();
            return Err(error);
        }
        platform::close(dir, handle)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            tracing::warn!(%error, "could not remove Slave workspace");
        }
    }
}

#[cfg(unix)]
mod platform {
    use super::*;
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, open, openat, statat};
    use rustix::io::Errno;
    use std::os::unix::fs::MetadataExt;

    const FLAGS: OFlags = OFlags::RDONLY
        .union(OFlags::NOFOLLOW)
        .union(OFlags::NONBLOCK)
        .union(OFlags::CLOEXEC);

    pub(super) fn directory(path: &Path) -> Result<File> {
        Ok(open(path, FLAGS | OFlags::DIRECTORY, Mode::empty())
            .map_err(std::io::Error::from)?
            .into())
    }

    pub(super) fn check(path: &Path, handle: &File) -> Result<()> {
        let current =
            std::fs::symlink_metadata(path).map_err(|e| path_error(e, Error::WorkspaceChanged))?;
        let original = handle.metadata()?;
        if !current.is_dir() || (current.dev(), current.ino()) != (original.dev(), original.ino()) {
            return Err(Error::WorkspaceChanged);
        }
        Ok(())
    }

    pub(super) fn close(dir: TempDir, handle: File) -> Result<()> {
        let path = dir.keep();
        match std::fs::remove_dir_all(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                check(&path, &handle)?;
                writable_directories(&handle)?;
                check(&path, &handle)?;
                std::fs::remove_dir_all(path)?;
            }
            result => result?,
        }
        Ok(())
    }

    // Some tools leave read-only caches. Only attempt this after a failed
    // cleanup. Never change a file's permissions or follow a link target.
    fn writable_directories(root: &File) -> std::io::Result<()> {
        use rustix::fs::{Dir, fchmod};
        fchmod(root, Mode::RWXU)?;
        let mut stack = vec![Dir::read_from(root)?];
        while let Some(dir) = stack.last_mut() {
            let Some(entry) = dir.read() else {
                stack.pop();
                continue;
            };
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let parent = dir.fd()?;
            let kind = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
            if FileType::from_raw_mode(kind.st_mode) != FileType::Directory {
                continue;
            }
            let open_child = || openat(parent, name, FLAGS | OFlags::DIRECTORY, Mode::empty());
            let child = match open_child() {
                Err(Errno::ACCESS) => {
                    // A mode-000 directory cannot be opened for reading.
                    // Linux rustix chmodat lacks SYMLINK_NOFOLLOW. Resolve
                    // only our pinned O_PATH descriptor through procfs.
                    #[cfg(any(target_os = "linux", target_os = "android"))]
                    {
                        use std::os::fd::AsRawFd;
                        let dir = openat(
                            parent,
                            name,
                            FLAGS | OFlags::DIRECTORY | OFlags::PATH,
                            Mode::empty(),
                        )?;
                        rustix::fs::chmod(
                            format!("/proc/self/fd/{}", dir.as_raw_fd()),
                            Mode::RWXU,
                        )?;
                    }
                    #[cfg(not(any(target_os = "linux", target_os = "android")))]
                    rustix::fs::chmodat(parent, name, Mode::RWXU, AtFlags::SYMLINK_NOFOLLOW)?;
                    open_child()?
                }
                result => result?,
            };
            fchmod(&child, Mode::RWXU)?;
            stack.push(Dir::new(child)?);
        }
        Ok(())
    }

    pub(super) fn output(_: &Path, root: &File, relative: &str) -> Result<File> {
        fn invalid(e: Errno) -> Error {
            match e {
                Errno::LOOP | Errno::MLINK | Errno::NXIO | Errno::NAMETOOLONG => {
                    Error::InvalidOutput
                }
                other => path_error(other.into(), Error::InvalidOutput),
            }
        }
        // openat with one component at a time avoids following intermediate
        // symlinks, including when a directory changes between two opens.
        let mut dir = None;
        let mut parts = relative.split('/').peekable();
        while let Some(name) = parts.next() {
            let last = parts.peek().is_none();
            let parent = dir.as_ref().unwrap_or(root);
            let flags = if last {
                // Avoid opening devices, FIFOs or sockets even transiently.
                // Still check the actual handle after opening.
                let entry = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(invalid)?;
                if FileType::from_raw_mode(entry.st_mode) != FileType::RegularFile {
                    return Err(Error::InvalidOutput);
                }
                FLAGS
            } else {
                FLAGS | OFlags::DIRECTORY
            };
            let fd = openat(parent, name, flags, Mode::empty()).map_err(invalid)?;
            let file = File::from(fd);
            if last {
                let metadata = file.metadata()?;
                if metadata.is_file() && metadata.nlink() == 1 {
                    return Ok(file);
                }
                break;
            }
            dir = Some(file);
        }
        Err(Error::InvalidOutput)
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE,
        GetFileInformationByHandle,
    };

    fn info(handle: &File) -> Result<BY_HANDLE_FILE_INFORMATION> {
        let mut status = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: the borrowed file remains open and status is writable.
        let ok = unsafe { GetFileInformationByHandle(handle.as_raw_handle(), &mut status) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if status.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(Error::InvalidOutput);
        }
        Ok(status)
    }

    fn open(path: &Path) -> Result<File> {
        File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .map_err(|e| path_error(e, Error::InvalidOutput))
    }

    pub(super) fn directory(path: &Path) -> Result<File> {
        let file = open(path)?;
        info(&file)?;
        if !file.metadata()?.is_dir() {
            return Err(Error::InvalidOutput);
        }
        Ok(file)
    }

    pub(super) fn check(path: &Path, handle: &File) -> Result<()> {
        let id = |file: &File| {
            info(file).map(|v| (v.dwVolumeSerialNumber, v.nFileIndexHigh, v.nFileIndexLow))
        };
        let current = directory(path).map_err(|e| match e {
            Error::InvalidOutput => Error::WorkspaceChanged,
            other => other,
        })?;
        if id(&current)? != id(handle)? {
            return Err(Error::WorkspaceChanged);
        }
        Ok(())
    }

    pub(super) fn close(dir: TempDir, handle: File) -> Result<()> {
        drop(handle);
        dir.close()?;
        Ok(())
    }

    pub(super) fn output(root: &Path, _: &File, relative: &str) -> Result<File> {
        let mut path = root.to_owned();
        // Deny rename/delete on each open directory through the final open.
        let mut dirs = Vec::new();
        let mut parts = relative.split('/').peekable();
        while let Some(name) = parts.next() {
            if name.ends_with(['.', ' ']) {
                return Err(Error::InvalidOutput);
            }
            path.push(name);
            if parts.peek().is_some() {
                dirs.push(directory(&path)?);
                continue;
            }
            let file = open(&path)?;
            if info(&file)?.nNumberOfLinks == 1 && file.metadata()?.is_file() {
                return Ok(file);
            }
        }
        Err(Error::InvalidOutput)
    }
}

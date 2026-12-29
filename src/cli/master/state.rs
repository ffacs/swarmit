//! Acquire ownership before any SQLite recovery. A second instance must
//! not reset an in-flight planning ticket or reclaim leases on startup.
use std::{
    fs::{self, File, TryLockError},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use swarmit::{
    artifact::Shared,
    store::Store,
    writer::{Writer, WriterThread},
};
use tokio_util::sync::CancellationToken;

use super::config::Config;

pub(super) struct State {
    root: PathBuf,
    _lock: File,
}

impl State {
    pub fn acquire(path: &Path) -> Result<Self> {
        private_dir(path)?;
        let root = path.canonicalize()?;
        let lock = private_file(&root.join("master.lock"))?;
        match lock.try_lock() {
            Ok(()) => (),
            Err(TryLockError::WouldBlock) => bail!("another Master owns this state directory"),
            Err(TryLockError::Error(e)) => return Err(e).context("cannot lock Master state"),
        }
        Ok(Self { root, _lock: lock })
    }

    pub async fn recover(
        &self,
        config: &Config,
        stop: CancellationToken,
    ) -> Result<(Writer, WriterThread)> {
        let mount = config.shared.clone();
        let database = self.root.join("master.db");
        let attachments = self.root.join("attachments");
        // Even with zero deliveries, a completed launch leaves a unique
        // attachment directory bound to the database. Never silently
        // replace a lost journal of leases and receipts with a fresh one.
        if attachments.try_exists()? && fs::read_dir(&attachments)?.next().transpose()?.is_some() {
            ensure!(
                database.is_file() && database.metadata()?.len() > 0,
                "existing Master state has a missing or empty database"
            );
        }
        private_file(&database)?;
        let policy = config.policy();
        let max_bytes = config.max_attachment_bytes;
        let projects = config.seeds();
        let state = Writer::start(move || {
            let shared = mount.map(Shared::open).transpose()?;
            Store::open_master(
                database,
                policy,
                &projects,
                shared,
                (&attachments, max_bytes),
                &stop,
            )
        })
        .await
        .context("cannot restore Master state")?;
        Ok(state)
    }
}

fn private_dir(path: &Path) -> Result<()> {
    let mut options = fs::DirBuilder::new();
    options.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        options.mode(0o700);
    }
    options
        .create(path)
        .context("cannot create Master directory")
}

fn private_file(path: &Path) -> Result<File> {
    match fs::symlink_metadata(path) {
        Ok(info) => ensure!(info.is_file(), "expected a regular Master state file"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    let mut options = File::options();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = options
        .open(path)
        .context("cannot open Master state file")?;
    let metadata = file.metadata()?;
    ensure!(metadata.is_file(), "expected a regular Master state file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(metadata.nlink() == 1, "Master files cannot be hard-linked");
    }
    Ok(file)
}

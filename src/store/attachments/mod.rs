//! Master-owned immutable files. Transfers operate on owned handles after the
//! writer returns. SQLite contains descriptors and opaque keys, never data.
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::path::PathBuf;
use std::sync::Arc;

use super::*;

mod transfer;
mod upload;
pub use transfer::Download;
pub(super) use transfer::{bind, check_selection, inputs};
pub use upload::{PreparedUpload, Upload, UploadHeader};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub attachment_id: String,
    pub name: String,
    pub size_bytes: u64,
    pub sha256: String,
}

pub(super) struct Storage {
    directory: PathBuf,
    max_bytes: u64,
    _lock: File,
}

fn opaque_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn valid_key(key: &str) -> bool {
    uuid::Uuid::try_parse(key).is_ok_and(|id| id.to_string() == key)
}

pub(crate) fn valid_name(name: &str) -> bool {
    !name.trim().is_empty() && !matches!(name, "." | "..") && !name.contains(['/', '\\', '\0'])
}

impl Storage {
    fn path(&self, key: &str) -> Result<PathBuf> {
        if !valid_key(key) {
            return Err(Error::InconsistentStorage);
        }
        Ok(self.directory.join(format!("{key}.blob")))
    }

    /// Called once, under the directory lock, before any transfers can start.
    /// Only this database's generated object names are eligible for removal.
    fn recover(&self, db: &Connection) -> Result<()> {
        let mut known: HashMap<String, u64> = db
            .prepare(
                "SELECT f.storage_key,f.size_bytes FROM attachments f
                 JOIN attempts a USING(project_id,task_id,lease_id)
                 LEFT JOIN delivery_attachments d USING(project_id,attachment_id)
                 WHERE a.ended_at IS NULL OR d.attachment_id IS NOT NULL",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let mut orphaned = Vec::new();
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(key) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".blob"))
                .filter(|k| valid_key(k))
            else {
                continue;
            };
            if !entry.file_type()?.is_file() {
                return Err(Error::InconsistentStorage);
            }
            if let Some(size) = known.remove(key) {
                if entry.metadata()?.len() != size {
                    return Err(Error::InconsistentStorage);
                }
            } else {
                orphaned.push(entry.path());
            }
        }
        if !known.is_empty() {
            return Err(Error::InconsistentStorage);
        }
        // Only after the directory has passed validation may recovery
        // discard the metadata for unused uploads. Unlink after commit.
        db.execute(
            "DELETE FROM attachments AS f WHERE EXISTS (
                SELECT 1 FROM attempts a WHERE a.project_id=f.project_id
                AND a.task_id=f.task_id AND a.lease_id=f.lease_id AND a.ended_at IS NOT NULL
             ) AND NOT EXISTS (
                SELECT 1 FROM delivery_attachments d
                WHERE d.project_id=f.project_id AND d.attachment_id=f.attachment_id
             )",
            [],
        )?;
        db.execute("DELETE FROM attachment_cleanup", [])?;
        for path in orphaned {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}

impl Store {
    /// Set up the attachment directory once during Master startup. Its UUID
    /// namespaces files even when two databases use the same parent.
    pub fn enable_attachments(&mut self, root: impl AsRef<Path>, max_bytes: u64) -> Result<()> {
        if self.storage.is_some() || max_bytes > i64::MAX as u64 {
            return Err(Error::StorageUnavailable);
        }
        self.db.execute(
            "INSERT OR IGNORE INTO attachment_storage(singleton,directory_id) VALUES (1,?1)",
            [opaque_id()],
        )?;
        let id: String = self.db.query_row(
            "SELECT directory_id FROM attachment_storage WHERE singleton=1",
            [],
            |r| r.get(0),
        )?;
        if !valid_key(&id) {
            return Err(Error::InconsistentStorage);
        }
        create_root(&std::path::absolute(&root)?)?;
        let base = root.as_ref().canonicalize()?;
        let directory = base.join(id);
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&directory) {
            Ok(()) => (),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(&directory)?.is_dir() {
                    return Err(Error::InconsistentStorage);
                }
            }
            Err(e) => return Err(e.into()),
        }
        sync_directory(&base)?;
        let lock = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(directory.join(".lock"))?;
        lock.try_lock().map_err(|_| Error::StorageUnavailable)?;
        let storage = Storage {
            directory,
            max_bytes,
            _lock: lock,
        };
        storage.recover(&self.db)?;
        self.storage = Some(Arc::new(storage));
        Ok(())
    }

    /// Preflight and in-flight checks are not renewals. Observing a deadline
    /// must still fence the old lease if the Master clock is later corrected.
    pub fn check_transfer(&mut self, call: Call<'_>, binding: &Binding) -> Result<()> {
        call.authorize(Role::Slave)?;
        let now = self.reclaim_due(call.project)?;
        leases::live_expiry(&self.db, call, binding, now)?;
        Ok(())
    }
}

// Persist each directory entry before creating its child. Re-sync the parent
// of an existing entry too, in case a previous attempt failed just after mkdir.
fn create_root(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !path.try_exists()? {
            create_root(parent)?;
            fs::create_dir_all(path)?;
        }
        sync_directory(parent)?;
    }
    Ok(())
}

fn sync_directory(directory: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = directory;
    Ok(())
}

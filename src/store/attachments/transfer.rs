use std::collections::{BTreeMap, HashSet};

use super::*;

pub(in crate::store) fn check_selection(
    db: &Connection,
    call: Call<'_>,
    binding: &Binding,
    ids: &[String],
) -> Result<Vec<(String, u64)>> {
    let mut selected = Vec::new();
    if ids.is_empty() {
        return Ok(selected);
    }
    let mut names = HashSet::new();
    let mut lookup = db.prepare_cached(
        "SELECT name,storage_key,size_bytes FROM attachments f
         WHERE f.project_id=?1 AND f.attachment_id=?2 AND f.task_id=?3
           AND f.lease_id=?4 AND f.holder=?5 AND NOT EXISTS(
            SELECT 1 FROM delivery_attachments d
            WHERE d.project_id=f.project_id AND d.attachment_id=f.attachment_id)",
    )?;
    for id in ids {
        let (name, key, size) = lookup
            .query_row(
                [
                    call.project,
                    id,
                    &binding.task_id,
                    &binding.lease_id,
                    call.caller,
                ],
                |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or(Rejection::UnavailableAttachment)?;
        // Each ID has one immutable name, so this catches repeated IDs too.
        if !names.insert(name) {
            return Err(Rejection::UnavailableAttachment.into());
        }
        selected.push((key, size));
    }
    Ok(selected)
}

pub(in crate::store) fn bind(
    db: &Connection,
    project: &str,
    delivery: &str,
    ids: &[String],
) -> Result<()> {
    for (position, id) in ids.iter().enumerate() {
        db.execute(
            "INSERT INTO delivery_attachments(project_id,delivery_id,position,attachment_id)
             VALUES (?1,?2,?3,?4)",
            params![project, delivery, position, id],
        )?;
    }
    Ok(())
}

fn descriptor(row: &rusqlite::Row<'_>) -> rusqlite::Result<Attachment> {
    Ok(Attachment {
        attachment_id: row.get(0)?,
        name: row.get(1)?,
        size_bytes: row.get(2)?,
        sha256: row.get(3)?,
    })
}

pub(in crate::store) fn published(
    db: &Connection,
    project: &str,
    delivery: &str,
    offset: u64,
    mut accept: impl FnMut(Attachment) -> bool,
) -> Result<bool> {
    let mut query = db.prepare_cached(
        "SELECT f.attachment_id,f.name,f.size_bytes,f.sha256
             FROM delivery_attachments a JOIN attachments f USING(project_id,attachment_id)
             WHERE a.project_id=?1 AND a.delivery_id=?2 AND a.position>=?3 ORDER BY a.position",
    )?;
    for file in query.query_map(params![project, delivery, offset], descriptor)? {
        if !accept(file?) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(in crate::store) fn inputs(
    db: &Connection,
    project: &str,
    consumer: &str,
    budget: &mut usize,
) -> Result<BTreeMap<String, Vec<Attachment>>> {
    let mut stmt = db.prepare_cached(
        "SELECT attachment_id,name,size_bytes,sha256,producer_id FROM current_input_files
         WHERE project_id=?1 AND consumer_id=?2 ORDER BY producer_id,position",
    )?;
    let mut out = BTreeMap::<String, Vec<Attachment>>::new();
    let mut rows = stmt.query([project, consumer])?;
    while let Some(row) = rows.next()? {
        let file = descriptor(row)?;
        for field in [&file.attachment_id, &file.name, &file.sha256] {
            *budget = budget
                .checked_sub(field.len())
                .ok_or(Error::AssignmentTooLarge)?;
        }
        out.entry(row.get(4)?).or_default().push(file);
    }
    Ok(out)
}

/// Returned to the transport, which opens and streams the file off the
/// writer thread and calls check_transfer while the download is active.
pub struct Download {
    path: PathBuf,
    descriptor: Attachment,
}

pub(crate) struct DownloadReader {
    download: Download,
    offset: u64,
    chunk_size: u64,
    hash: sha2::Sha256,
}

impl DownloadReader {
    pub(crate) fn next(mut self) -> Result<(Vec<u8>, Option<Self>)> {
        use sha2::Digest;
        let expected = self.download.descriptor();
        let bytes = self.chunk_size.min(expected.size_bytes - self.offset);
        let mut data = vec![0; bytes as usize];
        // Also open and validate a declared zero-length object.
        self.download.read_at(self.offset, &mut data)?;
        self.offset += bytes;
        self.hash.update(&data);
        let next = if self.offset == expected.size_bytes {
            if !expected.matches_sha256(&self.hash.finalize()) {
                return Err(Error::InconsistentStorage);
            }
            None
        } else {
            Some(self)
        };
        Ok((data, next))
    }
}

impl Download {
    // The gRPC envelope reserves one tag byte and up to three length
    // bytes at this maximum chunk size. Both transports verify the digest
    // before releasing the last chunk.
    pub(crate) fn reader(self, available: usize) -> DownloadReader {
        DownloadReader {
            download: self,
            offset: 0,
            chunk_size: available.min(256 * 1024) as u64,
            hash: Default::default(),
        }
    }

    pub fn descriptor(&self) -> &Attachment {
        &self.descriptor
    }

    pub fn open(self) -> Result<File> {
        self.open_checked()
    }

    /// The demand-driven transport holds no file descriptor while an
    /// authenticated consumer is stalled between chunks.
    pub(crate) fn read_at(&self, offset: u64, data: &mut [u8]) -> Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = self.open_checked()?;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(data)?;
        Ok(())
    }

    fn open_checked(&self) -> Result<File> {
        #[cfg(not(unix))]
        {
            let meta = fs::symlink_metadata(&self.path).map_err(file_error)?;
            if !meta.is_file() || meta.len() != self.descriptor.size_bytes {
                return Err(Error::InconsistentStorage);
            }
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(&self.path).map_err(file_error)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() != self.descriptor.size_bytes {
            return Err(Error::InconsistentStorage);
        }
        Ok(file)
    }
}

impl Storage {
    fn checked_path(&self, key: &str, size: u64) -> Result<PathBuf> {
        let path = self.path(key)?;
        let meta = fs::symlink_metadata(&path).map_err(file_error)?;
        if !meta.is_file() || meta.len() != size {
            return Err(Error::InconsistentStorage);
        }
        Ok(path)
    }
}

fn file_error(error: std::io::Error) -> Error {
    if error.kind() == std::io::ErrorKind::NotFound {
        return Error::InconsistentStorage;
    }
    #[cfg(unix)]
    if error.raw_os_error() == Some(libc::ELOOP) {
        return Error::InconsistentStorage;
    }
    Error::Io(error)
}

fn authorized_file(
    db: &Connection,
    call: Call<'_>,
    binding: &Binding,
    id: &str,
    now: i64,
) -> Result<(Attachment, String, i64)> {
    let expires_at = leases::live_expiry(db, call, binding, now)?;
    let (file, key) = db
        .prepare_cached(
            "SELECT attachment_id,name,size_bytes,sha256,storage_key FROM current_input_files
             WHERE project_id=?1 AND consumer_id=?2 AND attachment_id=?3",
        )?
        .query_row([call.project, &binding.task_id, id], |row| {
            Ok((descriptor(row)?, row.get(4)?))
        })
        .optional()?
        .ok_or(Rejection::UnavailableAttachment)?;
    Ok((file, key, expires_at))
}

impl Store {
    /// The writer is serialized, but performs filesystem checks before the
    /// transaction. The caller defers this result until after lease and
    /// selection checks so deterministic rejections still get receipts.
    pub(in crate::store) fn inspect_uploads(
        &self,
        call: Call<'_>,
        binding: &Binding,
        ids: &[String],
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        call.authorize(Role::Slave)?;
        if self.has_delivery_receipt(call)? {
            return Ok(());
        }
        let storage = self.storage.as_ref().ok_or(Error::StorageUnavailable)?;
        for (key, size) in check_selection(&self.db, call, binding, ids)? {
            storage.checked_path(&key, size)?;
        }
        Ok(())
    }

    pub fn download_attachment(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        id: &str,
    ) -> Result<Download> {
        self.download_attachment_with_expiry(call, binding, id)
            .map(|(download, _)| download)
    }

    pub(crate) fn download_attachment_with_expiry(
        &mut self,
        call: Call<'_>,
        binding: &Binding,
        id: &str,
    ) -> Result<(Download, i64)> {
        call.authorize(Role::Slave)?;
        let storage = self.storage.clone().ok_or(Error::StorageUnavailable)?;
        let mut fresh = None;
        let reference = self.write(
            call,
            Role::Slave,
            "DownloadAttachment",
            &(binding, id),
            |db, _, now| {
                let (file, key, expires_at) = authorized_file(db, call, binding, id, now)?;
                let attachment_id = file.attachment_id.clone();
                fresh = Some((file, key, expires_at));
                Ok((attachment_id, |_: &mut Schedule| {}))
            },
        )?;
        // A successful receipt is a reference, never a reusable grant.
        let (descriptor, key, expires_at) = match fresh {
            Some(found) => found,
            None => authorized_file(&self.db, call, binding, &reference, self.observed_at)?,
        };
        let path = storage.path(&key)?;
        Ok((Download { path, descriptor }, expires_at))
    }

    pub fn download_task_attachment(
        &self,
        call: Call<'_>,
        task: &str,
        id: &str,
    ) -> Result<Download> {
        call.authorize(Role::Admin)?;
        let storage = self.storage.as_ref().ok_or(Error::StorageUnavailable)?;
        let (descriptor, key): (Attachment, String) = self
            .db
            .prepare_cached(
                "SELECT f.attachment_id,f.name,f.size_bytes,f.sha256,f.storage_key
                 FROM deliveries d JOIN delivery_attachments a USING(project_id,delivery_id)
                 JOIN attachments f USING(project_id,attachment_id)
                 WHERE d.project_id=?1 AND d.task_id=?2 AND d.status='DONE'
                   AND f.attachment_id=?3 AND f.task_id=d.task_id AND f.lease_id=d.lease_id",
            )?
            .query_row([call.project, task, id], |row| {
                Ok((descriptor(row)?, row.get(4)?))
            })
            .optional()?
            .ok_or(Rejection::UnavailableAttachment)?;
        let path = storage.path(&key)?;
        Ok(Download { path, descriptor })
    }

    pub(in crate::store) fn try_cleanup_uploads(&mut self, project: &str) {
        let Some(storage) = self.storage.as_ref() else {
            return;
        };
        if let Err(error) = discard_staging(&mut self.db, project, storage) {
            tracing::warn!(project_id=project,%error,"unused attachment cleanup deferred");
        }
    }
}

fn discard_staging(db: &mut Connection, project: &str, storage: &Storage) -> Result<()> {
    if !db
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM attachment_cleanup WHERE project_id=?1)")?
        .query_row([project], |r| r.get::<_, bool>(0))?
    {
        return Ok(());
    }
    let tx = db.transaction()?;
    let keys = tx
        .prepare_cached(
            "DELETE FROM attachments AS f WHERE project_id=?1
         AND lease_id IN (SELECT lease_id FROM attachment_cleanup WHERE project_id=?1)
         AND NOT EXISTS(SELECT 1 FROM delivery_attachments d
             WHERE d.project_id=f.project_id AND d.attachment_id=f.attachment_id)
         RETURNING storage_key",
        )?
        .query_map([project], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    tx.prepare_cached("DELETE FROM attachment_cleanup WHERE project_id=?1")?
        .execute([project])?;
    tx.commit()?;
    // No file I/O inside the write transaction. A crash or unlink failure
    // here leaves only an orphan that startup recovery can remove safely.
    for key in keys {
        if let Err(error) = storage
            .path(&key)
            .and_then(|path| fs::remove_file(path).map_err(Error::Io))
        {
            tracing::warn!(project_id=project,%error,"orphaned attachment cleanup deferred");
        }
    }
    Ok(())
}

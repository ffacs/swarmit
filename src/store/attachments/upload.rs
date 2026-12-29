use std::io::Write;

use super::*;

const METHOD: &str = "UploadAttachment";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadHeader {
    pub binding: Binding,
    pub name: String,
    pub size_bytes: u64,
    pub sha256: String,
}

// The key, identity, directory and header remain private across the transfer.
// A caller cannot prepare a file under another lease and swap in a new header.
struct Ticket {
    storage: Arc<Storage>,
    project: String,
    caller: String,
    request: String,
    header: UploadHeader,
    replay: bool,
}

struct Temporary {
    key: String,
    path: PathBuf,
    keep: bool,
    cleanup: Option<tokio::runtime::Handle>,
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if self.keep {
            return;
        }
        let path = std::mem::take(&mut self.path);
        let remove = move || {
            if let Err(error) = fs::remove_file(path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(%error,"temporary attachment cleanup deferred");
            }
        };
        if let Some(runtime) = self.cleanup.take() {
            runtime.spawn_blocking(remove);
        } else {
            remove();
        }
    }
}

pub struct Upload {
    file: Option<File>,
    scratch: Option<Temporary>,
    ticket: Ticket,
    bytes: u64,
    hash: Sha256,
    failed: bool,
}

pub struct PreparedUpload {
    scratch: Option<Temporary>,
    ticket: Ticket,
    digest: String,
}

impl Upload {
    /// Replays are hashed without materializing a second file.
    pub fn is_replay(&self) -> bool {
        self.ticket.replay
    }

    fn open_if_needed(&mut self) -> Result<()> {
        if !self.is_replay() && self.file.is_none() {
            let key = opaque_id();
            let path = self.ticket.storage.path(&key)?;
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            self.file = Some(options.open(&path)?);
            self.scratch = Some(Temporary {
                key,
                path,
                keep: false,
                cleanup: None,
            });
        }
        Ok(())
    }

    /// Called by a blocking file worker, never on the SQLite writer.
    pub fn write_chunk(&mut self, bytes: &[u8]) -> Result<()> {
        if self.failed {
            return Err(Rejection::InvalidAttachment.into());
        }
        self.failed = true;
        let size = self
            .bytes
            .checked_add(bytes.len() as u64)
            .ok_or(Rejection::AttachmentTooLarge)?;
        if !self.is_replay() && size > self.ticket.storage.max_bytes {
            return Err(Rejection::AttachmentTooLarge.into());
        }
        if size > self.ticket.header.size_bytes {
            return Err(if self.is_replay() {
                Rejection::RequestConflict
            } else {
                Rejection::InvalidAttachment
            }
            .into());
        }
        self.open_if_needed()?;
        if let Some(file) = &mut self.file {
            file.write_all(bytes)?;
        }
        self.hash.update(bytes);
        self.bytes = size;
        self.failed = false;
        Ok(())
    }

    /// An interrupted stream gets no receipt. A complete stream, including
    /// a digest mismatch, is resolved against the receipt in the writer.
    pub fn finish(mut self) -> Result<PreparedUpload> {
        if self.failed || self.bytes != self.ticket.header.size_bytes {
            return Err(Rejection::InvalidAttachment.into());
        }
        self.open_if_needed()?;
        let digest = crate::hex(&self.hash.finalize());
        if let Some(file) = self.file.take()
            && digest.eq_ignore_ascii_case(&self.ticket.header.sha256)
        {
            file.sync_all()?;
            drop(file);
            sync_directory(&self.ticket.storage.directory)?;
        }
        Ok(PreparedUpload {
            scratch: self.scratch,
            ticket: self.ticket,
            digest,
        })
    }
}

impl PreparedUpload {
    /// A duplicate or rejected upload may be dropped by the SQLite thread.
    /// The async transport supplies its blocking pool for that final unlink.
    pub(crate) fn defer_discard(&mut self, runtime: tokio::runtime::Handle) {
        if let Some(scratch) = &mut self.scratch {
            scratch.cleanup = Some(runtime);
        }
    }

    // Persist even a rejected complete request's header. The deferred key
    // ties it to a receipt created outside the operation's savepoint.
    fn bind_header(&self, db: &Connection, call: Call<'_>) -> Result<()> {
        if !self.ticket.replay {
            let hash = Sha256::digest(serde_json::to_vec(&self.ticket.header)?);
            db.execute(
                "INSERT INTO upload_headers(project_id,caller_id,request_id,fingerprint)
                 VALUES (?1,?2,?3,?4) ON CONFLICT DO NOTHING",
                params![call.project, call.caller, call.request_id, hash.as_slice()],
            )?;
        }
        Ok(())
    }

    fn stage(&self, db: &Connection, call: Call<'_>, now: i64, id: &str) -> Result<Attachment> {
        let header = &self.ticket.header;
        let binding = &header.binding;
        leases::live_expiry(db, call, binding, now)?;
        if !self.digest.eq_ignore_ascii_case(&header.sha256) {
            return Err(Rejection::InvalidAttachment.into());
        }
        let scratch = self.scratch.as_ref().ok_or(Error::InconsistentStorage)?;
        db.execute(
            "INSERT INTO attachments(project_id,attachment_id,task_id,lease_id,holder,
                                     name,size_bytes,sha256,storage_key)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                call.project,
                id,
                binding.task_id,
                binding.lease_id,
                call.caller,
                header.name,
                header.size_bytes,
                self.digest,
                scratch.key
            ],
        )?;
        Ok(Attachment {
            attachment_id: id.into(),
            name: header.name.clone(),
            size_bytes: header.size_bytes,
            sha256: self.digest.clone(),
        })
    }
}

impl Store {
    pub fn begin_upload(&mut self, call: Call<'_>, header: UploadHeader) -> Result<Upload> {
        call.authorize(Role::Slave)?;
        let prior = self
            .db
            .query_row(
                "SELECT fingerprint FROM upload_headers
             WHERE project_id=?1 AND caller_id=?2 AND request_id=?3",
                [call.project, call.caller, call.request_id],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        // Even a rejected complete stream binds the exact size and header.
        // A valid replay remains bounded if the upload limit later changes.
        let replay = prior.is_some();
        if let Some(expected) = prior
            && expected != Sha256::digest(serde_json::to_vec(&header)?).as_slice()
        {
            return Err(Rejection::RequestConflict.into());
        }
        let storage = self.storage.clone().ok_or(Error::StorageUnavailable)?;
        if !replay {
            self.check_transfer(call, &header.binding)?;
            if !valid_name(&header.name)
                || header.sha256.len() != 64
                || !header.sha256.bytes().all(|ch| ch.is_ascii_hexdigit())
            {
                return Err(Rejection::InvalidAttachment.into());
            }
            if header.size_bytes > storage.max_bytes {
                return Err(Rejection::AttachmentTooLarge.into());
            }
        }
        Ok(Upload {
            file: None,
            scratch: None,
            failed: false,
            bytes: 0,
            hash: Sha256::new(),
            ticket: Ticket {
                header,
                storage,
                project: call.project.into(),
                caller: call.caller.into(),
                request: call.request_id.into(),
                replay,
            },
        })
    }

    pub fn commit_upload(
        &mut self,
        call: Call<'_>,
        mut upload: PreparedUpload,
    ) -> Result<Attachment> {
        call.authorize(Role::Slave)?;
        let ticket = &upload.ticket;
        if ticket.project != call.project
            || ticket.caller != call.caller
            || ticket.request != call.request_id
            || !self
                .storage
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(s, &ticket.storage))
        {
            return Err(Error::Forbidden);
        }
        let header = &ticket.header;
        let binding = &header.binding;
        let id = opaque_id();
        let result = self.write_checked(
            call,
            Role::Slave,
            METHOD,
            &(header, &upload.digest),
            |db| upload.bind_header(db, call),
            |db, _, now| Ok((upload.stage(db, call, now, &id)?, |_: &mut Schedule| {})),
        );
        if let Some(scratch) = &mut upload.scratch {
            scratch.keep = match &result {
                Ok(saved) => saved.attachment_id == id,
                // An uncertain commit must never lose a file with a durable
                // row. Startup recovery can remove any unreferenced file.
                Err(Error::Database(_)) => self
                    .db
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM attachments WHERE storage_key=?1)",
                        [&scratch.key],
                        |r| r.get(0),
                    )
                    .unwrap_or(true),
                Err(_) => false,
            };
        }
        let saved = result?;
        leases::live_expiry(&self.db, call, binding, self.observed_at)?;
        Ok(saved)
    }
}

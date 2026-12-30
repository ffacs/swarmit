//! A replay always starts at byte zero on the file that was hashed. Never
//! resolve the Worker-provided path again, even after an ambiguous reply.
use std::{collections::HashSet, fs::File, io, sync::Arc};

use sha2::{Digest, Sha256};
use tokio::{sync::mpsc, time};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use super::{transfer::*, *};
use rpc::{UploadAttachmentRequest as Frame, upload_attachment_request::Part};
use store::{Attachment, Binding};

struct Source {
    file: File,
    length: u64,
    // Close the file before releasing the owning directory, including if
    // a blocking read outlives a dropped upload.
    _workspace: Arc<Workspace>,
}

impl Source {
    fn check(&self) -> Result<()> {
        if self.file.metadata()?.len() != self.length {
            return Err(Error::InvalidOutput);
        }
        Ok(())
    }

    fn chunk(&self, offset: u64) -> Result<Vec<u8>> {
        let mut bytes = vec![0; (self.length - offset).min(CHUNK as u64) as usize];
        let count = loop {
            match crate::artifact::read_at(&self.file, &mut bytes, offset) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => break other?,
            }
        };
        if count == 0 {
            return Err(Error::InvalidOutput);
        }
        bytes.truncate(count);
        if offset + count as u64 == self.length {
            self.check()?;
        }
        Ok(bytes)
    }

    fn hash(&self, cancel: &CancellationToken) -> Result<String> {
        let mut hash = Sha256::new();
        let mut buf = vec![0u8; self.length.min(CHUNK as u64) as usize];
        let mut offset = 0;
        while offset < self.length {
            active(cancel)?;
            let want = (self.length - offset).min(buf.len() as u64) as usize;
            let count = loop {
                match crate::artifact::read_at(&self.file, &mut buf[..want], offset) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    other => break other?,
                }
            };
            if count == 0 {
                return Err(Error::InvalidOutput);
            }
            offset += count as u64;
            hash.update(&buf[..count]);
        }
        self.check()?;
        active(cancel)?;
        Ok(crate::hex(&hash.finalize()))
    }
}

pub struct Upload {
    client: service::Client,
    source: Arc<Source>,
    header: rpc::UploadHeader,
}

impl Remote {
    /// Prepare one replayable upload after the Worker has exited.
    pub async fn prepare_upload(
        &self,
        request_id: &str,
        binding: &Binding,
        workspace: Arc<Workspace>,
        relative: &str,
        cancel: &CancellationToken,
    ) -> Result<Upload> {
        active(cancel)?;
        if request_id.trim().is_empty() {
            return Err(Error::InvalidDelivery("missing upload request ID"));
        }
        let name = Workspace::attachment_name(relative)?.to_owned();
        let relative = relative.to_owned();
        let stop = cancel.clone();
        let (source, sha256) = blocking(move || {
            active(&stop)?;
            let file = workspace.open_output(&relative)?;
            let length = file.metadata()?.len();
            let source = Source {
                file,
                length,
                _workspace: workspace,
            };
            let hash = source.hash(&stop)?;
            Ok((source, hash))
        })
        .await?;
        active(cancel)?;
        let header = rpc::UploadHeader {
            project_id: self.project.clone(),
            request_id: request_id.into(),
            task_id: binding.task_id.clone(),
            lease_id: binding.lease_id.clone(),
            name,
            size_bytes: source.length,
            sha256,
        };
        Ok(Upload {
            client: self.client.clone(),
            source: Arc::new(source),
            header,
        })
    }

    /// Keep the Worker's order in the eventual delivery fingerprint. Only
    /// one descriptor and one bounded transfer are open at a time.
    pub async fn upload_outputs(
        &self,
        binding: &Binding,
        workspace: Arc<Workspace>,
        files: &[String],
        cancel: &CancellationToken,
    ) -> Result<Vec<String>> {
        active(cancel)?;
        let mut names = HashSet::new();
        for (index, path) in files.iter().enumerate() {
            if index > 0 && index.is_multiple_of(256) {
                tokio::task::yield_now().await;
                active(cancel)?;
            }
            if !names.insert(Workspace::attachment_name(path)?) {
                return Err(Error::InvalidDelivery("duplicate attachment name"));
            }
        }
        let mut ids = vec![];
        let mut seen = HashSet::new();
        for relative in files {
            let upload = self
                .prepare_upload(
                    &uuid::Uuid::new_v4().to_string(),
                    binding,
                    workspace.clone(),
                    relative,
                    cancel,
                )
                .await?;
            let file = upload.send(cancel).await?;
            if !seen.insert(file.attachment_id.clone()) {
                return Err(Error::InvalidReply("duplicate attachment ID"));
            }
            ids.push(file.attachment_id);
        }
        Ok(ids)
    }
}

impl Upload {
    pub fn request_id(&self) -> &str {
        &self.header.request_id
    }

    pub async fn send(&self, cancel: &CancellationToken) -> Result<Attachment> {
        retry(cancel, || self.once(cancel)).await
    }

    async fn once(&self, cancel: &CancellationToken) -> Result<Attachment> {
        let source = self.source.clone();
        blocking(move || source.check()).await?;
        active(cancel)?;
        let (tx, rx) = mpsc::channel(4);
        tx.try_send(Frame {
            part: Some(Part::Header(self.header.clone())),
        })
        .map_err(|_| Error::Stopped)?;
        let mut stub = self.client.stream();
        let response = stub.upload_attachment(ReceiverStream::new(rx));
        tokio::pin!(response);

        let (chunk_tx, mut chunk_rx) = mpsc::channel::<Result<Vec<u8>>>(4);
        let reader_stop = cancel.child_token();
        let reader_source = self.source.clone();
        let reader_cancel = reader_stop.clone();
        let reader = tokio::task::spawn_blocking(move || {
            let mut offset = 0;
            while offset < reader_source.length {
                if reader_cancel.is_cancelled() {
                    return;
                }
                let next = reader_source.chunk(offset);
                let len = next.as_ref().map_or(0, Vec::len) as u64;
                let failed = next.is_err();
                if chunk_tx.blocking_send(next).is_err() || failed {
                    return;
                }
                offset += len;
            }
        });

        let mut offset = 0;
        let send_result: Result<()> = async {
            while offset < self.source.length {
                // Drive the RPC and producer together. Backpressure must stop
                // local reads. An early refusal must retain its gRPC detail.
                let permit = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(Error::Cancelled),
                    reply = &mut response => {
                        reply?;
                        return Err(Error::InvalidReply("early upload acceptance"));
                    }
                    slot = time::timeout(IDLE, tx.reserve()) => {
                        slot.map_err(|_| Status::deadline_exceeded("attachment upload idle"))?
                    }
                };
                let Ok(permit) = permit else { break };
                let Some(bytes) = chunk_rx.recv().await else {
                    return Err(Error::Stopped);
                };
                let bytes = bytes?;
                active(cancel)?;
                offset += bytes.len() as u64;
                permit.send(Frame {
                    part: Some(Part::Chunk(bytes)),
                });
            }
            Ok(())
        }
        .await;

        reader_stop.cancel();
        drop(chunk_rx);
        let _ = reader.await;
        send_result?;
        drop(tx);
        let reply = progress(cancel, response).await?.into_inner();
        if offset != self.source.length {
            return Err(Error::InvalidReply("incomplete upload acceptance"));
        }
        descriptor(&self.header, reply)
    }
}

fn descriptor(header: &rpc::UploadHeader, file: rpc::Attachment) -> Result<Attachment> {
    if file.attachment_id.is_empty()
        || file.attachment_id.trim() != file.attachment_id
        || file.name != header.name
        || file.size_bytes != header.size_bytes
        || !file.sha256.eq_ignore_ascii_case(&header.sha256)
    {
        return Err(Error::InvalidReply("upload descriptor"));
    }
    Ok(Attachment {
        attachment_id: file.attachment_id,
        name: file.name,
        size_bytes: file.size_bytes,
        sha256: header.sha256.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn descriptor_must_identify_these_exact_bytes_and_name() {
        let header = rpc::UploadHeader {
            name: "data".into(),
            size_bytes: 42,
            sha256: "af".repeat(32),
            ..Default::default()
        };
        let file = rpc::Attachment {
            attachment_id: "id".into(),
            name: "data".into(),
            size_bytes: 42,
            sha256: "AF".repeat(32),
        };
        assert_eq!(
            descriptor(&header, file.clone()).unwrap().sha256,
            header.sha256
        );
        for changed in [
            rpc::Attachment {
                attachment_id: " ".into(),
                ..file.clone()
            },
            rpc::Attachment {
                attachment_id: " id ".into(),
                ..file.clone()
            },
            rpc::Attachment {
                name: "other".into(),
                ..file.clone()
            },
            rpc::Attachment {
                size_bytes: 43,
                ..file.clone()
            },
            rpc::Attachment {
                sha256: "AB".repeat(32),
                ..file
            },
        ] {
            assert!(matches!(
                descriptor(&header, changed),
                Err(Error::InvalidReply(_))
            ));
        }
    }
}

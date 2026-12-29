//! Materialize direct inputs before starting the Worker. Keep names and
//! producer IDs in metadata only, even on case-insensitive filesystems.
use std::{collections::BTreeMap, fs, io::Write, path::Path, sync::Arc};

use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::time;
use tokio_util::sync::CancellationToken;

use super::{transfer::*, *};
use store::{Assignment, Attachment};

type Paths = BTreeMap<String, String>;

struct Batch {
    dir: TempDir,
    workspace: Arc<Workspace>,
}

impl Batch {
    // Keep both directory owners alive across an in-flight write even if
    // the caller drops its future. Normal cancellation joins every write.
    async fn disk<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let guard = self.clone();
        blocking(move || {
            let _guard = guard;
            work()
        })
        .await
    }

    fn finish(self, result: Result<Paths>, cancel: &CancellationToken) -> Result<Paths> {
        let result = result.and_then(|paths| {
            self.workspace.check()?;
            // Delay read-only attributes until every stream has succeeded.
            // No Worker has access to the private staging tree yet.
            for relative in paths.values() {
                active(cancel)?;
                let file = self.workspace.open_output(relative)?;
                let mut permissions = file.metadata()?.permissions();
                permissions.set_readonly(true);
                // Windows needs FILE_WRITE_ATTRIBUTES. Keep the checked
                // handle (which denies deletion) open during this operation.
                #[cfg(windows)]
                let file = {
                    let mut native = self.workspace.path().to_owned();
                    native.extend(relative.split('/'));
                    fs::File::options().write(true).open(native)?
                };
                file.set_permissions(permissions)?;
            }
            active(cancel)?;
            Ok(paths)
        });
        if result.is_err() {
            if let Err(error) = self.dir.close() {
                tracing::warn!(%error, "could not remove failed input batch");
            }
        } else {
            // Cleanup now belongs to the enclosing attempt.
            let _ = self.dir.keep();
        }
        result
    }
}

impl Remote {
    /// Pass the attempt's heartbeat token. To cancel, signal the token and
    /// await completion so all writes and failed-batch cleanup have finished.
    pub async fn download_inputs(
        &self,
        task: &Assignment,
        workspace: Arc<Workspace>,
        cancel: &CancellationToken,
    ) -> Result<Paths> {
        active(cancel)?;
        if task.input_attachments.is_empty() {
            return Ok(Paths::new());
        }
        let batch = blocking(move || {
            workspace.check()?;
            let dir = tempfile::Builder::new()
                .prefix("inputs-")
                .tempdir_in(workspace.path())?;
            Ok(Arc::new(Batch { dir, workspace }))
        })
        .await?;
        let result = self.download_batch(task, &batch, cancel).await;
        let batch = Arc::try_unwrap(batch).map_err(|_| Error::Stopped)?;
        let signal = cancel.clone();
        blocking(move || batch.finish(result, &signal)).await
    }

    async fn download_batch(
        &self,
        task: &Assignment,
        batch: &Arc<Batch>,
        cancel: &CancellationToken,
    ) -> Result<Paths> {
        let root = batch.dir.path();
        let prefix = root
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(Error::WorkspaceChanged)?;
        let mut paths = Paths::new();
        for (group, files) in task.input_attachments.values().enumerate() {
            active(cancel)?;
            let dir = root.join(group.to_string());
            let dir = batch
                .disk(move || {
                    fs::create_dir(&dir)?;
                    Ok(dir)
                })
                .await?;
            for (index, file) in files.iter().enumerate() {
                let request = rpc::DownloadAttachmentRequest {
                    project_id: self.project.clone(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                    task_id: task.binding.task_id.clone(),
                    lease_id: task.binding.lease_id.clone(),
                    attachment_id: file.attachment_id.clone(),
                };
                let path = dir.join(index.to_string());
                retry(cancel, || {
                    self.download(&request, file, batch, &path, cancel)
                })
                .await?;
                paths.insert(
                    file.attachment_id.clone(),
                    format!("{prefix}/{group}/{index}"),
                );
            }
        }
        Ok(paths)
    }

    async fn download(
        &self,
        request: &rpc::DownloadAttachmentRequest,
        expected: &Attachment,
        batch: &Arc<Batch>,
        path: &Path,
        cancel: &CancellationToken,
    ) -> Result<()> {
        // Bound even a malformed message before Protobuf allocates for it.
        let mut stub = self.client.bounded_stream(CHUNK + 4);
        let stream = progress(cancel, stub.download_attachment(request.clone()))
            .await?
            .into_inner();
        let dest = path.to_owned();
        let file = batch.disk(move || Ok(fs::File::create_new(dest)?)).await?;
        let result = receive(batch, file, stream, expected, cancel).await;
        if result.is_err() {
            let dest = path.to_owned();
            if let Err(error) = batch.disk(move || Ok(fs::remove_file(dest)?)).await {
                // Preserve the stream error, especially LEASE_LOST. If a
                // partial remains, create_new prevents a retry from using it.
                tracing::warn!(%error, "could not remove partial attachment");
            }
        }
        result
    }
}

async fn receive(
    batch: &Arc<Batch>,
    mut file: fs::File,
    mut stream: tonic::Streaming<rpc::AttachmentChunk>,
    expected: &Attachment,
    cancel: &CancellationToken,
) -> Result<()> {
    let mut hash = Sha256::new();
    let mut left = expected.size_bytes;
    while let Some(chunk) = progress(cancel, stream.message()).await? {
        if chunk.data.is_empty() || chunk.data.len() as u64 > left {
            return Err(Error::CorruptInput);
        }
        left -= chunk.data.len() as u64;
        (file, hash) = batch
            .disk(move || {
                file.write_all(&chunk.data)?;
                hash.update(&chunk.data);
                Ok((file, hash))
            })
            .await?;
    }
    if left != 0 || crate::hex(&hash.finalize()) != expected.sha256 {
        return Err(Error::CorruptInput);
    }
    batch.disk(move || Ok(file.flush()?)).await
}

async fn progress<T>(
    cancel: &CancellationToken,
    next: impl Future<Output = std::result::Result<T, Status>>,
) -> Result<T> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Error::Cancelled),
        result = time::timeout(IDLE, next) => Ok(result
            .map_err(|_| Status::deadline_exceeded("attachment download idle"))??),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_a_transfer_cannot_remove_a_batch_during_a_disk_write() {
        use std::time::Duration;
        let parent = tempfile::tempdir().unwrap();
        let workspace = Arc::new(Workspace::create(parent.path()).unwrap());
        let dir = tempfile::tempdir_in(workspace.path()).unwrap();
        let path = dir.path().to_owned();
        let batch = Arc::new(Batch { dir, workspace });
        let (started, ready) = tokio::sync::oneshot::channel();
        let (finish, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            batch
                .disk(move || {
                    started.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    Ok(())
                })
                .await
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(path.is_dir());
        finish.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while path.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn idle_downloads_are_bounded_and_cancel_during_backoff() {
        let token = CancellationToken::new();
        let start = time::Instant::now();
        let transfer = retry(&token, || progress::<()>(&token, std::future::pending()));
        let error = transfer.await.unwrap_err();
        assert!(matches!(error,Error::Rpc(ref s) if s.code() == tonic::Code::DeadlineExceeded));
        assert_eq!(
            start.elapsed(),
            3 * IDLE + std::time::Duration::from_secs(1)
        );
        let mut calls = 0;
        let interrupted = retry(&token, || {
            calls += 1;
            std::future::ready(Err::<(), _>(Error::CorruptInput))
        });
        let (result, ()) = tokio::join!(interrupted, async {
            time::sleep(std::time::Duration::from_millis(100)).await;
            token.cancel();
        });
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(calls, 1);
    }
}

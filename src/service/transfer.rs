use std::time::Duration;

use tokio::{sync::OwnedSemaphorePermit, time};
use tokio_stream::{Stream, StreamExt};

use super::*;
use crate::writer::WriterError;
use rpc::upload_attachment_request::Part;

const IDLE: Duration = Duration::from_secs(60);
const RECHECK: Duration = Duration::from_secs(1);

type Frame = Result<rpc::UploadAttachmentRequest, Status>;

async fn file_io<T: Send + 'static>(
    work: impl FnOnce() -> store::Result<T> + Send + 'static,
) -> Result<T, Status> {
    let result = tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| Status::unavailable("attachment I/O interrupted"))?;
    Ok(result
        .map_err(WriterError::Store)
        .map_err(AccessError::from)?)
}

fn malformed() -> Status {
    AccessError::Rejected(store::Rejection::InvalidAttachment).into()
}

fn idle() -> Status {
    Status::deadline_exceeded("attachment stream idle")
}

// Keep one chunk in flight. Cancellation between reads also closes the
// private file and removes it off the async executor.
struct Incoming<T: Send + 'static>(Option<(T, OwnedSemaphorePermit)>);

impl<T: Send + 'static> Drop for Incoming<T> {
    fn drop(&mut self) {
        if let Some(partial) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn_blocking(move || drop(partial));
        }
    }
}

impl Incoming<store::Upload> {
    async fn write(&mut self, bytes: Vec<u8>) -> Result<(), Status> {
        let (mut upload, slot) = self.0.take().expect("upload open");
        self.0 = Some(
            file_io(move || {
                upload.write_chunk(&bytes)?;
                Ok((upload, slot))
            })
            .await?,
        );
        Ok(())
    }

    async fn finish(mut self) -> Result<Incoming<store::PreparedUpload>, Status> {
        let (upload, slot) = self.0.take().expect("upload open");
        let runtime = tokio::runtime::Handle::current();
        file_io(move || {
            let mut prepared = upload.finish()?;
            prepared.defer_discard(runtime);
            Ok(Incoming(Some((prepared, slot))))
        })
        .await
    }
}

impl Incoming<store::PreparedUpload> {
    fn commit(
        mut self,
        s: &mut store::Store,
        call: store::Call<'_>,
    ) -> store::Result<store::Attachment> {
        let (upload, _slot) = self.0.take().expect("upload prepared");
        s.commit_upload(call, upload)
    }
}

async fn check_transfer(
    auth: &Authorized,
    binding: &store::Binding,
    replay: bool,
) -> Result<(), Status> {
    if replay {
        // Compare the stream digest before resolving any expired lease.
        auth.check()?;
    } else {
        let binding = binding.clone();
        auth.execute(move |s, c| s.check_transfer(c, &binding))
            .await?;
    }
    Ok(())
}

impl Master {
    pub async fn upload_attachment<S>(
        &self,
        request: Request<S>,
    ) -> Result<Response<rpc::Attachment>, Status>
    where
        S: Stream<Item = Frame> + Send + Unpin,
    {
        let credential = credential(&request)?;
        let worker_slot = worker_slot(request.metadata())?;
        let mut stream = request.into_inner();
        let first = time::timeout(IDLE, stream.next())
            .await
            .map_err(|_| idle())?
            .transpose()?
            .ok_or_else(malformed)?;
        let Some(Part::Header(header)) = first.part else {
            return Err(malformed());
        };
        let mut auth = self.gateway.authorize(
            &credential,
            &header.project_id,
            &header.request_id,
            Role::Slave,
        )?;
        if let Some(slot) = worker_slot {
            auth = auth.with_slave_slot(slot);
        }
        let slot = self
            .uploads
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::unavailable("attachment uploads busy"))?;
        let binding = store::Binding {
            task_id: header.task_id,
            lease_id: header.lease_id,
        };
        let input = store::UploadHeader {
            binding: binding.clone(),
            name: header.name,
            size_bytes: header.size_bytes,
            sha256: header.sha256,
        };
        let upload = auth.execute(move |s, c| s.begin_upload(c, input)).await?;
        let replay = upload.is_replay();
        let mut incoming = Incoming(Some((upload, slot)));
        let mut deadline = time::Instant::now() + IDLE;
        // Keep lease traffic independent of chunk size. Both begin_upload
        // and commit_upload also check the lease on the writer.
        let mut recheck = time::Instant::now() + RECHECK;
        loop {
            // An idle client must not keep a partial file after lease loss.
            // Keep the same read pending across authorization checks.
            let read = time::timeout_at(deadline, stream.next());
            tokio::pin!(read);
            let frame = loop {
                tokio::select! {
                    biased;
                    _ = time::sleep_until(recheck) => {
                        check_transfer(&auth, &binding, replay).await?;
                        recheck = time::Instant::now() + RECHECK;
                    },
                    frame = &mut read => break frame.map_err(|_| idle())?.transpose()?,
                }
            };
            // A ready stream can win the timeout poll at the deadline.
            if time::Instant::now() >= deadline {
                return Err(idle());
            }
            let Some(frame) = frame else { break };
            auth.check()?;
            let Some(Part::Chunk(bytes)) = frame.part else {
                return Err(malformed());
            };
            if bytes.is_empty() {
                // Empty separators are allowed but make no progress. Yield
                // even on replay, which only performs a synchronous ACL check.
                tokio::task::yield_now().await;
                continue;
            }
            incoming.write(bytes).await?;
            deadline = time::Instant::now() + IDLE;
        }
        auth.check()?;
        let ready = incoming.finish().await?;
        let saved = auth.execute(move |s, c| ready.commit(s, c)).await?;
        Ok(Response::new(saved.into()))
    }
}

struct LeaseGuard {
    binding: store::Binding,
    expires_at: i64,
    changes: tokio::sync::watch::Receiver<u64>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

struct Outgoing {
    auth: Authorized,
    lease: Option<LeaseGuard>,
    reads: Arc<Semaphore>,
    reader: Option<store::DownloadReader>,
}

impl Outgoing {
    async fn next(mut self) -> Result<Option<(rpc::AttachmentChunk, Self)>, Status> {
        let Some(reader) = self.reader.take() else {
            return Ok(None);
        };
        self.auth.check()?;
        // Queue without a file or buffer. Brief contention must not force
        // an in-progress consumer to start over from byte zero.
        let slot = time::timeout(IDLE, self.reads.clone().acquire_owned())
            .await
            .map_err(|_| Status::unavailable("attachment downloads busy"))?
            .map_err(|_| Status::unavailable("attachment downloads busy"))?;
        self.auth.check()?;
        // Keep the permit with the buffer until the last check completes.
        // A busy writer must not turn finished reads into an unbounded queue.
        let result = file_io(move || Ok((reader.next()?, slot))).await;
        // A client can pause before polling or lose its lease during disk I/O.
        // Only round-trip to the Writer when project state changed or the
        // observed lease deadline has been reached.
        if let Some(guard) = &mut self.lease {
            let changed = guard.changes.has_changed().unwrap_or(true);
            let now = (guard.clock)();
            if changed || now >= guard.expires_at {
                let _ = guard.changes.borrow_and_update();
                let binding = guard.binding.clone();
                guard.expires_at = self
                    .auth
                    .execute(move |s, c| s.check_transfer_expiry(c, &binding))
                    .await?;
            } else {
                self.auth.check()?;
            }
        } else {
            self.auth.check()?;
        }
        let ((data, next), _slot) = result?;
        self.reader = next;
        Ok((!data.is_empty()).then_some((rpc::AttachmentChunk { data }, self)))
    }
}

impl Master {
    pub async fn download_attachment(
        &self,
        request: Request<rpc::DownloadAttachmentRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<rpc::AttachmentChunk>>, Status> {
        let peer_limit = transport::receive_limit(request.metadata());
        let (auth, body) =
            self.request(request, Role::Slave, |r| (&r.project_id, &r.request_id))?;
        let available = self.response_limit.min(peer_limit?) - 4;
        let binding = store::Binding {
            task_id: body.task_id,
            lease_id: body.lease_id,
        };
        let key = binding.clone();
        let (download, expires_at, changes, clock) = auth
            .execute(move |s, c| {
                let (download, expires_at) =
                    s.download_attachment_with_expiry(c, &key, &body.attachment_id)?;
                Ok((
                    download,
                    expires_at,
                    s.subscribe_status(c.project),
                    s.clock(),
                ))
            })
            .await?;
        let lease = LeaseGuard {
            binding,
            expires_at,
            changes,
            clock,
        };
        Ok(self.stream_file(auth, Some(lease), download, available))
    }

    pub async fn download_task_attachment(
        &self,
        request: Request<rpc::DownloadTaskAttachmentRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<rpc::AttachmentChunk>>, Status> {
        let peer_limit = transport::receive_limit(request.metadata());
        let (auth, body) =
            self.request(request, Role::Admin, |r| (&r.project_id, &r.request_id))?;
        let available = self.response_limit.min(peer_limit?) - 4;
        let download = auth
            .execute(move |s, c| s.download_task_attachment(c, &body.task_id, &body.attachment_id))
            .await?;
        Ok(self.stream_file(auth, None, download, available))
    }

    fn stream_file(
        &self,
        auth: Authorized,
        lease: Option<LeaseGuard>,
        download: store::Download,
        available: usize,
    ) -> Response<tonic::codegen::BoxStream<rpc::AttachmentChunk>> {
        let stream = Outgoing {
            auth,
            lease,
            reads: self.reads.clone(),
            reader: Some(download.reader(available)),
        };
        Response::new(Box::pin(futures_util::stream::try_unfold(
            stream,
            Outgoing::next,
        )))
    }
}

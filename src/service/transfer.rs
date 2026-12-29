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
        let credential = credential(request.metadata())?;
        let mut stream = request.into_inner();
        let first = time::timeout(IDLE, stream.next())
            .await
            .map_err(|_| idle())?
            .transpose()?
            .ok_or_else(malformed)?;
        let Some(Part::Header(header)) = first.part else {
            return Err(malformed());
        };
        let auth = self.gateway.authorize(
            &credential,
            &header.project_id,
            &header.request_id,
            Role::Slave,
        )?;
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

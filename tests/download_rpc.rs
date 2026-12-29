mod common;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;

use stream::*;
use support::*;
use swarmit::{rpc::*, service::rejection};
use tokio_stream::StreamExt;
use tonic::{Code, Status, codegen::BoxStream};

async fn ready(data: &[u8]) -> (Fixture, Assignment, DownloadAttachmentRequest) {
    let f = fixture().await;
    let h = header(&f.a, "chart", data);
    let file = upload(&f.server, "worker", &h, &[data]).await.unwrap();
    f.publish(&[&file]).await;
    let next = assigned(&f.server, "next", "consumer").await;
    let body = DownloadAttachmentRequest {
        project_id: next.project_id.clone(),
        request_id: "download".into(),
        task_id: next.task_id.clone(),
        lease_id: next.lease_id.clone(),
        attachment_id: file.attachment_id,
    };
    (f, next, body)
}

async fn get(
    f: &Fixture,
    who: &str,
    body: &DownloadAttachmentRequest,
) -> Result<BoxStream<AttachmentChunk>, Status> {
    f.server
        .download_attachment(request(who, body.clone()))
        .await
        .map(tonic::Response::into_inner)
}

async fn read(f: &Fixture, body: &DownloadAttachmentRequest) -> Result<Vec<u8>, Status> {
    let mut chunks = get(f, "next", body).await?;
    let mut bytes = Vec::new();
    while let Some(chunk) = chunks.next().await {
        let data = chunk?.data;
        assert!(!data.is_empty() && data.len() <= 256 * 1024);
        bytes.extend_from_slice(&data);
    }
    Ok(bytes)
}

#[tokio::test]
async fn cancellation_and_concurrent_replays_restart_at_zero_without_renewing() {
    let data = (0..800_001).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let (f, consumer, body) = ready(&data).await;
    let mut interrupted = get(&f, "next", &body).await.unwrap();
    let first = interrupted.next().await.unwrap().unwrap().data;
    assert_eq!(first, data[..256 * 1024]);
    drop(interrupted);
    f.clock.set(99);
    let (x, y) = tokio::join!(read(&f, &body), read(&f, &body));
    assert_eq!(x.unwrap(), data);
    assert_eq!(y.unwrap(), data);
    assert_eq!(
        assigned(&f.server, "next", "again").await,
        Assignment {
            observed_at: 99,
            ..consumer
        }
    );
    let wrong = DownloadAttachmentRequest {
        attachment_id: "anything".into(),
        ..body.clone()
    };
    assert_eq!(
        rejection(&read(&f, &wrong).await.unwrap_err())
            .unwrap()
            .code,
        "REQUEST_CONFLICT"
    );
    f.clock.set(100);
    assert_eq!(
        rejection(&read(&f, &body).await.unwrap_err()).unwrap().code,
        "LEASE_LOST"
    );
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn authorization_and_lease_loss_stop_the_next_chunk_even_after_a_pause() {
    let (f, _, body) = ready(&vec![42; 800_000]).await;
    assert_eq!(
        get(&f, "owner", &body).await.err().unwrap().code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rejection(&get(&f, "worker", &body).await.err().unwrap())
            .unwrap()
            .code,
        "LEASE_LOST"
    );
    let unrelated = DownloadAttachmentRequest {
        request_id: "other".into(),
        attachment_id: "not-assigned".into(),
        ..body.clone()
    };
    assert_eq!(
        rejection(&read(&f, &unrelated).await.unwrap_err())
            .unwrap()
            .code,
        "UNAVAILABLE_ATTACHMENT"
    );
    let mut chunks = get(&f, "next", &body).await.unwrap();
    chunks.next().await.unwrap().unwrap();
    f.authority.replace(br#"{"principals":[]}"#).unwrap();
    assert_eq!(
        chunks.next().await.unwrap().unwrap_err().code(),
        Code::Unauthenticated
    );
    assert!(chunks.next().await.is_none());
    f.authority.replace(&config("admin")).unwrap();
    let mut chunks = get(&f, "next", &body).await.unwrap();
    chunks.next().await.unwrap().unwrap();
    f.clock.set(100);
    let lost = chunks.next().await.unwrap().unwrap_err();
    assert_eq!(rejection(&lost).unwrap().code, "LEASE_LOST");
    assert!(chunks.next().await.is_none());
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_zero_length_files_and_corruption_fail_without_a_false_eof() {
    for data in [vec![], vec![11; 400_000]] {
        let (f, _, body) = ready(&data).await;
        assert_eq!(read(&f, &body).await.unwrap(), data);
        let path = f.blobs(1).await.pop().unwrap();
        let original = f.dir.path().join("saved");
        std::fs::rename(&path, &original).unwrap();
        assert_eq!(read(&f, &body).await.unwrap_err().code(), Code::Unavailable);
        if !data.is_empty() {
            std::fs::write(&path, vec![44; data.len()]).unwrap();
            let mut chunks = get(&f, "next", &body).await.unwrap();
            chunks.next().await.unwrap().unwrap();
            assert_eq!(
                chunks.next().await.unwrap().unwrap_err().code(),
                Code::Unavailable
            );
            assert!(chunks.next().await.is_none());
            std::fs::write(&path, b"short").unwrap();
            assert_eq!(read(&f, &body).await.unwrap_err().code(), Code::Unavailable);
            std::fs::remove_file(&path).unwrap();
        }
        std::fs::rename(original, path).unwrap();
        assert_eq!(read(&f, &body).await.unwrap(), data);
        f.thread.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn unpolled_downloads_have_no_read_ahead_or_reserved_disk_capacity() {
    let (f, _, body) = ready(b"chart").await;
    let mut paused = Vec::new();
    for _ in 0..80 {
        paused.push(get(&f, "next", &body).await.unwrap());
    }
    assert_eq!(read(&f, &body).await.unwrap(), b"chart");
    let path = f.blobs(1).await.pop().unwrap();
    std::fs::remove_file(path).unwrap();
    let mut chunks = paused.pop().unwrap();
    assert_eq!(
        chunks.next().await.unwrap().unwrap_err().code(),
        Code::Unavailable
    );
    drop(paused);
    f.thread.shutdown().await.unwrap();
}

#[test]
fn completed_reads_keep_their_permits_until_polled_or_cancelled() {
    use std::{future::poll_fn, task::Poll};
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let (f, _, body) = ready(b"bounded").await;
            let (release, wait) = std::sync::mpsc::channel();
            let (started, queued) = tokio::sync::oneshot::channel();
            let gate = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = wait.recv_timeout(std::time::Duration::from_secs(20));
            });
            queued.await.unwrap();
            let mut pending = Vec::new();
            for _ in 0..64 {
                let mut stream = get(&f, "next", &body).await.unwrap();
                poll_fn(|cx| {
                    assert!(stream.as_mut().poll_next(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                pending.push(stream);
            }
            release.send(()).unwrap();
            gate.await.unwrap();
            // Wait until the single blocking thread finishes all earlier reads.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            let mut timed = get(&f, "next", &body).await.unwrap();
            tokio::time::pause();
            let busy = timed.next().await.unwrap().unwrap_err();
            tokio::time::resume();
            assert_eq!(busy.code(), Code::Unavailable);
            assert!(rejection(&busy).is_none());
            let mut queued = get(&f, "next", &body).await.unwrap();
            poll_fn(|cx| {
                assert!(queued.as_mut().poll_next(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(pending.pop().unwrap());
            assert_eq!(queued.next().await.unwrap().unwrap().data, b"bounded");
            f.authority.replace(br#"{"principals":[]}"#).unwrap();
            let mut completed = pending.pop().unwrap();
            assert_eq!(
                completed.next().await.unwrap().unwrap_err().code(),
                Code::Unauthenticated
            );
            f.authority.replace(&config("admin")).unwrap();
            drop(pending);
            assert_eq!(read(&f, &body).await.unwrap(), b"bounded");
            f.thread.shutdown().await.unwrap();
        });
}

#[tokio::test]
async fn a_burst_of_consumers_finishes_without_restarting_their_streams() {
    let data = vec![77; 270_000];
    let (f, _, body) = ready(&data).await;
    let mut streams = Vec::new();
    for _ in 0..96 {
        streams.push(get(&f, "next", &body).await.unwrap());
    }
    let mut tasks = tokio::task::JoinSet::new();
    for mut stream in streams {
        tasks.spawn(async move {
            let mut count = 0;
            while let Some(chunk) = stream.next().await {
                let bytes = chunk.unwrap().data;
                assert!(bytes.iter().all(|&b| b == 77));
                count += bytes.len();
            }
            count
        });
    }
    while let Some(len) = tasks.join_next().await {
        assert_eq!(len.unwrap(), data.len());
    }
    f.thread.shutdown().await.unwrap();
}

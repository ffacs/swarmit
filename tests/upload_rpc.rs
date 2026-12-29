mod common;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;

use std::time::Duration;
use stream::*;
use support::*;
use swarmit::{
    rpc::{upload_attachment_request::Part, *},
    service::rejection,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Status};

fn reason(status: Status) -> String {
    rejection(&status).unwrap().code
}

#[tokio::test]
async fn replay_hashes_the_entire_body_without_restaging_or_renewing() {
    let f = fixture().await;
    let h = header(&f.a, "output", b"abc");
    let send = |parts| upload(&f.server, "worker", &h, parts);
    let file = send(&[b"ab", b"", b"c"]).await.unwrap();
    let blobs = f.blobs(1).await;
    assert_eq!(std::fs::read(&blobs[0]).unwrap(), b"abc");
    f.clock.set(99);
    assert_eq!(send(&[b"a", b"bc"]).await.unwrap(), file);
    assert_eq!(f.blobs(1).await, blobs);
    assert_eq!(assigned(&f.server, "worker", "reuse").await.expires_at, 100);
    let empty = upload(&f.server, "worker", &header(&f.a, "empty", b""), &[])
        .await
        .unwrap();
    assert_eq!(empty.size_bytes, 0);
    f.publish(&[&empty, &file]).await;
    assert_eq!(reason(send(&[b"abc"]).await.unwrap_err()), "LEASE_LOST");
    assert_eq!(
        reason(send(&[b"bad"]).await.unwrap_err()),
        "REQUEST_CONFLICT"
    );
    let next = assigned(&f.server, "next", "next").await;
    assert_eq!(
        next.input_attachments[&f.a.task_id].attachments,
        [empty, file]
    );
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn interruption_and_bad_framing_discard_partial_files_without_receipts() {
    let f = fixture().await;
    let h = header(&f.a, "output", b"abc");
    let start = || frame(Part::Header(h.clone()));
    for frames in [
        vec![],
        vec![chunk(b"a")],
        vec![Ok(UploadAttachmentRequest { part: None })],
        vec![start(), chunk(b"a"), start()],
        vec![start(), chunk(b"a")],
        vec![start(), chunk(b"abcd")],
        vec![
            start(),
            chunk(b"abc"),
            Ok(UploadAttachmentRequest { part: None }),
        ],
    ] {
        let status = f
            .server
            .upload_attachment(request("worker", tokio_stream::iter(frames)))
            .await
            .unwrap_err();
        assert_eq!(reason(status), "INVALID_ATTACHMENT");
        f.blobs(0).await;
    }
    let frames = vec![start(), chunk(b"a"), Err(Status::cancelled("interrupted"))];
    let interrupted = f
        .server
        .upload_attachment(request("worker", tokio_stream::iter(frames)))
        .await
        .unwrap_err();
    assert_eq!(interrupted.code(), Code::Cancelled);
    f.blobs(0).await;
    let file = upload(&f.server, "worker", &h, &[b"abc"]).await.unwrap();
    assert_eq!(file.sha256, h.sha256);
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn authorization_size_limit_and_finished_digest_failure() {
    let f = fixture().await;
    let h = header(&f.a, "output", b"abc");
    let anonymous = f
        .server
        .upload_attachment(Request::new(tokio_stream::empty::<Frame>()))
        .await
        .unwrap_err();
    assert_eq!(anonymous.code(), Code::Unauthenticated);
    assert_eq!(
        upload(&f.server, "owner", &h, &[])
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        reason(upload(&f.server, "next", &h, &[]).await.unwrap_err()),
        "LEASE_LOST"
    );
    let mut large = h.clone();
    large.size_bytes = 1024 * 1024 + 1;
    assert_eq!(
        reason(upload(&f.server, "worker", &large, &[]).await.unwrap_err()),
        "ATTACHMENT_TOO_LARGE"
    );
    for parts in [vec![b"bad".as_slice()], vec![b"b".as_slice(), b"ad"]] {
        let status = upload(&f.server, "worker", &h, &parts).await.unwrap_err();
        assert_eq!(reason(status), "INVALID_ATTACHMENT");
    }
    assert_eq!(
        reason(
            upload(&f.server, "worker", &h, &[b"abc"])
                .await
                .unwrap_err()
        ),
        "REQUEST_CONFLICT"
    );
    f.blobs(0).await;
    f.thread.shutdown().await.unwrap();
}

async fn partial(
    f: &Fixture,
) -> (
    tokio::sync::mpsc::Sender<Frame>,
    tokio::task::JoinHandle<Status>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let server = f.server.clone();
    let task = tokio::spawn(async move {
        server
            .upload_attachment(request("worker", ReceiverStream::new(rx)))
            .await
            .unwrap_err()
    });
    tx.send(frame(Part::Header(header(&f.a, "partial", b"abc"))))
        .await
        .unwrap();
    tx.send(chunk(b"a")).await.unwrap();
    f.blobs(1).await;
    (tx, task)
}

#[tokio::test]
async fn idle_lease_loss_revocation_and_disconnect_all_release_private_files() {
    let f = fixture().await;
    let (_tx, task) = partial(&f).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    f.blobs(0).await;
    let (tx, task) = partial(&f).await;
    f.authority.replace(br#"{"principals":[]}"#).unwrap();
    tx.send(chunk(b"bc")).await.unwrap();
    assert_eq!(task.await.unwrap().code(), Code::Unauthenticated);
    f.blobs(0).await;
    f.authority.replace(&config("admin")).unwrap();
    let (_tx, task) = partial(&f).await;
    f.clock.set(100);
    let lost = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reason(lost), "LEASE_LOST");
    f.blobs(0).await;
    assert_ne!(
        assigned(&f.server, "next", "new").await.lease_id,
        f.a.lease_id
    );
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_chunks_cannot_keep_an_upload_replay_alive_indefinitely() {
    use tokio_stream::{StreamExt, wrappers::IntervalStream};
    let f = fixture().await;
    let h = header(&f.a, "output", b"abc");
    let file = upload(&f.server, "worker", &h, &[b"abc"]).await.unwrap();
    f.publish(&[&file]).await;
    tokio::time::pause();
    let start = tokio_stream::iter([frame(Part::Header(h))]);
    let empty = IntervalStream::new(tokio::time::interval(Duration::from_secs(20)))
        .take(5)
        .map(|_| chunk(b""));
    let began = tokio::time::Instant::now();
    let status = f
        .server
        .upload_attachment(request("worker", start.chain(empty)))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert!(began.elapsed() < Duration::from_secs(80));
    tokio::time::resume();
    f.blobs(1).await;
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_limit_returns_retryable_busy_and_releases_slots_on_disconnect() {
    let f = fixture().await;
    let h = header(&f.a, "duplicate", b"ab");
    let mut streams = tokio::task::JoinSet::new();
    for _ in 0..64 {
        let server = f.server.clone();
        let start = tokio_stream::iter([frame(Part::Header(h.clone())), chunk(b"a")]);
        let stalled = tokio_stream::StreamExt::chain(start, tokio_stream::pending());
        streams.spawn(async move { server.upload_attachment(request("worker", stalled)).await });
    }
    f.blobs(64).await;
    let busy = upload(&f.server, "worker", &h, &[b"ab"]).await.unwrap_err();
    assert_eq!(busy.code(), Code::Unavailable);
    assert!(rejection(&busy).is_none());
    streams.shutdown().await;
    f.blobs(0).await;
    let saved = upload(&f.server, "worker", &h, &[b"ab"]).await.unwrap();
    assert_eq!(saved.size_bytes, 2);
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn tiny_frames_do_not_drive_database_visits() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("files");
    let observations = Arc::new(AtomicUsize::new(0));
    let clock = observations.clone();
    let (server, _, _, thread) = setup(move || {
        let mut s =
            swarmit::store::Store::open_with_clock(":memory:", Default::default(), move || {
                clock.fetch_add(1, Ordering::SeqCst);
                0
            })?;
        s.enable_attachments(root, 4096)?;
        common::add(&mut s, "add", b"true", &[]);
        Ok(s)
    })
    .await;
    let a = assigned(&server, "worker", "first").await;
    let data = [7; 1024];
    let h = header(&a, "tiny", &data);
    let chunks = data
        .chunks(1)
        .flat_map(|part| [&[][..], part])
        .collect::<Vec<_>>();
    tokio::time::pause();
    observations.store(0, Ordering::SeqCst);
    let result = upload(&server, "worker", &h, &chunks).await.unwrap();
    tokio::time::resume();
    assert_eq!(result.size_bytes, 1024);
    // Only the initial and final lease checks observe the Master clock.
    assert_eq!(observations.load(Ordering::SeqCst), 2);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_continuous_stream_is_stopped_at_the_periodic_lease_check() {
    use tokio_stream::{StreamExt, wrappers::IntervalStream};
    let f = fixture().await;
    let h = header(&f.a, "active", &[42; 400]);
    tokio::time::pause();
    let mut sent = 0;
    let chunks = IntervalStream::new(tokio::time::interval(Duration::from_millis(25)))
        .take(400)
        .map(|_| {
            sent += 1;
            if sent == 4 {
                f.clock.set(100);
            }
            chunk(&[42])
        });
    let start = tokio_stream::iter([frame(Part::Header(h))]);
    let status = f
        .server
        .upload_attachment(request("worker", start.chain(chunks)))
        .await
        .unwrap_err();
    tokio::time::resume();
    assert_eq!(reason(status), "LEASE_LOST");
    assert!(
        (35..=45).contains(&sent),
        "observed {sent} frames before lease loss"
    );
    f.blobs(0).await;
    f.thread.shutdown().await.unwrap();
}

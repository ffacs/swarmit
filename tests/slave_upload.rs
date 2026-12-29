mod common;
#[path = "common/upload_faults.rs"]
mod faults;
#[allow(dead_code)]
#[path = "common/files.rs"]
mod files;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;

use common::*;
use slave::*;
use std::{fs, sync::Arc, time::Duration};
use swarmit::{
    service::rejection,
    slave::{Error, Remote, Workspace},
    store::{Assignment, Outcome, Store},
    writer::WriterThread,
};
use tokio_util::sync::CancellationToken;

struct Case {
    work: Arc<Workspace>,
    task: Assignment,
    remote: Remote,
    live: grpc::Running,
    server: swarmit::service::Master,
    writer: WriterThread,
    root: tempfile::TempDir,
}

impl Case {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().to_owned();
        let (server, _, _, writer) = support::setup(move || {
            let mut s = Store::open(dir.join("db"))?;
            s.enable_attachments(dir.join("files"), 2 * 1024 * 1024)?;
            let a = add(&mut s, "producer", b"null", &[]);
            add(&mut s, "consumer", b"true", &[&a]);
            Ok(s)
        })
        .await;
        let live = grpc::Running::start(server.clone()).await;
        let remote = remote(&live, "worker").await;
        let task = take(&remote, "claim").await.task;
        let work = Arc::new(Workspace::create(root.path()).unwrap());
        Self {
            work,
            task,
            remote,
            server,
            live,
            writer,
            root,
        }
    }

    async fn prepare(&self, id: &str, name: &str) -> swarmit::slave::Upload {
        self.remote
            .prepare_upload(
                id,
                &self.task.binding,
                self.work.clone(),
                name,
                &CancellationToken::new(),
            )
            .await
            .unwrap()
    }

    async fn publish(&self, ids: Vec<String>) -> Assignment {
        self.remote
            .delivery(
                "success",
                &self.task,
                Outcome::Success {
                    outputs: b"null".to_vec(),
                },
                ids,
                vec![],
            )
            .unwrap()
            .send()
            .await
            .unwrap();
        take(&remote(&self.live, "next").await, "consume")
            .await
            .task
    }

    async fn close(self) -> usize {
        self.live.close().await;
        self.writer.shutdown().await.unwrap();
        Arc::into_inner(self.work).unwrap().close().unwrap();
        rusqlite::Connection::open(self.root.path().join("db"))
            .unwrap()
            .query_row(
                "SELECT count(*) FROM receipts WHERE method='UploadAttachment'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }
}

fn code(err: Error) -> String {
    let Error::Rpc(s) = err else {
        panic!("expected RPC rejection, received {err}")
    };
    rejection(&s).unwrap().code
}

#[tokio::test]
async fn selected_files_reach_the_successor_in_delivery_order() {
    let c = Case::new().await;
    let files = vec!["out/图.svg".to_owned(), "empty".to_owned()];
    let data: Vec<u8> = (0..900_003).map(|i| (i % 251) as u8).collect();
    fs::create_dir(c.work.path().join("out")).unwrap();
    fs::write(c.work.path().join(&files[0]), &data).unwrap();
    fs::write(c.work.path().join(&files[1]), []).unwrap();
    fs::write(c.work.path().join("ignored"), b"not selected").unwrap();
    let cancel = CancellationToken::new();
    let ids = c
        .remote
        .upload_outputs(&c.task.binding, c.work.clone(), &files, &cancel)
        .await
        .unwrap();
    assert_eq!(ids.len(), 2);
    let consumer = c.publish(ids.clone()).await;
    let inputs = &consumer.input_attachments[&c.task.binding.task_id];
    assert_eq!(
        inputs
            .iter()
            .map(|f| f.attachment_id.clone())
            .collect::<Vec<_>>(),
        ids
    );
    assert_eq!(inputs[0].name, "图.svg");
    assert_eq!(inputs[1].name, "empty");
    assert_eq!(inputs[1].size_bytes, 0);
    let next = remote(&c.live, "next").await;
    let work = Arc::new(Workspace::create(c.root.path()).unwrap());
    let got = next
        .download_inputs(&consumer, work.clone(), &cancel)
        .await
        .unwrap();
    assert_eq!(fs::read(work.path().join(&got[&ids[0]])).unwrap(), data);
    assert!(
        fs::read(work.path().join(&got[&ids[1]]))
            .unwrap()
            .is_empty()
    );
    drop(work);
    assert_eq!(c.close().await, 2);
}

#[tokio::test]
async fn a_lost_reply_and_concurrent_replays_use_the_hashed_handle_and_one_receipt() {
    let c = Case::new().await;
    let data: Vec<u8> = (0..800_021).map(|n| (n % 193) as u8).collect();
    let p = c.work.path().join("report");
    fs::write(&p, &data).unwrap();
    let upload = c.prepare("stable", "report").await;
    assert_eq!(upload.request_id(), "stable");
    #[cfg(unix)]
    {
        fs::remove_file(&p).unwrap();
        fs::write(&p, b"replacement").unwrap();
    }
    let cancel = CancellationToken::new();
    let _lost = upload.send(&cancel).await.unwrap();
    let (one, two) = tokio::join!(upload.send(&cancel), upload.send(&cancel));
    let saved = one.unwrap();
    assert_eq!(saved, two.unwrap());
    assert_eq!(saved, _lost);
    let blobs = files::blobs(&c.root);
    assert_eq!(blobs.len(), 1);
    assert_eq!(fs::read(&blobs[0]).unwrap(), data);
    c.publish(vec![saved.attachment_id]).await;
    assert!(matches!(upload.send(&cancel).await, Err(Error::LeaseLost)));
    drop(upload);
    assert_eq!(c.close().await, 1);
}

#[tokio::test]
async fn duplicate_names_and_invalid_paths_are_rejected_before_transferring() {
    let c = Case::new().await;
    let cancel = CancellationToken::new();
    fs::write(c.work.path().join("chart"), b"report").unwrap();
    for bad in ["nested/chart", "../other", "/file", ".git/index"] {
        let files = ["chart".to_owned(), bad.to_owned()];
        let err = c
            .remote
            .upload_outputs(&c.task.binding, c.work.clone(), &files, &cancel)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::InvalidOutput | Error::InvalidDelivery(_)
        ));
    }
    let stopped = CancellationToken::new();
    stopped.cancel();
    assert!(matches!(
        c.remote
            .upload_outputs(&c.task.binding, c.work.clone(), &["chart".into()], &stopped)
            .await,
        Err(Error::Cancelled)
    ));
    assert_eq!(c.close().await, 0);
}

#[tokio::test]
async fn size_changes_are_detected_locally_and_changed_bytes_cannot_stage() {
    let c = Case::new().await;
    let path = c.work.path().join("chart");
    fs::write(&path, b"abc").unwrap();
    let upload = c.prepare("key", "chart").await;
    let cancel = CancellationToken::new();
    fs::write(&path, b"shortened or extended").unwrap();
    assert!(matches!(
        upload.send(&cancel).await,
        Err(Error::InvalidOutput)
    ));
    fs::write(&path, b"xyz").unwrap();
    assert_eq!(
        code(upload.send(&cancel).await.unwrap_err()),
        "INVALID_ATTACHMENT"
    );
    fs::write(&path, b"abc").unwrap();
    assert_eq!(
        code(upload.send(&cancel).await.unwrap_err()),
        "REQUEST_CONFLICT"
    );
    let clean = c.prepare("corrected", "chart").await;
    let good = clean.send(&cancel).await.unwrap();
    let inputs = c.publish(vec![good.attachment_id]).await;
    assert_eq!(inputs.input_attachments.len(), 1);
    drop((upload, clean));
    assert_eq!(c.close().await, 2);
}

#[tokio::test]
async fn early_stream_rejections_retain_their_business_reason() {
    let c = Case::new().await;
    fs::write(c.work.path().join("large"), vec![7; 3 * 1024 * 1024]).unwrap();
    let upload = c.prepare("big", "large").await;
    let cancel = CancellationToken::new();
    let err = tokio::time::timeout(Duration::from_secs(5), upload.send(&cancel))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(code(err), "ATTACHMENT_TOO_LARGE");
    drop(upload);
    assert_eq!(c.close().await, 0);
}

#[tokio::test]
async fn cancellation_does_not_wait_for_a_stalled_peer_or_for_the_idle_timeout() {
    use swarmit::service::{Client, DEFAULT_RESPONSE_BYTES};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let channel = tonic::transport::Channel::from_shared(endpoint)
        .unwrap()
        .connect_lazy();
    let remote = Remote::new(
        "survey",
        Client::new(channel, DEFAULT_RESPONSE_BYTES, "test-worker").unwrap(),
    )
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let work = Arc::new(Workspace::create(root.path()).unwrap());
    fs::write(work.path().join("data"), vec![2; 1024 * 1024]).unwrap();
    let binding = swarmit::store::Binding {
        task_id: "task".into(),
        lease_id: "lease".into(),
    };
    let cancel = CancellationToken::new();
    let upload = remote
        .prepare_upload("one", &binding, work.clone(), "data", &cancel)
        .await
        .unwrap();
    let stop = async {
        let (socket, _) = listener.accept().await.unwrap();
        cancel.cancel();
        // Keep the unresponsive connection open until send returns.
        socket
    };
    let (result, _socket) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(upload.send(&cancel), stop)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    drop(upload);
    Arc::into_inner(work).unwrap().close().unwrap();
}

#[tokio::test]
async fn one_send_recovers_a_partial_upload_and_a_lost_commit_reply() {
    let c = Case::new().await;
    let endpoint =
        faults::Endpoint::start(c.server.clone(), faults::Fault::InterruptThenLose).await;
    let data: Vec<u8> = (0..900_007).map(|n| (n % 251) as u8).collect();
    fs::write(c.work.path().join("output"), &data).unwrap();
    let cancel = CancellationToken::new();
    let upload = endpoint
        .remote
        .prepare_upload(
            "persistent",
            &c.task.binding,
            c.work.clone(),
            "output",
            &cancel,
        )
        .await
        .unwrap();
    let saved = tokio::time::timeout(Duration::from_secs(12), upload.send(&cancel))
        .await
        .unwrap()
        .unwrap();
    drop(upload);
    {
        let t = endpoint.trace.lock().unwrap();
        assert_eq!(t.calls.len(), 3);
        let (first, bytes) = &t.calls[0];
        assert_eq!(first.request_id, "persistent");
        assert!(!bytes.is_empty() && bytes.len() < data.len());
        assert!(data.starts_with(bytes));
        assert!(t.calls.iter().all(|call| call == &t.calls[0]));
        assert_eq!(t.lost.as_ref().unwrap().attachment_id, saved.attachment_id);
    }
    let blobs = files::blobs(&c.root);
    assert_eq!(blobs.len(), 1);
    assert_eq!(fs::read(&blobs[0]).unwrap(), data);
    endpoint.close().await;
    assert_eq!(c.close().await, 1);
}

#[tokio::test]
async fn an_unread_body_cannot_block_cancellation_or_count_as_a_successful_upload() {
    let c = Case::new().await;
    // Larger than the HTTP/2 flow control window. The peer consumes only
    // the header and the first data message.
    fs::write(c.work.path().join("full"), vec![71; 8 * 1024 * 1024]).unwrap();
    let started = CancellationToken::new();
    let resume = CancellationToken::new();
    for stall in [false, true] {
        let fault = if stall {
            faults::Fault::Stall {
                started: started.clone(),
                resume: resume.clone(),
            }
        } else {
            faults::Fault::EarlySuccess
        };
        let endpoint = faults::Endpoint::start(c.server.clone(), fault).await;
        let cancel = CancellationToken::new();
        let transfer = endpoint
            .remote
            .prepare_upload("case", &c.task.binding, c.work.clone(), "full", &cancel)
            .await
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            if stall {
                let stop = async {
                    started.cancelled().await;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    cancel.cancel();
                };
                tokio::join!(transfer.send(&cancel), stop).0
            } else {
                transfer.send(&cancel).await
            }
        })
        .await
        .unwrap();
        if stall {
            resume.cancel();
            assert!(matches!(result, Err(Error::Cancelled)));
        } else {
            assert!(matches!(result, Err(Error::InvalidReply(_))), "{result:?}");
        }
        assert_eq!(endpoint.trace.lock().unwrap().calls.len(), 1);
        endpoint.close().await;
    }
    assert_eq!(c.close().await, 0);
}

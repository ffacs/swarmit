mod common;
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
use std::{fs, path::Path, sync::Arc, time::Duration};
use swarmit::{
    agent::{AgentRequest, LocalInputs},
    slave::{Error, Remote, Workspace},
    store::*,
    writer::WriterThread,
};
use tokio_util::sync::CancellationToken;

struct Batch {
    work: Arc<Workspace>,
    task: Assignment,
    remote: Remote,
    live: grpc::Running,
    writer: WriterThread,
    root: tempfile::TempDir,
}

impl Batch {
    async fn new(producers: Vec<Vec<Vec<u8>>>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().to_owned();
        let (server, _, _, writer) = support::setup(move || {
            let mut s = Store::open(dir.join("db"))?;
            s.enable_attachments(dir.join("files"), 4 * 1024 * 1024)?;
            let mut deps = vec![];
            for (index, data) in producers.into_iter().enumerate() {
                let key = index.to_string();
                deps.push(add(&mut s, &key, b"null", &[]));
                let a = claim(&mut s, "worker", &key);
                let mut attachment_ids = vec![];
                for (i, bytes) in data.iter().enumerate() {
                    let name = ["counts.svg", "COUNTS.svg", ".git"][i];
                    let file = files::send(
                        &mut s,
                        slave("worker", &format!("{key}-{i}")),
                        files::header(&a, name, bytes),
                        &[bytes],
                    )?;
                    attachment_ids.push(file.attachment_id);
                }
                s.deliver_with(
                    slave("worker", &key),
                    &a.binding,
                    &Outcome::Success {
                        outputs: b"null".to_vec(),
                    },
                    &DeliveryExtras {
                        attachment_ids,
                        ..Default::default()
                    },
                )?;
            }
            add(
                &mut s,
                "consumer",
                b"true",
                &deps.iter().map(String::as_str).collect::<Vec<_>>(),
            );
            Ok(s)
        })
        .await;
        let live = grpc::Running::start(server).await;
        let remote = remote(&live, "next").await;
        let task = take(&remote, "consumer").await.task;
        let work = Arc::new(Workspace::create(root.path()).unwrap());
        Self {
            work,
            task,
            remote,
            live,
            writer,
            root,
        }
    }

    async fn narrow(&self) -> Remote {
        use swarmit::service::{Client, ResponseLimit};
        let channel = tonic::transport::Channel::from_shared(self.live.endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        Remote::new(
            "survey",
            Client::new(channel, ResponseLimit::new(1024).unwrap(), "test-next").unwrap(),
        )
        .unwrap()
    }

    async fn wait_for_writes(&self, count: usize) {
        loop {
            let mut found = 0;
            for dir in fs::read_dir(self.work.path()).unwrap().flatten() {
                if let Ok(files) = fs::read_dir(dir.path().join("0")) {
                    found += files
                        .flatten()
                        .filter(|file| file.metadata().is_ok_and(|m| m.len() > 0))
                        .count();
                }
            }
            if found >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn close(self) -> usize {
        self.live.close().await;
        self.writer.shutdown().await.unwrap();
        let path = self.work.path().to_owned();
        Arc::into_inner(self.work).unwrap().close().unwrap();
        assert!(!path.exists());
        rusqlite::Connection::open(self.root.path().join("db"))
            .unwrap()
            .query_row(
                "SELECT count(*) FROM receipts WHERE method='DownloadAttachment'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }
}

#[tokio::test]
async fn same_names_stay_separate_and_only_verified_read_only_files_reach_the_agent() {
    let big: Vec<u8> = (0..800_001).map(|i| (i % 251) as u8).collect();
    let f = Batch::new(vec![
        vec![big.clone(), vec![], b"git".to_vec()],
        vec![b"second".to_vec()],
    ])
    .await;
    let paths = f
        .remote
        .download_inputs(&f.task, f.work.clone(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(paths.len(), 4);
    let mut groups = vec![];
    for files in f.task.input_attachments.values() {
        let group = Path::new(&paths[&files[0].attachment_id]).parent().unwrap();
        assert!(!groups.contains(&group));
        groups.push(group);
        for file in files {
            let p = Path::new(&paths[&file.attachment_id]);
            assert_eq!(p.parent(), Some(group));
            assert!(!p.is_absolute());
            assert!(!p.ends_with(&file.name));
            let saved = f.work.path().join(p);
            let bytes = match (files.len(), file.name.as_str()) {
                (1, _) => b"second".as_slice(),
                (_, "counts.svg") => &big,
                (_, "COUNTS.svg") => &[],
                _ => b"git".as_slice(),
            };
            assert_eq!(fs::read(&saved).unwrap(), bytes);
            assert!(saved.metadata().unwrap().permissions().readonly());
        }
    }
    let inputs = LocalInputs {
        attachments: paths,
        ..Default::default()
    };
    let req = AgentRequest::worker("survey", &f.task, &inputs).unwrap();
    assert!(req.context.contains("counts.svg"));
    for path in inputs.attachments.values() {
        assert!(req.context.contains(path));
    }
    assert_eq!(f.close().await, 4);
}

#[tokio::test]
async fn corrupt_descriptors_retry_one_id_and_discard_the_whole_batch() {
    let mut f = Batch::new(vec![vec![vec![1], vec![2; 8]]]).await;
    for mode in 0..3 {
        let file = &mut f.task.input_attachments.values_mut().next().unwrap()[1];
        file.size_bytes = [7, 9, 8][mode];
        if mode == 2 {
            file.sha256 = "0".repeat(64);
        }
        let start = tokio::time::Instant::now();
        let err = f
            .remote
            .download_inputs(&f.task, f.work.clone(), &CancellationToken::new())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::CorruptInput));
        assert!(start.elapsed() >= Duration::from_millis(950));
        assert_eq!(fs::read_dir(f.work.path()).unwrap().count(), 0);
    }
    assert_eq!(f.close().await, 6);
}

#[tokio::test]
async fn a_failed_stream_discards_the_prefix_and_restarts_from_zero() {
    let data = vec![7; 600_001];
    let f = Batch::new(vec![vec![data.clone()]]).await;
    let blob = files::blobs(&f.root).pop().unwrap();
    let old = f.root.path().join("original");
    fs::rename(&blob, &old).unwrap();
    fs::write(&blob, vec![3; data.len()]).unwrap();
    // Negotiate small chunks. Repair the source only once the client has
    // written part of the bad stream, guaranteeing its digest cannot match.
    let small = f.narrow().await;
    let repair = async {
        f.wait_for_writes(1).await;
        fs::remove_file(&blob).unwrap();
        fs::rename(old, blob).unwrap();
    };
    let cancel = CancellationToken::new();
    let (transfer, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            small.download_inputs(&f.task, f.work.clone(), &cancel),
            repair
        )
    })
    .await
    .unwrap();
    let paths = transfer.unwrap();
    let path = f.work.path().join(paths.values().next().unwrap());
    assert_eq!(fs::read(&path).unwrap(), data);
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
    assert_eq!(f.close().await, 1);
}

#[tokio::test]
async fn cancellation_and_lease_loss_discard_inputs_without_waiting_for_new_attempts() {
    let f = Batch::new(vec![vec![vec![1], vec![2; 600_001]]]).await;
    let small = f.narrow().await;
    let cancel = CancellationToken::new();
    let stop = async {
        f.wait_for_writes(2).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            small.download_inputs(&f.task, f.work.clone(), &cancel),
            stop
        )
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert_eq!(fs::read_dir(f.work.path()).unwrap().count(), 0);
    f.remote
        .delivery(
            "done",
            &f.task,
            Outcome::Success {
                outputs: b"true".to_vec(),
            },
            vec![],
            vec![],
        )
        .unwrap()
        .send()
        .await
        .unwrap();
    let err = f
        .remote
        .download_inputs(&f.task, f.work.clone(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeaseLost));
    assert_eq!(fs::read_dir(f.work.path()).unwrap().count(), 0);
    assert_eq!(f.close().await, 3);
}

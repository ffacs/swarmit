#![allow(dead_code)]
#[path = "files.rs"]
mod files;
#[path = "git.rs"]
mod git;

use std::{fs, path::PathBuf, sync::Arc};
use swarmit::{
    artifact::Shared,
    slave::{Prepared, Remote},
    store::*,
    writer::WriterThread,
};
use tokio_util::sync::CancellationToken;

use crate::{common::*, grpc, slave::*, support};

pub struct Assigned {
    pub root: tempfile::TempDir,
    pub scratch: PathBuf,
    pub shared: Shared,
    pub live: grpc::Running,
    pub worker: Remote,
    pub thread: WriterThread,
    pub task: Arc<Assignment>,
}

pub fn grant(id: &str, access: Access, paths: &[&str]) -> Grant {
    Grant {
        id: id.to_owned(),
        access,
        paths: paths.iter().map(|p| p.to_string()).collect(),
    }
}

impl Assigned {
    pub async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let scratch = root.path().join("work");
        let mount = root.path().join("shared");
        fs::create_dir(&scratch).unwrap();
        fs::create_dir(&mount).unwrap();
        let shared = Shared::open(&mount).unwrap();
        let storage = shared.clone();
        let dir = root.path().to_owned();
        let (server, _, _, thread) = support::setup(move || {
            let token = CancellationToken::new();
            let mut sources = vec![Artifact {
                id: "../counts".into(),
                kind: ArtifactKind::File,
                revision: None,
                uri: None,
            }];
            for id in ["responses", "edit", "blind", "unassigned"] {
                let seed = dir.join(id);
                fs::write(&seed, id.as_bytes()).unwrap();
                sources.push(storage.import_file("survey", id, &seed, &token)?);
            }
            let seed = dir.join("repository");
            let repo = git::init(&seed, git2::ObjectFormat::Sha1);
            let mut api = repo.treebuilder(None).unwrap();
            api.insert("books.yaml", repo.blob(b"title").unwrap(), 0o100644)
                .unwrap();
            api.insert("examples", repo.blob(b"example").unwrap(), 0o100644)
                .unwrap();
            let mut tree = repo.treebuilder(None).unwrap();
            tree.insert("api", api.write().unwrap(), 0o040000).unwrap();
            tree.insert("other", repo.blob(b"not readable").unwrap(), 0o100644)
                .unwrap();
            let rev = git::commit(&repo, tree.write().unwrap()).to_string();
            for id in ["backend", "frontend"] {
                sources.push(storage.import_git("survey", id, Some((&seed, &rev)), &token)?);
            }
            let mut s = Store::open_shared(
                dir.join("state"),
                LeasePolicy::default(),
                &[("survey".into(), sources)].into(),
                storage,
                &token,
            )?;
            s.enable_attachments(dir.join("attachments"), 4096)?;
            let producer = add(&mut s, "seed", b"null", &[]);
            let a = claim(&mut s, "next", "seed");
            let file = files::send(
                &mut s,
                slave("next", "file"),
                files::header(&a, "readme", b"chart"),
                &[b"chart"],
            )?;
            s.deliver_with(
                slave("next", "done"),
                &a.binding,
                &Outcome::Success {
                    outputs: b"9007199254740993".to_vec(),
                },
                &DeliveryExtras {
                    attachment_ids: vec![file.attachment_id],
                    ..Default::default()
                },
            )?;
            let scope = vec![
                grant("responses", Access::Read, &[]),
                grant("edit", Access::Read, &[]),
                grant("edit", Access::Write, &[]),
                grant("blind", Access::Write, &[]),
                grant("../counts", Access::Write, &[]),
                grant("backend", Access::Read, &["api"]),
                grant("backend", Access::Write, &["api/examples"]),
                grant("frontend", Access::Write, &["src"]),
            ];
            let consumer = s.add_task(
                admin("consumer"),
                &NewTask {
                    depends_on: vec![producer],
                    payload: br#"{"name":"unassigned"}"#.to_vec(),
                    scope,
                },
            )?;
            s.add_task(
                admin("inspect"),
                &NewTask {
                    depends_on: vec![consumer.task_id],
                    payload: b"null".to_vec(),
                    scope: [
                        "responses",
                        "edit",
                        "blind",
                        "../counts",
                        "backend",
                        "frontend",
                    ]
                    .into_iter()
                    .map(|id| grant(id, Access::Read, &[]))
                    .collect(),
                },
            )?;
            Ok(s)
        })
        .await;
        let live = grpc::Running::start(server).await;
        let worker = remote(&live, "worker").await;
        let task = Arc::new(take(&worker, "claim").await.task);
        Self {
            root,
            scratch,
            shared,
            live,
            worker,
            thread,
            task,
        }
    }

    pub async fn prepare(&self) -> (Prepared, serde_json::Value) {
        let (work, request) = self
            .worker
            .prepare_inputs(
                self.task.clone(),
                &self.scratch,
                Some(self.shared.clone()),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(!request.context.contains("file://"));
        assert!(!request.context.contains(&self.task.binding.lease_id));
        assert!(request.context.contains("9007199254740993"));
        (work, serde_json::from_str(&request.context).unwrap())
    }

    pub async fn close(self) {
        self.live.close().await;
        self.thread.shutdown().await.unwrap();
        assert_eq!(fs::read_dir(&self.scratch).unwrap().count(), 0);
    }
}

pub fn local(work: &Prepared, context: &serde_json::Value, id: &str) -> PathBuf {
    let pin = context["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == id)
        .unwrap();
    let name = pin["path"].as_str().unwrap();
    assert!(!name.contains(['/', '\\']));
    assert_ne!(name, id);
    work.path().join(name)
}

mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/slave.rs"]
mod slave;
#[path = "common/service.rs"]
mod support;

use common::*;
use slave::*;
use std::io::Write;
use swarmit::{artifact::Shared, schedule::Status, service::rejection, slave::Error, store::*};
use tokio_util::sync::CancellationToken;

fn done(bytes: &[u8]) -> Outcome {
    Outcome::Success {
        outputs: bytes.to_vec(),
    }
}

fn child(id: &str, data: &[u8], deps: &[&str]) -> ProposedTask {
    ProposedTask {
        id: id.into(),
        name: None,
        task: NewTask {
            payload: data.to_vec(),
            scope: vec![],
            depends_on: deps.iter().map(|s| s.to_string()).collect(),
        },
    }
}

fn code(error: Error) -> String {
    let Error::Rpc(status) = error else {
        panic!("unexpected error {error}")
    };
    rejection(&status).unwrap().code
}

#[tokio::test]
async fn split_and_success_replay_bind_the_original_input_bytes_and_child_mapping() {
    let (server, _, _, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        add(&mut s, "parent", br#""Make a report""#, &[]);
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(server).await;
    let original = remote(&live, "worker").await;
    let peer = remote(&live, "next").await;
    let parent = take(&original, "first").await.task;
    let invalid = Outcome::Split {
        tasks: vec![child("x", b"null", &["x"])],
    };
    let cycle = original
        .delivery("cycle", &parent, invalid, vec![], vec![])
        .unwrap();
    assert_eq!(code(cycle.send().await.unwrap_err()), "CYCLE");
    let plan = || Outcome::Split {
        tasks: vec![
            child("write", b"null", &["extract"]),
            child("extract", b" 9007199254740993 ", &[]),
        ],
    };
    // Reconnecting with an incompatible receive limit must not reserve
    // the split key or consume a live attempt.
    let channel = tonic::transport::Channel::from_shared(live.endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let small = swarmit::service::Client::new(
        channel,
        swarmit::service::ResponseLimit::new(1024).unwrap(),
        "test-worker",
    )
    .unwrap();
    let narrow = swarmit::slave::Remote::new("survey", small).unwrap();
    let err = narrow
        .delivery("split", &parent, plan(), vec![], vec![])
        .unwrap()
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Rpc(ref s) if s.code()==tonic::Code::ResourceExhausted && rejection(s).is_none())
    );
    let submit = original
        .delivery("split", &parent, plan(), vec![], vec![])
        .unwrap();
    assert_eq!(submit.request_id(), "split");
    let (a, b) = tokio::join!(submit.send(), submit.send());
    let split = a.unwrap();
    assert_eq!(split, b.unwrap());
    assert_eq!(split.status, Status::Replaced);
    let first = take(&peer, "second").await.task;
    assert_eq!(first.binding.task_id, split.replacements["extract"]);
    assert_eq!(first.payload, b" 9007199254740993 ");
    let outputs = b" [null, 9007199254740993] ";
    let publish = peer
        .delivery("publish", &first, done(outputs), vec![], vec![])
        .unwrap();
    let receipt = publish.send().await.unwrap();
    assert_eq!(receipt.status, Status::Done);
    let changed = peer
        .delivery(
            "publish",
            &first,
            done(b"[null, 9007199254740993]"),
            vec![],
            vec![],
        )
        .unwrap();
    assert_eq!(code(changed.send().await.unwrap_err()), "REQUEST_CONFLICT");
    let end = take(&original, "third").await.task;
    assert_eq!(end.binding.task_id, split.replacements["write"]);
    assert_eq!(end.inputs[&first.binding.task_id], outputs);
    assert!(matches!(
        peer.delivery("foreign", &end, done(b"null"), vec![], vec![])
            .unwrap()
            .send()
            .await,
        Err(Error::LeaseLost)
    ));
    let last = original
        .delivery("last", &end, done(b"null"), vec![], vec![])
        .unwrap();
    assert_eq!(last.send().await.unwrap().status, Status::Done);
    assert_eq!(code(cycle.send().await.unwrap_err()), "CYCLE");
    assert_eq!(publish.send().await.unwrap(), receipt);
    assert_eq!(submit.send().await.unwrap(), split);
    assert_eq!(peer.claim("finished").await.unwrap(), Claim::Complete);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_help_releases_the_lease_and_replay_cannot_end_a_replacement() {
    let (server, _, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        s.configure_project(
            "survey",
            &[Artifact {
                id: "report".into(),
                kind: ArtifactKind::File,
                revision: None,
                uri: None,
            }],
        )?;
        s.add_task(
            admin("a"),
            &NewTask {
                payload: b"true".to_vec(),
                depends_on: vec![],
                scope: vec![Grant {
                    id: "report".into(),
                    access: Access::Write,
                    paths: vec![],
                }],
            },
        )?;
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(server).await;
    let worker = remote(&live, "worker").await;
    let first = take(&worker, "first").await.task;
    let help = || Outcome::Failure {
        reason: "missing decision".into(),
        help_request: Some("Which source?".into()),
    };
    let blank = worker
        .delivery(
            "blank",
            &first,
            Outcome::Failure {
                reason: "need a decision".into(),
                help_request: Some(" ".into()),
            },
            vec![],
            vec![],
        )
        .unwrap();
    assert_eq!(code(blank.send().await.unwrap_err()), "INVALID_FAILURE");
    assert!(matches!(
        worker.delivery(" ", &first, help(), vec![], vec![]),
        Err(Error::InvalidDelivery(_))
    ));
    let mut wrong = take(&worker, "stale").await.task;
    wrong.snapshot_id.push('!');
    let mismatch = worker
        .delivery("wrong", &wrong, help(), vec![], vec![])
        .unwrap();
    assert_eq!(code(mismatch.send().await.unwrap_err()), "WRONG_SNAPSHOT");
    assert!(matches!(
        worker.delivery("help", &first, help(), vec!["unused".into()], vec![]),
        Err(Error::InvalidDelivery(_))
    ));
    let report = worker
        .delivery("help", &first, help(), vec![], vec![])
        .unwrap();
    let failed = report.send().await.unwrap();
    assert_eq!(failed.status, Status::Failed);
    let scope = first.scope.clone();
    let replacement = writer
        .call(move |s| {
            let list = s.list_failed_tasks(admin("review"))?;
            s.delete_task(
                admin("remove"),
                &list[0].task_id,
                Some(list[0].node_version),
            )?;
            s.add_task(
                admin("new"),
                &NewTask {
                    payload: br#""r57""#.to_vec(),
                    depends_on: vec![],
                    scope,
                },
            )
        })
        .await
        .unwrap();
    let second = take(&worker, "second").await.task;
    assert_eq!(report.send().await.unwrap(), failed);
    assert_eq!(second.binding.task_id, replacement.task_id);
    assert_ne!(second.binding.task_id, first.binding.task_id);
    assert_eq!(second.payload, br#""r57""#);
    assert_eq!(second.scope, first.scope);
    assert_eq!(second.last_failure, None);
    let transient = worker
        .delivery(
            "retry",
            &second,
            Outcome::Failure {
                reason: "offline".into(),
                help_request: None,
            },
            vec![],
            vec![],
        )
        .unwrap();
    assert_eq!(transient.send().await.unwrap().status, Status::Pending);
    let third = take(&worker, "third").await.task;
    assert_eq!(third.binding.task_id, second.binding.task_id);
    assert_eq!(third.last_failure.unwrap().reason, "offline");
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_conflicting_write_returns_an_accepted_retry_instead_of_a_publication() {
    let dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(dir.path()).unwrap();
    let mounted = shared.clone();
    let (server, _, _, thread) = support::setup(move || {
        let mut s = Store::open(":memory:")?;
        s.configure_project(
            "survey",
            &[Artifact {
                id: "report".into(),
                kind: ArtifactKind::File,
                revision: None,
                uri: None,
            }],
        )?;
        s.enable_shared(mounted)?;
        for key in ["one", "two"] {
            s.add_task(
                admin(key),
                &NewTask {
                    payload: b"true".to_vec(),
                    depends_on: vec![],
                    scope: vec![Grant {
                        id: "report".into(),
                        access: Access::Write,
                        paths: vec![],
                    }],
                },
            )?;
        }
        Ok(s)
    })
    .await;
    let live = grpc::Running::start(server).await;
    let one = remote(&live, "worker").await;
    let two = remote(&live, "next").await;
    let a = take(&one, "take").await.task;
    let b = take(&two, "take").await.task;
    let stage = |task: &Assignment, contents: &[u8]| {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(contents).unwrap();
        shared
            .stage_file(
                "survey",
                &task.artifacts[0],
                file,
                &CancellationToken::new(),
            )
            .unwrap()
            .unwrap()
    };
    let winner = stage(&a, b"A");
    let loser = stage(&b, b"B");
    let change = one
        .delivery("commit", &a, done(b"1"), vec![], vec![winner.clone()])
        .unwrap();
    let conflict = two
        .delivery("commit", &b, done(b"2"), vec![], vec![loser])
        .unwrap();
    let saved = change.send().await.unwrap();
    assert_eq!(saved.status, Status::Done);
    assert_ne!(saved.integrated_revision.as_ref(), Some(&a.snapshot_id));
    let failed = conflict.send().await.unwrap();
    assert_eq!(failed.status, Status::Pending);
    assert_eq!(failed.integrated_revision, None);
    let retry = take(&two, "again").await.task;
    assert_eq!(saved.integrated_revision.as_ref(), Some(&retry.snapshot_id));
    assert_eq!(retry.binding.task_id, b.binding.task_id);
    assert_eq!(
        retry.artifacts[0].base_revision.as_ref(),
        Some(&winner.result_revision)
    );
    assert_eq!(conflict.send().await.unwrap(), failed);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_receipt_rejects_only_the_split_and_preserves_the_original_lease() {
    use swarmit::service::ResponseLimit;
    let (server, _, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        add(&mut s, "parent", b"true", &[]);
        Ok(s)
    })
    .await;
    let small = grpc::Running::start(
        server
            .clone()
            .with_response_limit(ResponseLimit::new(1024).unwrap()),
    )
    .await;
    let worker = remote(&small, "worker").await;
    let original = take(&worker, "first").await.task;
    let proposal = |n| Outcome::Split {
        tasks: (0..n)
            .map(|i| child(&format!("t{i}"), b"null", &[]))
            .collect(),
    };
    let split = worker
        .delivery("large", &original, proposal(30), vec![], vec![])
        .unwrap();
    let view = || writer.call(|s| s.project_status(admin("check")));
    let before = view().await.unwrap();
    assert_eq!(code(split.send().await.unwrap_err()), "SPLIT_TOO_LARGE");
    let after = view().await.unwrap();
    assert_eq!(after.graph_version, before.graph_version);
    assert_eq!(after.tasks, before.tasks);
    assert_eq!(take(&worker, "still-held").await.task, original);
    let small_split = worker
        .delivery("small", &original, proposal(2), vec![], vec![])
        .unwrap();
    let saved = small_split.send().await.unwrap();
    assert_eq!(saved.replacements.len(), 2);
    assert_eq!(code(split.send().await.unwrap_err()), "SPLIT_TOO_LARGE");
    small.close().await;
    // A larger configuration and an ended lease do not change the rejection.
    let live = grpc::Running::start(server.clone()).await;
    let worker = remote(&live, "worker").await;
    let again = worker
        .delivery("large", &original, proposal(30), vec![], vec![])
        .unwrap();
    assert_eq!(code(again.send().await.unwrap_err()), "SPLIT_TOO_LARGE");
    let changed = worker
        .delivery("large", &original, proposal(1), vec![], vec![])
        .unwrap();
    assert_eq!(code(changed.send().await.unwrap_err()), "REQUEST_CONFLICT");
    let next = take(&worker, "more").await.task;
    let submit = |remote: &swarmit::slave::Remote| {
        remote
            .delivery("nested", &next, proposal(30), vec![], vec![])
            .unwrap()
    };
    let big = submit(&worker).send().await.unwrap();
    assert_eq!(big.replacements.len(), 30);
    live.close().await;
    let small = grpc::Running::start(
        server
            .clone()
            .with_response_limit(ResponseLimit::new(1024).unwrap()),
    )
    .await;
    let too_small = submit(&remote(&small, "worker").await)
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(too_small, Error::Rpc(s) if s.code()==tonic::Code::ResourceExhausted &&
        s.message().contains("recorded delivery") && rejection(&s).is_none())
    );
    small.close().await;
    let restored = grpc::Running::start(server).await;
    assert_eq!(
        submit(&remote(&restored, "worker").await)
            .send()
            .await
            .unwrap(),
        big
    );
    restored.close().await;
    thread.shutdown().await.unwrap();
}

mod common;
#[path = "common/service.rs"]
mod support;

use common::*;
use support::*;
use swarmit::{
    artifact::Shared,
    rpc::*,
    service::{Master, rejection},
    store,
};
use tokio_util::sync::CancellationToken;
use tonic::Code;

fn body(a: &Assignment, id: &str, outcome: Outcome) -> DeliverTaskRequest {
    DeliverTaskRequest {
        project_id: a.project_id.clone(),
        request_id: id.into(),
        task_id: a.task_id.clone(),
        lease_id: a.lease_id.clone(),
        outcome: outcome.into(),
        ..Default::default()
    }
}

fn child(id: &str) -> ProposedTask {
    ProposedTask {
        id: id.into(),
        payload: Some(b" null ".to_vec()),
        ..Default::default()
    }
}

async fn send(server: &Master, request_body: &DeliverTaskRequest) -> DeliverTaskResponse {
    server
        .deliver_task(request("worker", request_body.clone()))
        .await
        .unwrap()
        .into_inner()
}

async fn refused(server: &Master, who: &str, body: &DeliverTaskRequest) -> String {
    let status = server
        .deliver_task(request(who, body.clone()))
        .await
        .unwrap_err();
    rejection(&status).unwrap().code
}

fn project() -> store::Result<store::Store> {
    let mut s = store::Store::open(":memory:")?;
    add(&mut s, "root", b"null", &[]);
    Ok(s)
}

#[tokio::test]
async fn split_success_and_request_for_help_replay_independently() {
    let (server, authority, _, thread) = setup(project).await;
    let a = assigned(&server, "worker", "first").await;
    let mut split = body(&a, "split", Outcome::Split);
    split.tasks = vec![
        ProposedTask {
            depends_on: vec!["a".into()],
            ..child("b")
        },
        child("a"),
    ];
    let saved = send(&server, &split).await;
    assert_eq!(saved.status(), TaskState::Replaced);
    assert_eq!(saved.replacements.len(), 2);
    assert!(saved.integrated_revision.is_none());
    let first = assigned(&server, "worker", "a").await;
    assert_eq!(first.payload, b" null ");
    assert_eq!(first.task_id, saved.replacements["a"]);
    let mut deliver = body(&first, "success", Outcome::Success);
    deliver.outputs = Some(b" 3.00 ".to_vec());
    let done = send(&server, &deliver).await;
    assert_eq!(done.status(), TaskState::Done);
    assert_eq!(done.integrated_revision.as_ref(), Some(&a.snapshot_id));
    let second = assigned(&server, "worker", "b").await;
    assert_eq!(second.task_id, saved.replacements["b"]);
    assert_eq!(second.inputs[&first.task_id], b" 3.00 ");
    let mut failure = body(&second, "help", Outcome::Failure);
    failure.reason = Some("no clearance".into());
    failure.help_request = Some("Which sources are public?".into());
    let blocked = send(&server, &failure).await;
    assert_eq!(blocked.status(), TaskState::Failed);
    let failed = server
        .list_failed_tasks(request(
            "owner",
            ListFailedTasksRequest {
                project_id: "survey".into(),
                request_id: "failures".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .tasks;
    assert_eq!(
        failed[0].failure.as_ref().unwrap().help_request,
        failure.help_request
    );
    for (outcome, reply) in [(&split, saved), (&deliver, done), (&failure, blocked)] {
        assert_eq!(send(&server, outcome).await, reply);
    }
    split.tasks[0].payload = Some(b"null".to_vec());
    deliver.outputs = Some(b"3".to_vec());
    failure.help_request = None;
    for changed in [split, deliver, failure.clone()] {
        assert_eq!(
            refused(&server, "worker", &changed).await,
            "REQUEST_CONFLICT"
        );
    }
    authority.replace(br#"{"principals":[]}"#).unwrap();
    assert_eq!(
        server
            .deliver_task(request("worker", failure))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_and_conflicting_fields_have_distinct_durable_receipts() {
    let (server, _, _, thread) = setup(project).await;
    let a = assigned(&server, "worker", "first").await;
    let mut cases = vec![];
    let mut success = body(&a, "ok", Outcome::Success);
    cases.push((success.clone(), "INVALID_OUTPUTS"));
    success.outputs = Some(b"null".to_vec());
    let mut failure = body(&a, "fail", Outcome::Failure);
    cases.push((failure.clone(), "INVALID_FAILURE"));
    failure.reason = Some("denied".into());
    let mut split = body(&a, "split", Outcome::Split);
    cases.push((split.clone(), "EMPTY_SPLIT"));
    split.tasks = vec![child("a")];
    let mut missing = split.clone();
    missing.tasks.push(ProposedTask {
        payload: None,
        ..child("b")
    });
    cases.push((missing, "INVALID_PAYLOAD"));
    let mut unknown = split.clone();
    unknown.tasks[0].scope.push(Grant {
        id: "table".into(),
        access: 123,
        ..Default::default()
    });
    cases.push((unknown, "INVALID_SCOPE"));
    for n in [0, 123, -1] {
        cases.push((
            DeliverTaskRequest {
                outcome: n,
                ..success.clone()
            },
            "INVALID_DELIVERY",
        ));
    }
    for b in [&success, &split] {
        cases.push((
            DeliverTaskRequest {
                help_request: Some("".into()),
                ..b.clone()
            },
            "INVALID_DELIVERY",
        ));
        cases.push((
            DeliverTaskRequest {
                reason: Some("".into()),
                ..b.clone()
            },
            "INVALID_DELIVERY",
        ));
    }
    for b in [&failure, &split] {
        cases.push((
            DeliverTaskRequest {
                outputs: Some(vec![]),
                ..b.clone()
            },
            "INVALID_DELIVERY",
        ));
        cases.push((
            DeliverTaskRequest {
                attachment_ids: vec!["x".into()],
                ..b.clone()
            },
            "INVALID_DELIVERY",
        ));
        cases.push((
            DeliverTaskRequest {
                artifacts: vec![ArtifactChange::default()],
                ..b.clone()
            },
            "INVALID_DELIVERY",
        ));
    }
    for b in [&success, &failure] {
        cases.push((
            DeliverTaskRequest {
                tasks: vec![child("x")],
                ..b.clone()
            },
            "INVALID_DELIVERY",
        ));
    }
    for (i, (bad, code)) in cases.iter_mut().enumerate() {
        bad.request_id = format!("malformed-{i}");
        assert_eq!(refused(&server, "worker", bad).await, *code);
        let mut altered = bad.clone();
        altered.snapshot_id = Some("".into());
        assert_eq!(
            refused(&server, "worker", &altered).await,
            "REQUEST_CONFLICT"
        );
    }
    for who in ["member", "owner"] {
        assert_eq!(
            server
                .deliver_task(request(who, success.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    assert_eq!(refused(&server, "next", &cases[0].0).await, "LEASE_LOST");
    assert_eq!(send(&server, &success).await.status(), TaskState::Done);
    for (bad, code) in cases {
        assert_eq!(refused(&server, "worker", &bad).await, code);
    }
    assert_eq!(refused(&server, "worker", &failure).await, "LEASE_LOST");
    thread.shutdown().await.unwrap();
}

struct FileCase {
    dir: tempfile::TempDir,
    server: Master,
    authority: swarmit::access::Authority,
    writer: swarmit::writer::Writer,
    thread: swarmit::writer::WriterThread,
    deliver: DeliverTaskRequest,
}

async fn staged_file(enabled: bool) -> FileCase {
    let dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(&dir).unwrap();
    let storage = shared.clone();
    let (server, authority, writer, thread) = setup(move || {
        let mut s = store::Store::open(":memory:")?;
        if enabled {
            s.enable_shared(storage)?;
        }
        s.configure_project(
            "survey",
            &[store::Artifact {
                id: "table".into(),
                kind: store::ArtifactKind::File,
                revision: None,
                uri: None,
            }],
        )?;
        s.add_task(
            admin("a"),
            &store::NewTask {
                depends_on: vec![],
                payload: b"true".to_vec(),
                scope: vec![store::Grant {
                    id: "table".into(),
                    access: store::Access::Write,
                    paths: vec![],
                }],
            },
        )?;
        Ok(s)
    })
    .await;
    let a = assigned(&server, "worker", "claim").await;
    let input = dir.path().join("output.csv");
    std::fs::write(&input, b"response,2").unwrap();
    let staged = shared
        .import_file("survey", "table", input, &CancellationToken::new())
        .unwrap();
    let mut deliver = body(&a, "publish", Outcome::Success);
    deliver.outputs = Some(b"null".to_vec());
    deliver.snapshot_id = Some(a.snapshot_id.clone());
    deliver.artifacts.push(ArtifactChange {
        id: staged.id,
        result_revision: staged.revision.unwrap(),
        uri: staged.uri.unwrap(),
        ..Default::default()
    });
    FileCase {
        dir,
        server,
        authority,
        writer,
        thread,
        deliver,
    }
}

#[tokio::test]
async fn an_unconfigured_master_never_accepts_revision_metadata_alone() {
    let FileCase {
        dir,
        server,
        writer,
        thread,
        deliver,
        ..
    } = staged_file(false).await;
    let denied = server
        .deliver_task(request("worker", deliver.clone()))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::Unavailable);
    assert!(rejection(&denied).is_none());
    assert_eq!(
        assigned(&server, "worker", "keep").await.lease_id,
        deliver.lease_id
    );
    let shared = Shared::open(&dir).unwrap();
    writer.call(move |s| s.enable_shared(shared)).await.unwrap();
    assert_eq!(send(&server, &deliver).await.status(), TaskState::Done);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn real_file_verification_is_required_and_a_replay_needs_no_file_access() {
    let FileCase {
        dir,
        server,
        thread,
        deliver,
        ..
    } = staged_file(true).await;
    let mut bad = deliver.clone();
    bad.request_id = "wrong".into();
    bad.artifacts[0].uri.push_str(".other");
    assert_eq!(refused(&server, "worker", &bad).await, "INVALID_REVISION");
    let done = send(&server, &deliver).await;
    assert_eq!(done.status(), TaskState::Done);
    assert_ne!(done.integrated_revision, deliver.snapshot_id);
    dir.close().unwrap();
    assert_eq!(send(&server, &deliver).await, done);
    assert_eq!(refused(&server, "worker", &bad).await, "INVALID_REVISION");
    thread.shutdown().await.unwrap();
}

#[test]
fn admission_is_bounded_and_a_lease_can_be_renewed_or_access_revoked_during_io() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let FileCase {
                dir: _dir,
                authority,
                writer,
                thread,
                deliver,
                ..
            } = staged_file(true).await;
            let server = Master::with_verification_limit(
                swarmit::access::Gateway::new(writer, authority.clone()),
                std::num::NonZeroU16::new(2).unwrap(),
            );
            for disconnect in [true, false] {
                // Hold the blocking pool so the verification requests stop between
                // their two visits to the writer, independent of filesystem speed.
                let (start, ready) = tokio::sync::oneshot::channel();
                let (end, wait) = std::sync::mpsc::channel();
                let guard = tokio::task::spawn_blocking(move || {
                    start.send(()).unwrap();
                    let _ = wait.recv_timeout(Duration::from_secs(30));
                });
                ready.await.unwrap();
                let mut tasks = tokio::task::JoinSet::new();
                for _ in 0..12 {
                    let server = server.clone();
                    let req = request("worker", deliver.clone());
                    tasks.spawn(async move { server.deliver_task(req).await.unwrap_err().code() });
                }
                for _ in 0..10 {
                    let code = tokio::time::timeout(Duration::from_secs(5), tasks.join_next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    assert_eq!(code, Code::Unavailable);
                }
                if disconnect {
                    tasks.shutdown().await;
                    end.send(()).unwrap();
                    guard.await.unwrap();
                    // Let the cancelled jobs release both slots before trying again.
                    tokio::task::spawn_blocking(|| ()).await.unwrap();
                    continue;
                }
                let renewal = RenewLeaseRequest {
                    project_id: deliver.project_id.clone(),
                    task_id: deliver.task_id.clone(),
                    lease_id: deliver.lease_id.clone(),
                    request_id: "renew".into(),
                    ..Default::default()
                };
                server
                    .renew_lease(request("worker", renewal))
                    .await
                    .unwrap();
                authority.replace(br#"{"principals":[]}"#).unwrap();
                end.send(()).unwrap();
                guard.await.unwrap();
                while let Some(code) = tasks.join_next().await {
                    assert_eq!(code.unwrap(), Code::Unauthenticated);
                }
                authority.replace(&config("admin")).unwrap();
            }
            assert_eq!(
                assigned(&server, "worker", "again").await.lease_id,
                deliver.lease_id
            );
            assert_eq!(send(&server, &deliver).await.status(), TaskState::Done);
            thread.shutdown().await.unwrap();
        });
}

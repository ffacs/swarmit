mod common;
#[path = "common/service.rs"]
mod support;

use common::*;
use prost::Message;
use support::*;
use swarmit::{
    rpc::*,
    service::rejection,
    store::{self, Store},
};
use tonic::Code;

fn add_request(id: &str, payload: Option<&[u8]>) -> AddTaskRequest {
    AddTaskRequest {
        project_id: "survey".into(),
        request_id: id.into(),
        payload: payload.map(<[u8]>::to_vec),
        ..Default::default()
    }
}

fn remove(task: &str, key: &str, version: Option<u64>) -> DeleteTaskRequest {
    DeleteTaskRequest {
        project_id: "survey".into(),
        request_id: key.into(),
        task_id: task.into(),
        expected_node_version: version,
    }
}

fn failures(key: &str) -> ListFailedTasksRequest {
    ListFailedTasksRequest {
        project_id: "survey".into(),
        request_id: key.into(),
    }
}

#[tokio::test]
async fn all_task_administration_checks_the_current_role_before_validation_or_replay() {
    let (server, auth, _, owner) = setup(|| Store::open(":memory:")).await;
    let saved = server
        .add_task(request("owner", add_request("a", Some(b"null"))))
        .await
        .unwrap()
        .into_inner();
    let inspect = GetTaskRequest {
        project_id: "survey".into(),
        request_id: "inspect".into(),
        task_id: saved.task_id.clone(),
    };
    let details = server
        .get_task(request("owner", inspect.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(details.payload, b"null");
    assert_eq!(details.status(), TaskState::Pending);
    server
        .list_failed_tasks(request("owner", failures("read")))
        .await
        .unwrap();
    server
        .delete_task(request("owner", remove(&saved.task_id, "d", None)))
        .await
        .unwrap();
    auth.replace(&config("member")).unwrap();
    for caller in ["owner", "member", "worker"] {
        assert_eq!(
            server
                .get_task(request(caller, inspect.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            server
                .add_task(request(caller, add_request("a", Some(b"null"))))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            server
                .delete_task(request(caller, remove(&saved.task_id, "d", None)))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            server
                .list_failed_tasks(request(caller, failures("read")))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn ordered_payload_bytes_missing_fields_and_unrecognized_grants_keep_distinct_receipts() {
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    let invalid = |mut body: AddTaskRequest, value: i32| {
        body.scope.push(Grant {
            id: "repo".into(),
            access: value,
            paths: vec!["src".into()],
        });
        body
    };
    for (original, changed, code) in [
        (
            add_request("a", None),
            add_request("a", Some(b"")),
            "INVALID_PAYLOAD",
        ),
        (
            add_request("b", Some(b"[")),
            add_request("b", Some(b"[]")),
            "INVALID_PAYLOAD",
        ),
        (
            invalid(add_request("c", Some(b"true")), 99),
            invalid(add_request("c", Some(b"true")), 100),
            "INVALID_SCOPE",
        ),
        (
            invalid(add_request("d", Some(b"true")), 0),
            invalid(add_request("d", Some(b"false")), 0),
            "INVALID_SCOPE",
        ),
    ] {
        for _ in 0..2 {
            let error = server
                .add_task(request("owner", original.clone()))
                .await
                .unwrap_err();
            assert_eq!(rejection(&error).unwrap().code, code);
        }
        let conflict = server
            .add_task(request("owner", changed))
            .await
            .unwrap_err();
        assert_eq!(rejection(&conflict).unwrap().code, "REQUEST_CONFLICT");
    }
    let raw = b"  9007199254740993\n";
    let valid = add_request("valid", Some(raw));
    let saved = server
        .add_task(request("owner", valid.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.status(), TaskState::Pending);
    let replay = server
        .add_task(request("owner", valid))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved, replay);
    let changed = server
        .add_task(request(
            "owner",
            add_request("valid", Some(b"9007199254740993")),
        ))
        .await
        .unwrap_err();
    assert_eq!(rejection(&changed).unwrap().code, "REQUEST_CONFLICT");
    let task = writer
        .call(|s| Ok(claim(s, "worker", "one")))
        .await
        .unwrap();
    assert_eq!(task.payload, raw);
    assert_eq!(task.binding.task_id, saved.task_id);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn add_task_preserves_read_write_paths_and_the_dependency_edge() {
    let (server, _, writer, owner) = setup(|| {
        let mut store = Store::open(":memory:")?;
        store.configure_project(
            "survey",
            &[store::Artifact {
                id: "repo".into(),
                kind: store::ArtifactKind::Git,
                revision: None,
                uri: None,
            }],
        )?;
        Ok(store)
    })
    .await;
    let first = server
        .add_task(request("owner", add_request("first", Some(b"1"))))
        .await
        .unwrap()
        .into_inner()
        .task_id;
    let mut body = add_request("second", Some(b"2"));
    body.depends_on.push(first.clone());
    for (mode, path) in [(Access::Read, "src"), (Access::Write, "src/results")] {
        body.scope.push(Grant {
            id: "repo".into(),
            access: mode.into(),
            paths: vec![path.into()],
        });
    }
    let second = server
        .add_task(request("owner", body))
        .await
        .unwrap()
        .into_inner()
        .task_id;
    let task = writer
        .call(move |s| {
            let initial = claim(s, "worker", "start");
            assert_eq!(initial.binding.task_id, first);
            assert!(matches!(
                s.claim_task(slave("next", "wait"))?,
                store::Claim::Wait { .. }
            ));
            success(s, "worker", "done", &initial, b"true");
            Ok(claim(s, "next", "next"))
        })
        .await
        .unwrap();
    assert_eq!(task.binding.task_id, second);
    assert_eq!(task.inputs.len(), 1);
    assert_eq!(
        task.scope,
        [
            store::Grant {
                id: "repo".into(),
                access: store::Access::Read,
                paths: vec!["src".into()]
            },
            store::Grant {
                id: "repo".into(),
                access: store::Access::Write,
                paths: vec!["src/results".into()]
            }
        ]
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocked_deletion_keeps_a_large_successor_list_and_replays_the_original_refusal() {
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    let (root, mut ids) = writer
        .call(|s| {
            let root = add(s, "root", b"1", &[]);
            let ids = (0..300)
                .map(|i| add(s, &format!("t-{i}"), b"0", &[&root]))
                .collect::<Vec<_>>();
            Ok((root, ids))
        })
        .await
        .unwrap();
    ids.sort();
    let first = server
        .delete_task(request("owner", remove(&root, "blocked", None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.status(), TaskState::Unspecified);
    let refusal = first.refusal.as_ref().unwrap();
    assert_eq!(refusal.code, "HAS_DEPENDENTS");
    assert_eq!(refusal.related_task_ids, ids);
    assert!(first.encoded_len() > 8192);
    assert_eq!(
        DeleteTaskResponse::decode(first.encode_to_vec().as_slice()).unwrap(),
        first
    );
    let deleted = server
        .delete_task(request("owner", remove(&ids[0], "leaf", None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.status(), TaskState::Deleted);
    assert!(deleted.refusal.is_none());
    let replay = server
        .delete_task(request("owner", remove(&root, "blocked", None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, first);
    let fresh = server
        .delete_task(request("owner", remove(&root, "fresh", None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fresh.refusal.unwrap().related_task_ids, ids[1..]);
    let assigned = writer
        .call(|s| Ok(claim(s, "worker", "take")))
        .await
        .unwrap();
    assert_eq!(assigned.binding.task_id, root);
    let running = server
        .delete_task(request("owner", remove(&root, "live", None)))
        .await
        .unwrap()
        .into_inner()
        .refusal
        .unwrap();
    assert_eq!(running.task_state(), TaskState::Running);
    assert_eq!(running.code, "NOT_DELETABLE");
    assert_eq!(running.related_task_ids, ids[1..]);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn failure_review_and_versioned_deletion_replay_without_affecting_new_work() {
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    let task = writer
        .call(|s| {
            let id = add(s, "task", br#""pick""#, &[]);
            let assignment = claim(s, "worker", "claim");
            s.deliver_task(
                slave("worker", "report"),
                &assignment.binding,
                &store::Outcome::Failure {
                    reason: "missing consent".into(),
                    help_request: Some("which rows?".into()),
                },
            )?;
            Ok(id)
        })
        .await
        .unwrap();
    let view = server
        .list_failed_tasks(request("owner", failures("read")))
        .await
        .unwrap()
        .into_inner();
    let failed = &view.tasks[0];
    assert_eq!(failed.task_id, task);
    assert_eq!(failed.attempts_used, 1);
    assert_eq!(failed.attempts_allowed, 3);
    assert_eq!(failed.failure.as_ref().unwrap().reason, "missing consent");
    assert_eq!(
        failed.failure.as_ref().unwrap().help_request.as_deref(),
        Some("which rows?")
    );
    let version = failed.node_version;
    for (key, expected) in [("missing", None), ("stale", Some(version - 1))] {
        let error = server
            .delete_task(request("owner", remove(&task, key, expected)))
            .await
            .unwrap_err();
        assert_eq!(rejection(&error).unwrap().code, "STALE_FAILURE");
    }
    let deletion = remove(&task, "delete", Some(version));
    let saved = server
        .delete_task(request("owner", deletion.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.status(), TaskState::Deleted);
    assert_eq!(saved.task_id, task);
    let conflict = server
        .delete_task(request("owner", remove(&task, "delete", None)))
        .await
        .unwrap_err();
    assert_eq!(rejection(&conflict).unwrap().code, "REQUEST_CONFLICT");
    let replay = server
        .list_failed_tasks(request("owner", failures("read")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, view);
    let current = server
        .list_failed_tasks(request("owner", failures("fresh")))
        .await
        .unwrap()
        .into_inner();
    assert!(current.tasks.is_empty());
    let replacement = server
        .add_task(request("owner", add_request("new", Some(br#""only r1""#))))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(replacement.task_id, task);
    let retired = server
        .delete_task(request("owner", remove(&task, "late", Some(version))))
        .await
        .unwrap_err();
    assert_eq!(rejection(&retired).unwrap().code, "MISSING_TASK");
    assert_eq!(
        server
            .delete_task(request("owner", deletion))
            .await
            .unwrap()
            .into_inner(),
        saved
    );
    let next = writer
        .call(|s| Ok(claim(s, "next", "fresh")))
        .await
        .unwrap();
    assert_eq!(next.binding.task_id, replacement.task_id);
    assert_eq!(next.payload, br#""only r1""#);
    assert!(next.last_failure.is_none());
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_stale_review_with_successors_preserves_the_version_error_and_original_ids() {
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    let (id, successor, assignment) = writer
        .call(|s| {
            let a = add(s, "a", b"null", &[]);
            let b = add(s, "b", b"true", &[&a]);
            let active = claim(s, "worker", "active");
            Ok((a, b, active))
        })
        .await
        .unwrap();
    let stale = remove(&id, "old-view", Some(1));
    let original = server
        .delete_task(request("owner", stale.clone()))
        .await
        .unwrap()
        .into_inner();
    let refusal = original.refusal.as_ref().unwrap();
    assert_eq!(refusal.code, "STALE_NODE");
    assert_eq!(refusal.task_state(), TaskState::Running);
    assert_eq!(refusal.related_task_ids, [successor.as_str()]);
    writer
        .call(move |s| {
            s.deliver_task(
                slave("worker", "help"),
                &assignment.binding,
                &store::Outcome::Failure {
                    reason: "unknown".into(),
                    help_request: Some("help?".into()),
                },
            )
        })
        .await
        .unwrap();
    let failed = server
        .delete_task(request("owner", remove(&id, "failed", Some(1))))
        .await
        .unwrap()
        .into_inner()
        .refusal
        .unwrap();
    assert_eq!(failed.code, "STALE_FAILURE");
    assert_eq!(failed.task_state(), TaskState::Failed);
    assert_eq!(failed.related_task_ids, [successor.as_str()]);
    let deleted = server
        .delete_task(request("owner", remove(&successor, "delete", None)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.status(), TaskState::Deleted);
    let replay = server
        .delete_task(request("owner", stale))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, original);
    owner.shutdown().await.unwrap();
}

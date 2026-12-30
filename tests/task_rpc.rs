mod common;
#[path = "common/service.rs"]
mod support;

use common::*;
use prost::Message;
use std::io::Write;
use support::*;
use swarmit::{
    artifact::Shared,
    rpc::*,
    service::rejection,
    store::{self, Store},
};
use tokio_util::sync::CancellationToken;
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

#[tokio::test]
async fn artifact_read_and_diff_enforce_admin_role_and_inspect_file_and_git_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let src_dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(dir.path()).unwrap();
    let shared_for_store = shared.clone();
    let shared_for_stage = shared.clone();
    let token = CancellationToken::new();

    // Seed a source Git repo and import it into Shared storage.
    let mut init_opts = git2::RepositoryInitOptions::new();
    init_opts
        .initial_head("main")
        .unwrap()
        .external_template(false);
    let src = git2::Repository::init_opts(src_dir.path(), &init_opts).unwrap();
    let rev1 = {
        let mut builder = src.treebuilder(None).unwrap();
        let readme = src.blob(b"hello world\n").unwrap();
        let bin = src.blob(&[0xff, 0x00, 0xfe, 0x01]).unwrap();
        builder.insert("README.md", readme, 0o100644).unwrap();
        builder.insert("data.bin", bin, 0o100644).unwrap();
        let tree = src.find_tree(builder.write().unwrap()).unwrap();
        let sig = git2::Signature::now("test", "test@example.com").unwrap();
        src.commit(Some("HEAD"), &sig, &sig, "init", &tree, &[])
            .unwrap()
            .to_string()
    };
    let imported = shared
        .import_git("survey", "repo", Some((src_dir.path(), &rev1)), &token)
        .unwrap();
    let rev1 = imported.revision.clone().unwrap();

    let (server, _, writer, owner) = setup(move || {
        let mut store = Store::open(":memory:")?;
        store.enable_shared(shared_for_store)?;
        store.configure_project(
            "survey",
            &[
                store::Artifact {
                    id: "notes".into(),
                    kind: store::ArtifactKind::File,
                    revision: None,
                    uri: None,
                },
                imported,
            ],
        )?;
        Ok(store)
    })
    .await;

    // Publish both a File artifact revision and a second Git commit via verified delivery.
    let (file_rev, rev2) = writer
        .call(move |s| {
            let token = CancellationToken::new();
            s.add_task(
                admin("add-file"),
                &store::NewTask {
                    payload: b"true".to_vec(),
                    depends_on: vec![],
                    scope: vec![
                        store::Grant {
                            id: "notes".into(),
                            access: store::Access::Write,
                            paths: vec![],
                        },
                        store::Grant {
                            id: "repo".into(),
                            access: store::Access::Read,
                            paths: vec![],
                        },
                        store::Grant {
                            id: "repo".into(),
                            access: store::Access::Write,
                            paths: vec![],
                        },
                    ],
                },
            )?;
            let a = claim(s, "worker", "claim-file");
            let file_pin = a.artifacts.iter().find(|p| p.id == "notes").unwrap();
            let git_pin = a.artifacts.iter().find(|p| p.id == "repo").unwrap();

            let mut tmp = tempfile::tempfile().unwrap();
            tmp.write_all(b"line1\nline2\nline3\n").unwrap();
            let file_change = shared_for_stage
                .stage_file("survey", file_pin, tmp, &token)
                .unwrap()
                .unwrap();

            let attempt_dir = tempfile::tempdir().unwrap();
            let wt = shared_for_stage
                .checkout_git("survey", git_pin, &a.scope, attempt_dir.path(), &token)
                .unwrap();
            std::fs::write(wt.path().join("README.md"), b"hello swarmit\nsecond line\n").unwrap();
            let git_change = shared_for_stage
                .stage_git("survey", git_pin, &a.scope, wt.path(), &token)
                .unwrap()
                .unwrap();

            let extras = store::DeliveryExtras {
                snapshot_id: Some(a.snapshot_id.clone()),
                artifacts: vec![file_change.clone(), git_change.clone()],
                ..Default::default()
            };
            let call = slave("worker", "deliver-file");
            let store::DeliveryPreflight::Verify(job) = s.begin_delivery(
                call,
                a.binding.clone(),
                store::Outcome::Success {
                    outputs: b"{}".to_vec(),
                },
                extras,
            )?
            else {
                panic!("expected verification");
            };
            s.commit_delivery(call, job.verify(&token))?;
            Ok((file_change.result_revision, git_change.result_revision))
        })
        .await
        .unwrap();

    // Non-admins are denied on both RPCs.
    for caller in ["member", "worker"] {
        assert_eq!(
            server
                .read_artifact_file(request(
                    caller,
                    ReadArtifactFileRequest {
                        project_id: "survey".into(),
                        request_id: format!("deny-read-{caller}"),
                        artifact_id: "notes".into(),
                        revision: None,
                        path: None,
                        max_bytes: None,
                    },
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            server
                .get_artifact_diff(request(
                    caller,
                    GetArtifactDiffRequest {
                        project_id: "survey".into(),
                        request_id: format!("deny-diff-{caller}"),
                        artifact_id: "repo".into(),
                        base_revision: Some(rev1.clone()),
                        target_revision: Some(rev2.clone()),
                        paths: vec![],
                        max_bytes: None,
                    },
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }

    // File artifact preview + truncation + rejecting diff on File.
    let file_full = server
        .read_artifact_file(request(
            "owner",
            ReadArtifactFileRequest {
                project_id: "survey".into(),
                request_id: "read-file-full".into(),
                artifact_id: "notes".into(),
                revision: None,
                path: None,
                max_bytes: Some(1024),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(file_full.revision, file_rev);
    assert_eq!(file_full.encoding, "utf-8");
    assert_eq!(file_full.content.as_deref(), Some("line1\nline2\nline3\n"));
    assert!(!file_full.truncated);

    let file_trunc = server
        .read_artifact_file(request(
            "owner",
            ReadArtifactFileRequest {
                project_id: "survey".into(),
                request_id: "read-file-trunc".into(),
                artifact_id: "notes".into(),
                revision: Some(file_rev.clone()),
                path: None,
                max_bytes: Some(5),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(file_trunc.content.as_deref(), Some("line1"));
    assert!(file_trunc.truncated);
    assert_eq!(file_trunc.total_bytes, 18);

    assert_eq!(
        server
            .get_artifact_diff(request(
                "owner",
                GetArtifactDiffRequest {
                    project_id: "survey".into(),
                    request_id: "diff-file-err".into(),
                    artifact_id: "notes".into(),
                    base_revision: None,
                    target_revision: None,
                    paths: vec![],
                    max_bytes: None,
                },
            ))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    // Git artifact UTF-8 and binary previews.
    let git_readme = server
        .read_artifact_file(request(
            "owner",
            ReadArtifactFileRequest {
                project_id: "survey".into(),
                request_id: "read-git-readme".into(),
                artifact_id: "repo".into(),
                revision: None,
                path: Some("README.md".into()),
                max_bytes: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(git_readme.revision, rev2);
    assert_eq!(git_readme.encoding, "utf-8");
    assert_eq!(
        git_readme.content.as_deref(),
        Some("hello swarmit\nsecond line\n")
    );

    let git_bin = server
        .read_artifact_file(request(
            "owner",
            ReadArtifactFileRequest {
                project_id: "survey".into(),
                request_id: "read-git-bin".into(),
                artifact_id: "repo".into(),
                revision: Some(rev1.clone()),
                path: Some("data.bin".into()),
                max_bytes: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(git_bin.encoding, "binary");
    assert!(git_bin.content.is_none());
    assert_eq!(git_bin.total_bytes, 4);

    // Git artifact unified diff between rev1 and rev2.
    let diff = server
        .get_artifact_diff(request(
            "owner",
            GetArtifactDiffRequest {
                project_id: "survey".into(),
                request_id: "diff-git".into(),
                artifact_id: "repo".into(),
                base_revision: Some(rev1),
                target_revision: Some(rev2.clone()),
                paths: vec!["README.md".into()],
                max_bytes: Some(8192),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(diff.target_revision, rev2);
    assert_eq!(diff.changed_paths, vec!["README.md"]);
    assert!(diff.diff.contains("-hello world"));
    assert!(diff.diff.contains("+hello swarmit"));
    assert!(!diff.truncated);

    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn list_projects_and_register_artifact_work_dynamically_with_rbac_and_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let shared = Shared::open(dir.path()).unwrap();
    let shared_for_store = shared.clone();

    let (server, _, _, owner) = setup(move || {
        let mut store = Store::open(":memory:")?;
        store.enable_shared(shared_for_store)?;
        store.configure_project("survey", &[])?;
        Ok(store)
    })
    .await;

    // ListProjects returns each caller's granted projects and roles.
    let owner_projects = server
        .list_projects(request(
            "owner",
            ListProjectsRequest {
                request_id: "lp-owner".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(owner_projects.projects.len(), 1);
    assert_eq!(owner_projects.projects[0].project_id, "survey");
    assert_eq!(owner_projects.projects[0].roles, vec!["admin", "member"]);

    let worker_projects = server
        .list_projects(request(
            "worker",
            ListProjectsRequest {
                request_id: "lp-worker".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(worker_projects.projects.len(), 1);
    assert_eq!(worker_projects.projects[0].roles, vec!["slave"]);

    // Non-admin cannot register artifacts.
    assert_eq!(
        server
            .register_artifact(request(
                "member",
                RegisterArtifactRequest {
                    project_id: "survey".into(),
                    request_id: "reg-deny".into(),
                    artifact_id: "spec".into(),
                    kind: ArtifactKind::File.into(),
                    initial_bytes: None,
                },
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    // Register a File artifact with initial content, replay idempotently, and read it back.
    let reg_req = RegisterArtifactRequest {
        project_id: "survey".into(),
        request_id: "reg-spec".into(),
        artifact_id: "spec".into(),
        kind: ArtifactKind::File.into(),
        initial_bytes: Some(b"dynamic content\n".to_vec()),
    };
    let first = server
        .register_artifact(request("owner", reg_req.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(first.created);
    let summary = first.artifact.as_ref().unwrap();
    assert_eq!(summary.id, "spec");
    assert!(summary.revision.is_some());

    let replay = server
        .register_artifact(request("owner", reg_req))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, first);

    let preview = server
        .read_artifact_file(request(
            "owner",
            ReadArtifactFileRequest {
                project_id: "survey".into(),
                request_id: "read-spec".into(),
                artifact_id: "spec".into(),
                revision: None,
                path: None,
                max_bytes: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(preview.content.as_deref(), Some("dynamic content\n"));

    // Register an empty Git artifact and verify duplicate ID with new request_id is rejected.
    let git_reg = server
        .register_artifact(request(
            "owner",
            RegisterArtifactRequest {
                project_id: "survey".into(),
                request_id: "reg-git".into(),
                artifact_id: "scratch-repo".into(),
                kind: ArtifactKind::Git.into(),
                initial_bytes: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(git_reg.created);
    assert_eq!(git_reg.artifact.as_ref().unwrap().id, "scratch-repo");
    assert!(git_reg.artifact.as_ref().unwrap().revision.is_none());

    let dup = server
        .register_artifact(request(
            "owner",
            RegisterArtifactRequest {
                project_id: "survey".into(),
                request_id: "reg-dup".into(),
                artifact_id: "spec".into(),
                kind: ArtifactKind::File.into(),
                initial_bytes: None,
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(rejection(&dup).unwrap().code, "INVALID_ARTIFACT");

    owner.shutdown().await.unwrap();
}

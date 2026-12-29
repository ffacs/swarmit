mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/slave.rs"]
mod slave_client;
#[path = "common/service.rs"]
mod support;
use common::*;
use support::*;
use swarmit::{
    rpc::{claim_task_response::Result as Poll, *},
    service::{Master, rejection},
    store,
};
use tonic::Code;

fn poll(key: &str) -> ClaimTaskRequest {
    ClaimTaskRequest {
        project_id: "survey".into(),
        request_id: key.into(),
    }
}

async fn claim_rpc(server: &Master, caller: &str, key: &str) -> Poll {
    server
        .claim_task(request(caller, poll(key)))
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
}

fn beat(a: &Assignment, key: &str) -> RenewLeaseRequest {
    RenewLeaseRequest {
        project_id: a.project_id.clone(),
        request_id: key.into(),
        task_id: a.task_id.clone(),
        lease_id: a.lease_id.clone(),
    }
}

#[tokio::test]
async fn only_the_holder_can_renew_and_replays_report_the_current_remaining_time() {
    let clock = Clock::default();
    let time = clock.clone();
    let (server, _, _, thread) = setup(move || {
        let mut s = time.open(":memory:");
        add(&mut s, "a", b"true", &[]);
        Ok(s)
    })
    .await;
    let Poll::Assigned(first) = claim_rpc(&server, "worker", "a").await else {
        panic!()
    };
    assert_eq!((first.observed_at, first.expires_at), (0, 100));
    for who in ["owner", "member"] {
        assert_eq!(
            server
                .claim_task(request(who, poll("a")))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            server
                .renew_lease(request(who, beat(&first, "b")))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let foreign = server
        .renew_lease(request("next", beat(&first, "b")))
        .await
        .unwrap_err();
    assert_eq!(rejection(&foreign).unwrap().code, "LEASE_LOST");
    clock.set(40);
    let renew = server
        .renew_lease(request("worker", beat(&first, "b")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(renew.lease_id, first.lease_id);
    assert_eq!((renew.observed_at, renew.expires_at), (40, 140));
    let mut task_changed = beat(&first, "b");
    task_changed.task_id = "different".into();
    let mut lease_changed = beat(&first, "b");
    lease_changed.lease_id = "different".into();
    for altered in [task_changed, lease_changed] {
        let denied = server
            .renew_lease(request("worker", altered))
            .await
            .unwrap_err();
        assert_eq!(rejection(&denied).unwrap().code, "REQUEST_CONFLICT");
    }
    clock.set(120);
    let saved = server
        .renew_lease(request("worker", beat(&first, "b")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((saved.observed_at, saved.expires_at), (120, 140));
    for key in ["a", "new"] {
        let Poll::Assigned(current) = claim_rpc(&server, "worker", key).await else {
            panic!()
        };
        assert_eq!(current.lease_id, first.lease_id);
        assert_eq!((current.observed_at, current.expires_at), (120, 140));
    }
    clock.set(140);
    let Poll::Assigned(replacement) = claim_rpc(&server, "next", "more").await else {
        panic!()
    };
    assert_ne!(replacement.lease_id, first.lease_id);
    assert_eq!(replacement.task_id, first.task_id);
    for stale in [
        server
            .claim_task(request("worker", poll("a")))
            .await
            .unwrap_err(),
        server
            .claim_task(request("worker", poll("new")))
            .await
            .unwrap_err(),
        server
            .renew_lease(request("worker", beat(&first, "b")))
            .await
            .unwrap_err(),
        server
            .renew_lease(request("worker", beat(&first, "late")))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(rejection(&stale).unwrap().code, "LEASE_LOST");
    }
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn revocation_inside_the_renewal_withholds_its_reply_but_preserves_the_receipt() {
    use std::sync::{Arc, Mutex};
    use swarmit::access::Authority;

    // The injected clock runs after writer admission, inside the transaction.
    let revoke = Arc::new(Mutex::new(None::<Authority>));
    let hook = revoke.clone();
    let (server, authority, _, thread) = setup(move || {
        let mut s = store::Store::open_with_clock(
            ":memory:",
            store::LeasePolicy {
                duration_ms: 100,
                max_attempts: 3,
            },
            move || {
                if let Some(auth) = hook.lock().unwrap().take() {
                    auth.replace(br#"{"principals":[]}"#).unwrap();
                    50
                } else {
                    0
                }
            },
        )?;
        add(&mut s, "job", b"1", &[]);
        Ok(s)
    })
    .await;
    let Poll::Assigned(task) = claim_rpc(&server, "worker", "a").await else {
        panic!()
    };
    assert_eq!(task.expires_at, 100);
    for _ in 0..2 {
        *revoke.lock().unwrap() = Some(authority.clone());
        let denied = server
            .renew_lease(request("worker", beat(&task, "heartbeat")))
            .await
            .unwrap_err();
        assert_eq!(denied.code(), Code::Unauthenticated);
        authority.replace(&config("admin")).unwrap();
    }
    let restored = server
        .renew_lease(request("worker", beat(&task, "heartbeat")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((restored.observed_at, restored.expires_at), (50, 150));
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn assignments_forward_only_pinned_sources_and_direct_committed_data_in_order() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().to_owned();
    let (server, _, writer, thread) = setup(move || {
        let mut s = Clock::default().open(":memory:");
        s.enable_attachments(data, 64)?;
        s.configure_project(
            "survey",
            &["repo", "other"].map(|id| store::Artifact {
                id: id.into(),
                kind: store::ArtifactKind::Git,
                revision: Some("base".into()),
                uri: Some(format!("file:///{id}")),
            }),
        )?;
        Ok(s)
    })
    .await;
    let (producer, child, files) = writer
        .call(|s| {
            let producer = add(s, "producer", b"null", &[]);
            let child = s
                .add_task(
                    admin("child"),
                    &store::NewTask {
                        payload: b"  9007199254740993 ".to_vec(),
                        depends_on: vec![producer.clone()],
                        scope: vec![store::Grant {
                            id: "repo".into(),
                            access: store::Access::Read,
                            paths: vec!["api".into()],
                        }],
                    },
                )?
                .task_id;
            let first = claim(s, "worker", "claim");
            let mut files = Vec::new();
            for name in ["z", "a"] {
                let upload = s.begin_upload(
                    slave("worker", name),
                    store::UploadHeader {
                        binding: first.binding.clone(),
                        name: name.into(),
                        size_bytes: 0,
                        sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                            .into(),
                    },
                )?;
                files.push(s.commit_upload(slave("worker", name), upload.finish()?)?);
            }
            s.deliver_with(
                slave("worker", "done"),
                &first.binding,
                &store::Outcome::Success {
                    outputs: b" null ".to_vec(),
                },
                &store::DeliveryExtras {
                    attachment_ids: files
                        .iter()
                        .map(|file| file.attachment_id.clone())
                        .collect(),
                    ..Default::default()
                },
            )?;
            Ok((producer, child, files))
        })
        .await
        .unwrap();
    let Poll::Assigned(a) = claim_rpc(&server, "next", "take").await else {
        panic!()
    };
    assert_eq!(a.project_id, "survey");
    assert_eq!(a.task_id, child);
    assert_eq!(a.payload, b"  9007199254740993 ");
    assert_eq!(a.inputs.len(), 1);
    assert_eq!(a.inputs[&producer], b" null ");
    assert_eq!(a.input_attachments.len(), 1);
    assert_eq!(
        a.input_attachments[&producer].attachments,
        files.into_iter().map(Attachment::from).collect::<Vec<_>>()
    );
    assert!(!a.snapshot_id.is_empty());
    assert_eq!(
        a.artifacts,
        [PinnedArtifact {
            id: "repo".into(),
            kind: ArtifactKind::Git.into(),
            base_revision: Some("base".into()),
            uri: Some("file:///repo".into())
        }]
    );
    assert_eq!(
        a.scope,
        [Grant {
            id: "repo".into(),
            access: Access::Read.into(),
            paths: vec!["api".into()]
        }]
    );
    assert!(a.last_failure.is_none() && a.guidance.is_none());
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn fresh_polls_reflect_intervention_while_idle_replays_keep_their_original_decision() {
    let (server, _, writer, thread) = setup(|| Ok(Clock::default().open(":memory:"))).await;
    let complete = claim_rpc(&server, "next", "complete").await;
    assert!(matches!(complete, Poll::Complete(_)));
    let attempt = writer
        .call(|s| {
            add(s, "t", b"0", &[]);
            Ok(claim(s, "worker", "a"))
        })
        .await
        .unwrap();
    let wait = claim_rpc(&server, "next", "waiting").await;
    let Poll::Wait(ref delay) = wait else {
        panic!()
    };
    let failed = writer
        .call(move |s| {
            s.deliver_task(
                slave("worker", "help"),
                &attempt.binding,
                &store::Outcome::Failure {
                    reason: "consent".into(),
                    help_request: Some("which?".into()),
                },
            )?;
            Ok(s.list_failed_tasks(admin("list"))?.remove(0))
        })
        .await
        .unwrap();
    let blocked = claim_rpc(&server, "next", "blocked").await;
    let Poll::Blocked(ref info) = blocked else {
        panic!()
    };
    assert!(info.retry_after_ms > delay.retry_after_ms && delay.retry_after_ms > 0);
    assert_eq!(
        info.blockers,
        [Blocker {
            task_id: failed.task_id.clone(),
            reason: "consent".into()
        }]
    );
    writer
        .call(move |s| {
            s.retry_task(
                admin("reply"),
                &failed.task_id,
                failed.node_version,
                Some("r42"),
            )
        })
        .await
        .unwrap();
    for (id, old) in [
        ("complete", complete),
        ("waiting", wait),
        ("blocked", blocked),
    ] {
        assert_eq!(claim_rpc(&server, "next", id).await, old);
    }
    let Poll::Assigned(a) = claim_rpc(&server, "next", "new").await else {
        panic!()
    };
    assert_eq!(a.guidance.as_deref(), Some("r42"));
    assert_eq!(
        a.last_failure.unwrap().help_request.as_deref(),
        Some("which?")
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocked_names_conflicting_versions_and_planning_budget_without_admin_details() {
    let time = Clock::default();
    let clock = time.clone();
    let (server, _, writer, thread) = setup(move || Ok(clock.open(":memory:"))).await;
    let (ids, failure) = writer
        .call(|s| {
            let mut ids = std::collections::BTreeMap::new();
            for goal in ["omit quotes", "add quotes"] {
                let id = s.submit_requirement(admin(goal), goal)?.requirement_id;
                let job = s.start_planning("survey")?.unwrap();
                s.adopt_plan(&job, &store::Plan::default())?;
                ids.insert(id, 1);
            }
            let run = s.start_maintenance("survey")?.unwrap();
            s.finish_maintenance(
                &run,
                Some(&store::MaintenanceProposal {
                    conflicts: vec![store::ConflictReport {
                        requirement_ids: ids.keys().cloned().collect(),
                        question: "private decision".into(),
                    }],
                    ..Default::default()
                }),
            )?;
            let failure = s.submit_requirement(admin("fail"), "fail")?.requirement_id;
            Ok((ids, failure))
        })
        .await
        .unwrap();
    assert!(matches!(
        claim_rpc(&server, "next", "planning").await,
        Poll::Wait(_)
    ));
    for now in [0, 1000, 3000] {
        time.set(now);
        writer
            .call(|s| {
                let job = s.start_planning("survey")?.unwrap();
                s.planning_failed(&job, store::PlanFailure::Execution("private detail".into()))
            })
            .await
            .unwrap();
    }
    let Poll::Blocked(info) = claim_rpc(&server, "next", "after").await else {
        panic!()
    };
    let live = grpc::Running::start(server).await;
    let remote = slave_client::remote(&live, "next").await;
    let store::Claim::Blocked {
        blockers,
        failed_requirements,
        conflicting_requirements,
        ..
    } = remote.claim("after").await.unwrap()
    else {
        panic!()
    };
    assert!(blockers.is_empty());
    assert_eq!(
        failed_requirements,
        [store::PlanningBlocker {
            requirement_id: failure.clone(),
            version: 1,
            reason: store::PlanningBlockReason::AttemptsExhausted,
        }]
    );
    assert_eq!(conflicting_requirements, std::slice::from_ref(&ids));
    live.close().await;
    assert_eq!(
        info.failed_requirements,
        [PlanningBlocker {
            requirement_id: failure,
            version: 1,
            reason: PlanningBlockReason::AttemptsExhausted.into()
        }]
    );
    assert_eq!(
        info.conflicting_requirements,
        [ConflictVersions { versions: ids }]
    );
    assert!(info.blockers.is_empty());
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_polls_are_scoped_by_principal_and_revocation_precedes_any_replay() {
    let (server, auth, _, thread) = setup(|| {
        let mut s = Clock::default().open(":memory:");
        add(&mut s, "only", b"null", &[]);
        Ok(s)
    })
    .await;
    let (a, b) = tokio::join!(
        claim_rpc(&server, "worker", "same"),
        claim_rpc(&server, "next", "same")
    );
    let (who, task) = match (a, b) {
        (Poll::Assigned(task), Poll::Wait(_)) => ("worker", task),
        (Poll::Wait(_), Poll::Assigned(task)) => ("next", task),
        other => panic!("expected one assignment and one wait: {other:?}"),
    };
    let heart = beat(&task, "heart");
    server
        .renew_lease(request(who, heart.clone()))
        .await
        .unwrap();
    auth.replace(br#"{"principals":[]}"#).unwrap();
    assert_eq!(
        server
            .claim_task(request(who, poll("same")))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        server
            .renew_lease(request(who, heart))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    thread.shutdown().await.unwrap();
}

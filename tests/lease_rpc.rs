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
        ..Default::default()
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
        ..Default::default()
    }
}

#[tokio::test]
async fn worker_slots_allow_one_slave_key_to_hold_multiple_concurrent_leases() {
    let (server, _, writer, thread) = setup(|| Ok(Clock::default().open(":memory:"))).await;
    let (t1, t2, t3) = writer
        .call(|s| {
            let t1 = add(s, "t1", b"1", &[]);
            let t2 = add(s, "t2", b"2", &[]);
            let t3 = add(s, "t3", b"3", &[]);
            Ok((t1, t2, t3))
        })
        .await
        .unwrap();

    let claim_slot = |key: &str, slot: Option<u8>, inst: &str| {
        let mut req = request("worker", poll(key));
        req.metadata_mut()
            .insert("swarmit-instance-id", inst.parse().unwrap());
        if let Some(s) = slot {
            req.metadata_mut()
                .insert("swarmit-worker-slot", u16::from(s).into());
        }
        req
    };

    let inst0 = uuid::Uuid::new_v4().to_string();
    let inst1 = uuid::Uuid::new_v4().to_string();
    let inst2 = uuid::Uuid::new_v4().to_string();

    let Poll::Assigned(a0) = server
        .claim_task(claim_slot("c0", None, &inst0))
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
    else {
        panic!()
    };
    let Poll::Assigned(a1) = server
        .claim_task(claim_slot("c1", Some(1), &inst1))
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
    else {
        panic!()
    };
    let Poll::Assigned(a2) = server
        .claim_task(claim_slot("c2", Some(2), &inst2))
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
    else {
        panic!()
    };
    assert_eq!([a0.task_id, a1.task_id, a2.task_id], [t1, t2, t3]);

    // A rogue second process colliding on slot 1 still gets INSTANCE_CONFLICT.
    let rogue = uuid::Uuid::new_v4().to_string();
    let err = server
        .claim_task(claim_slot("rogue", Some(1), &rogue))
        .await
        .unwrap_err();
    assert_eq!(rejection(&err).unwrap().code, "INSTANCE_CONFLICT");

    // Invalid slot numbers (0 or 65) are rejected with InvalidArgument.
    for bad_slot in ["0", "65", "abc"] {
        let mut req = request("worker", poll("bad"));
        req.metadata_mut()
            .insert("swarmit-worker-slot", bad_slot.parse().unwrap());
        assert_eq!(
            server.claim_task(req).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }

    // All 3 concurrent leases show up in project_activity details.
    let act = server
        .get_project_activity(request(
            "owner",
            GetProjectActivityRequest {
                project_id: "survey".into(),
                request_id: "act".into(),
                details: true,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(act.active_leases, 3);
    assert_eq!(act.slaves.len(), 3);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn instance_checks_survive_restart_and_apply_to_replays_until_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("master.db");
    let clock = Clock::default();
    let open = || {
        let path = path.clone();
        let clock = clock.clone();
        move || Ok(clock.open(path))
    };
    let (server, _, writer, thread) = setup(open()).await;
    writer
        .call(|s| Ok(add(s, "add", b"42", &[])))
        .await
        .unwrap();
    let instance = uuid::Uuid::new_v4().to_string();
    let replica = uuid::Uuid::new_v4().to_string();
    let req = |key: &str, id: &str| {
        let mut req = request("worker", poll(key));
        req.metadata_mut()
            .insert("swarmit-instance-id", id.parse().unwrap());
        req
    };
    let mut duplicate = req("bad", &instance);
    duplicate
        .metadata_mut()
        .append("swarmit-instance-id", replica.parse().unwrap());
    for invalid in [duplicate, req("bad", "bad")] {
        assert_eq!(
            server.claim_task(invalid).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let Some(Poll::Assigned(first)) = server
        .claim_task(req("claim", &instance))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    thread.shutdown().await.unwrap();
    let (server, _, _, thread) = setup(open()).await;
    clock.set(50);
    for refused in [
        req("claim", &replica),
        req("fresh", &replica),
        request("worker", poll("legacy")),
    ] {
        let error = server.claim_task(refused).await.unwrap_err();
        assert_eq!(rejection(&error).unwrap().code, "INSTANCE_CONFLICT");
    }
    for key in ["claim", "reconnect"] {
        let Some(Poll::Assigned(same)) = server
            .claim_task(req(key, &instance))
            .await
            .unwrap()
            .into_inner()
            .result
        else {
            panic!()
        };
        assert_eq!(same.lease_id, first.lease_id);
        assert_eq!(same.expires_at, first.expires_at);
    }
    clock.set(first.expires_at);
    let Some(Poll::Assigned(new)) = server
        .claim_task(req("takeover", &replica))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    assert_ne!(new.lease_id, first.lease_id);
    assert_eq!(new.task_id, first.task_id);
    thread.shutdown().await.unwrap();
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
    assert_eq!(
        replacement.last_failure,
        Some(Failure {
            reason: "Lease expired".into(),
            help_request: None,
        })
    );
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
    assert!(a.last_failure.is_none());
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn fresh_polls_see_replacement_work_while_idle_replays_keep_their_original_decision() {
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
    let live = grpc::Running::start(server.clone()).await;
    let remote = slave_client::remote(&live, "next").await;
    let store::Claim::Blocked {
        blockers,
        retry_after_ms,
    } = remote.claim("blocked").await.unwrap()
    else {
        panic!()
    };
    assert_eq!(retry_after_ms, info.retry_after_ms);
    assert_eq!(
        blockers,
        [store::Blocker {
            task_id: failed.task_id.clone(),
            reason: "consent".into(),
        }]
    );
    live.close().await;
    let replacement = writer
        .call(move |s| {
            s.delete_task(admin("delete"), &failed.task_id, Some(failed.node_version))?;
            let id = add(s, "new-task", br#""only r42""#, &[]);
            assert_ne!(id, failed.task_id);
            Ok(id)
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
    assert_eq!(a.task_id, replacement);
    assert_eq!(a.payload, br#""only r42""#);
    assert!(a.last_failure.is_none());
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

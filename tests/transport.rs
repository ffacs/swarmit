mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/stream.rs"]
mod stream;
#[path = "common/service.rs"]
mod support;

use grpc::*;
use support::*;
use swarmit::{
    rpc::{claim_task_response::Result as Poll, wait_for_task_response::Result as Event, *},
    service::rejection,
    store::{self, Store},
};
use tokio::time::{Duration, timeout};
use tonic::{Code, Request, Status, Streaming};

fn project() -> String {
    "survey".into()
}

fn read() -> GetProjectStatusRequest {
    GetProjectStatusRequest {
        project_id: project(),
        request_id: "view".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn connection_identity_prevents_cross_project_and_slave_access() {
    let (server, _, _, owner) = setup(|| Store::open(":memory:")).await;
    let missing = server
        .get_project_status(Request::new(read()))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::Unauthenticated);
    assert!(rejection(&missing).is_none());
    let mut duplicate = request("owner", read());
    duplicate
        .metadata_mut()
        .append("authorization", "Bearer test-member".parse().unwrap());
    assert_eq!(
        server
            .get_project_status(duplicate)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    for project in ["library", "absent"] {
        let mut call = read();
        call.project_id = project.into();
        let status = server
            .get_project_status(request("member", call))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied);
        assert!(rejection(&status).is_none());
    }
    assert_eq!(
        server
            .get_project_status(request("worker", read()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        server
            .get_project_status(request(
                "member",
                GetProjectStatusRequest {
                    request_id: String::new(),
                    ..read()
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    owner.shutdown().await.unwrap();
    let unavailable = server
        .get_project_status(request("owner", read()))
        .await
        .unwrap_err();
    assert_eq!(unavailable.code(), Code::Unavailable);
    assert!(rejection(&unavailable).is_none());
    assert!(!unavailable.message().contains("writer"));
}

#[tokio::test]
async fn live_status_authentication_and_replay_metadata_cross_http2() {
    let (server, authority, _, thread) = setup(|| Store::open(":memory:")).await;
    let mut live = Running::start(server).await;
    let client = &mut live.client;
    assert_eq!(
        client.get_project_status(read()).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    let create = |key: &str, payload: &[u8]| AddTaskRequest {
        project_id: project(),
        request_id: key.into(),
        payload: Some(payload.to_vec()),
        ..Default::default()
    };
    for (payload, code, reason) in [
        (&b"{"[..], Code::InvalidArgument, "INVALID_PAYLOAD"),
        (&b"true"[..], Code::AlreadyExists, "REQUEST_CONFLICT"),
    ] {
        let error = client
            .add_task(request("owner", create("bad", payload)))
            .await
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(rejection(&error).unwrap().code, reason);
    }
    let missing = client
        .delete_task(request(
            "owner",
            DeleteTaskRequest {
                project_id: project(),
                request_id: "missing".into(),
                task_id: "unknown".into(),
                expected_node_version: None,
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
    assert_eq!(rejection(&missing).unwrap().code, "MISSING_TASK");
    let body = create("task", b"null");
    let saved = client
        .add_task(request("owner", body.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved.status(), TaskState::Pending);
    let first = client
        .get_project_status(request("member", read()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.tasks.len(), 1);
    assert_eq!(first.tasks[0].task_id, saved.task_id);
    assert!(!first.project_complete);
    let stale = DeleteTaskRequest {
        project_id: project(),
        request_id: "stale".into(),
        task_id: saved.task_id.clone(),
        expected_node_version: Some(first.tasks[0].node_version - 1),
    };
    assert_eq!(
        client
            .delete_task(request("member", stale.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let refused = client
        .delete_task(request("owner", stale))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(rejection(&refused).unwrap().code, "STALE_NODE");
    let task = claim(client, "worker", "take").await;
    let mut result = delivery(&task, "done", Outcome::Success);
    result.snapshot_id = Some(task.snapshot_id);
    result.outputs = Some(b"true".to_vec());
    client
        .deliver_task(request("worker", result))
        .await
        .unwrap();
    let replay = client
        .add_task(request("owner", body.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, saved);
    let fresh = client
        .get_project_status(request("member", read()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fresh.graph_version, first.graph_version);
    assert_eq!(fresh.tasks.len(), 1);
    assert_eq!(fresh.tasks[0].status(), TaskState::Done);
    assert!(fresh.project_complete);
    authority.replace(br#"{"principals":[]}"#).unwrap();
    assert_eq!(
        client
            .add_task(request("owner", body))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn status_preserves_split_history_waiting_inputs_and_visible_blockers() {
    use common::{add, claim, slave};
    use store::{NewTask, Outcome, ProposedTask};
    let (server, _, writer, owner) = setup(|| Store::open(":memory:")).await;
    let (parent, child, waiter) = writer
        .call(|s| {
            let task = |id: &str| ProposedTask {
                id: id.into(),
                name: None,
                task: NewTask {
                    payload: b"null".to_vec(),
                    depends_on: vec![],
                    scope: vec![],
                },
                options: Default::default(),
            };
            add(s, "parent", b"null", &[]);
            let original = claim(s, "worker", "first");
            let parent = original.binding.task_id.clone();
            let waiter = add(s, "next", b"true", &[&parent]);
            let receipt = s.deliver_task(
                slave("worker", "split"),
                &original.binding,
                &Outcome::Split {
                    tasks: vec![task("child")],
                },
            )?;
            let child = receipt.replacements["child"].clone();
            let split = claim(s, "worker", "second");
            s.deliver_task(
                slave("worker", "help"),
                &split.binding,
                &Outcome::Failure {
                    reason: "private reason".into(),
                    help_request: Some("private question".into()),
                },
            )?;
            Ok((parent, child, waiter))
        })
        .await
        .unwrap();
    let status = server
        .get_project_status(request("member", read()))
        .await
        .unwrap()
        .into_inner();
    assert!(!status.project_complete);
    let task = |key: &str| status.tasks.iter().find(|t| t.task_id == key).unwrap();
    assert_eq!(task(&parent).status(), TaskState::Replaced);
    assert_eq!(task(&parent).replacements["child"], child);
    assert_eq!(task(&waiter).unfinished, [child.as_str()]);
    assert!(task(&child).needs_answer);
    assert_eq!(
        status.pending_decisions,
        [Decision {
            kind: Some(decision::Kind::Task(TaskDecision {
                task_id: child,
                needs_answer: true,
            })),
        }]
    );
    assert!(!format!("{status:?}").contains("private "));
    owner.shutdown().await.unwrap();
}

#[test]
fn large_deletion_refusals_fit_the_body_and_keep_the_status_trailers_bounded() {
    use swarmit::access::AccessError;
    let ids: Vec<_> = (0..10000).map(|i| format!("task-{i}")).collect();
    let reason = || store::Rejection::HasDependents(ids.clone());
    let body = Rejection::from(reason());
    assert_eq!(body.related_task_ids, ids);
    let status = Status::from(AccessError::Rejected(reason()));
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(rejection(&status).unwrap().code, "HAS_DEPENDENTS");
    let response = status.into_http::<()>();
    let total: usize = response
        .headers()
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len())
        .sum();
    assert!(total < 1024);
}

async fn claim(client: &mut Client, who: &str, key: &str) -> Assignment {
    let body = ClaimTaskRequest {
        project_id: project(),
        request_id: key.into(),
        ..Default::default()
    };
    let reply = client
        .claim_task(request(who, body))
        .await
        .unwrap()
        .into_inner();
    let Some(Poll::Assigned(a)) = reply.result else {
        panic!("expected assignment")
    };
    *a
}

async fn add(client: &mut Client, key: &str, data: Vec<u8>, depends_on: Vec<String>) -> String {
    let body = AddTaskRequest {
        name: None,
        project_id: project(),
        request_id: key.into(),
        payload: Some(data),
        depends_on,
        scope: vec![],
        ..Default::default()
    };
    client
        .add_task(request("owner", body))
        .await
        .unwrap()
        .into_inner()
        .task_id
}

async fn delete(client: &mut Client, key: &str, task: &str, version: Option<u64>) {
    let body = DeleteTaskRequest {
        project_id: project(),
        request_id: key.into(),
        task_id: task.into(),
        expected_node_version: version,
    };
    let deleted = client
        .delete_task(request("owner", body))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.task_id, task);
    assert_eq!(deleted.status(), TaskState::Deleted);
    assert!(deleted.refusal.is_none());
}

fn delivery(a: &Assignment, key: &str, kind: Outcome) -> DeliverTaskRequest {
    DeliverTaskRequest {
        project_id: project(),
        request_id: key.into(),
        task_id: a.task_id.clone(),
        lease_id: a.lease_id.clone(),
        outcome: kind.into(),
        ..Default::default()
    }
}

fn wait_request(key: &str) -> WaitForTaskRequest {
    WaitForTaskRequest {
        project_id: project(),
        request_id: key.into(),
        ..Default::default()
    }
}

async fn wait(client: &mut Client, who: &str, key: &str) -> Streaming<WaitForTaskResponse> {
    timeout(
        Duration::from_secs(5),
        client.wait_for_task(request(who, wait_request(key))),
    )
    .await
    .expect("wait stream headers")
    .unwrap()
    .into_inner()
}

async fn event(stream: &mut Streaming<WaitForTaskResponse>) -> Event {
    timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("dispatch or a change in project state")
        .unwrap()
        .expect("wait stream ended early")
        .result
        .unwrap()
}

#[tokio::test]
async fn a_dispatch_reserves_one_lease_and_expiry_wakes_the_other_waiter_without_a_poll() {
    let clock = common::Clock::default();
    let time = clock.clone();
    let (server, _, _, thread) = setup(move || Ok(time.open(":memory:"))).await;
    let mut live = Running::start(server).await;
    let client = &mut live.client;
    let mut first = wait(client, "worker", "pick").await;
    let mut second = wait(client, "next", "pick").await;
    assert!(matches!(event(&mut first).await, Event::Complete(_)));
    assert!(matches!(event(&mut second).await, Event::Complete(_)));
    let id = add(client, "new", b"42".to_vec(), vec![]).await;
    let (holder, other, dispatch, waiting) =
        match tokio::join!(event(&mut first), event(&mut second)) {
            (Event::Assigned(d), Event::Wait(_)) => ("worker", "next", d, &mut second),
            (Event::Wait(_), Event::Assigned(d)) => ("next", "worker", d, &mut first),
            events => panic!("expected exactly one dispatch and one wait, got {events:?}"),
        };
    assert_eq!(dispatch.task_id, id);
    // The assignment must already be bound before the holder fetches its payload.
    let competing = client
        .claim_task(request(
            other,
            ClaimTaskRequest {
                project_id: project(),
                request_id: "competing".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(competing.result, Some(Poll::Wait(_))));
    let task = claim(client, holder, "pick").await;
    assert_eq!(task.task_id, id);
    assert_eq!(task.lease_id, dispatch.lease_id);
    assert_eq!(task.payload, b"42");

    // Neither the competing claim nor the replay should repeat the WAIT event.
    // Let the first expiry timer fire while the injected clock is still frozen.
    assert!(
        timeout(Duration::from_millis(150), waiting.message())
            .await
            .is_err()
    );
    // Advance only the injected clock. No status read or claim drives expiry.
    clock.set(task.expires_at);
    let Event::Assigned(replacement) = event(waiting).await else {
        panic!("expected the expired task to be dispatched to the waiting Slave");
    };
    assert_eq!(replacement.task_id, id);
    assert_ne!(replacement.lease_id, task.lease_id);
    let retry = claim(client, other, "pick").await;
    assert_eq!(retry.task_id, id);
    assert_eq!(retry.lease_id, replacement.lease_id);
    // Even with an empty queue, a lost dispatch must resolve its original
    // receipt instead of silently parking the Slave on an expired ID.
    let mut stale = wait(client, holder, "pick").await;
    let lost = timeout(Duration::from_secs(5), stale.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(rejection(&lost).unwrap().code, "LEASE_LOST");
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_preparation_ends_the_wait_and_a_fresh_id_gets_the_next_task() {
    let (server, _, _, thread) = setup(|| Store::open(":memory:")).await;
    let limit = swarmit::service::ResponseLimit::new(1024).unwrap();
    let mut live = Running::start(server.with_response_limit(limit)).await;
    let client = &mut live.client;
    let payload = format!(r#""{}""#, "x".repeat(2048)).into_bytes();
    add(client, "large", payload, vec![]).await;
    let small = add(client, "small", b"null".to_vec(), vec![]).await;
    let mut first = wait(client, "worker", "first").await;
    assert!(matches!(event(&mut first).await, Event::Wait(_)));
    assert!(
        timeout(Duration::from_secs(5), first.message())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    let mut next = wait(client, "worker", "next").await;
    let Event::Assigned(dispatch) = event(&mut next).await else {
        panic!("expected the independent task")
    };
    assert_eq!(dispatch.task_id, small);
    assert_eq!(
        claim(client, "worker", "next").await.lease_id,
        dispatch.lease_id
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocked_replies_fit_even_when_a_single_reason_is_too_large_and_waiters_stay_live() {
    use swarmit::service::ResponseLimit;
    let (server, _, writer, thread) = setup(|| Store::open(":memory:")).await;
    let mut live =
        Running::start(server.with_response_limit(ResponseLimit::new(1024).unwrap())).await;
    let client = &mut live.client;
    let mut ids = vec![];
    for (key, size) in [("first", 520), ("second", 520), ("large", 2048)] {
        ids.push(add(client, key, b"null".to_vec(), vec![]).await);
        let task = claim(client, "worker", key).await;
        let mut failure = delivery(&task, key, Outcome::Failure);
        failure.reason = Some("x".repeat(size));
        failure.help_request = Some("Review?".into());
        client
            .deliver_task(request("worker", failure))
            .await
            .unwrap();
    }
    let mut stream = wait(client, "next", "idle").await;
    let Event::Blocked(first) = event(&mut stream).await else {
        panic!()
    };
    assert!(first.truncated);
    assert_eq!(first.blockers.len(), 1);
    assert_eq!(first.blockers[0].task_id, ids[0]);
    assert_eq!(first.blockers[0].reason.len(), 520);
    let poll = ClaimTaskRequest {
        project_id: project(),
        request_id: "poll".into(),
        ..Default::default()
    };
    let Some(Poll::Blocked(snapshot)) = client
        .claim_task(request("worker", poll.clone()))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    assert!(snapshot.truncated && snapshot.retry_after_ms > 0);
    assert_eq!(snapshot.blockers, first.blockers);
    delete(client, "one", &ids[0], Some(3)).await;
    let Event::Blocked(second) = event(&mut stream).await else {
        panic!()
    };
    assert_eq!(second.blockers[0].task_id, ids[1]);
    delete(client, "two", &ids[1], Some(3)).await;
    let Event::Blocked(large) = event(&mut stream).await else {
        panic!()
    };
    assert!(large.truncated && large.blockers.is_empty());
    let failures = writer
        .call(|s| s.list_failed_tasks(common::admin("details")))
        .await
        .unwrap();
    assert_eq!(failures[0].failure.reason.len(), 2048);
    assert_eq!(
        client
            .claim_task(request("worker", poll))
            .await
            .unwrap()
            .into_inner()
            .result,
        Some(Poll::Blocked(snapshot))
    );
    let fresh = add(client, "fresh", b"true".to_vec(), vec![]).await;
    let Event::Assigned(dispatch) = event(&mut stream).await else {
        panic!()
    };
    assert_eq!(dispatch.task_id, fresh);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_idle_stream_reports_a_blocker_and_receives_new_work_after_deletion() {
    let (server, _, _, thread) = setup(|| Store::open(":memory:")).await;
    let mut live = Running::start(server).await;
    let client = &mut live.client;
    let id = add(client, "new", b"null".to_vec(), vec![]).await;
    let task = claim(client, "worker", "take").await;
    let mut stream = wait(client, "next", "waiting").await;
    assert!(matches!(event(&mut stream).await, Event::Wait(_)));
    let mut help = delivery(&task, "help", Outcome::Failure);
    help.reason = Some("need consent".into());
    help.help_request = Some("Which quotes?".into());
    client.deliver_task(request("worker", help)).await.unwrap();
    let Event::Blocked(blocked) = event(&mut stream).await else {
        panic!("expected the help request to block the project");
    };
    assert_eq!(
        blocked.blockers,
        [Blocker {
            task_id: id.clone(),
            reason: "need consent".into()
        }]
    );
    let status = client
        .get_project_status(request("owner", read()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.tasks[0].status(), TaskState::Failed);
    delete(client, "delete", &id, Some(status.tasks[0].node_version)).await;
    assert!(matches!(event(&mut stream).await, Event::Complete(_)));
    let replacement = add(client, "replace", br#""only r1""#.to_vec(), vec![]).await;
    assert_ne!(replacement, id);
    let Event::Assigned(dispatch) = event(&mut stream).await else {
        panic!("expected the replacement task");
    };
    assert_eq!(dispatch.task_id, replacement);
    let assignment = claim(client, "next", "waiting").await;
    assert_eq!(assignment.lease_id, dispatch.lease_id);
    assert_eq!(assignment.payload, br#""only r1""#);
    assert!(assignment.last_failure.is_none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn idle_waits_end_on_revocation_and_master_shutdown() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path().to_owned();
    let clock = common::Clock::default();
    let time = clock.clone();
    let (server, authority, _, thread) = setup(move || Ok(time.open(path))).await;
    clock.set(50);
    let mut live = Running::start(server).await;
    let client = &mut live.client;
    for caller in ["member", "owner"] {
        assert_eq!(
            client
                .wait_for_task(request(caller, wait_request("denied")))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let mut idle = wait(client, "worker", "idle").await;
    assert!(matches!(event(&mut idle).await, Event::Complete(_)));
    authority.replace(br#"{"principals":[]}"#).unwrap();
    let revoked = timeout(Duration::from_secs(5), idle.message())
        .await
        .expect("idle stream remained open after revocation")
        .unwrap_err();
    assert_eq!(revoked.code(), Code::Unauthenticated);

    authority.replace(&config("admin")).unwrap();
    let mut active = wait(client, "next", "shutdown").await;
    assert!(matches!(event(&mut active).await, Event::Complete(_)));
    live.stop.cancel();
    match timeout(Duration::from_secs(5), active.message())
        .await
        .expect("idle stream prevented shutdown")
    {
        Ok(None) => (),
        Err(status) if matches!(status.code(), Code::Unavailable | Code::Cancelled) => (),
        other => panic!("unexpected shutdown response {other:?}"),
    }
    live.close().await;
    thread.shutdown().await.unwrap();
    // Waiting, reconnecting and cancelling must leave both the durable
    // clock and the receipt log untouched, even as wall time advances.
    let db = rusqlite::Connection::open(file.path()).unwrap();
    let persisted: (i64, u64) = db
        .query_row(
            "SELECT observed_at, (SELECT count(*) FROM receipts) FROM master_clock",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(persisted, (0, 0));
}

#[tokio::test]
async fn a_failed_task_and_its_waiting_successor_can_be_rebuilt_over_the_same_service() {
    let (server, _, _, thread) = setup(|| Store::open(":memory:")).await;
    let mut live = Running::start(server).await;
    let client = &mut live.client;
    let root = add(client, "root", b"null".to_vec(), vec![]).await;
    let end = add(client, "child", b"true".to_vec(), vec![root.clone()]).await;
    let del = DeleteTaskRequest {
        project_id: project(),
        request_id: "delete".into(),
        task_id: root.clone(),
        expected_node_version: None,
    };
    let refusal = client
        .delete_task(request("owner", del))
        .await
        .unwrap()
        .into_inner()
        .refusal
        .unwrap();
    assert_eq!(refusal.code, "HAS_DEPENDENTS");
    assert_eq!(refusal.related_task_ids, [end.as_str()]);
    let a = claim(client, "worker", "first").await;
    assert_eq!(a.task_id, root);
    let renewal = RenewLeaseRequest {
        project_id: project(),
        request_id: "renew".into(),
        task_id: root.clone(),
        lease_id: a.lease_id.clone(),
        ..Default::default()
    };
    let beat = client
        .renew_lease(request("worker", renewal))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(beat.lease_id, a.lease_id);
    assert!(beat.expires_at >= a.expires_at);
    let mut failure = delivery(&a, "fail", Outcome::Failure);
    failure.reason = Some("need a decision".into());
    failure.help_request = Some("Which quotes?".into());
    let receipt = client
        .deliver_task(request("worker", failure.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.status(), TaskState::Failed);
    let list = ListFailedTasksRequest {
        project_id: project(),
        request_id: "failures".into(),
    };
    let failed = client
        .list_failed_tasks(request("owner", list))
        .await
        .unwrap()
        .into_inner()
        .tasks;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].task_id, root);
    assert_eq!(failed[0].successors, [end.as_str()]);
    assert_eq!(
        failed[0].failure.as_ref().unwrap().help_request,
        failure.help_request
    );
    delete(client, "remove-child", &end, None).await;
    delete(client, "remove-root", &root, Some(failed[0].node_version)).await;
    let replacement = add(client, "new-root", br#""only r1""#.to_vec(), vec![]).await;
    assert_ne!(replacement, root);
    let child = add(
        client,
        "new-child",
        b"true".to_vec(),
        vec![replacement.clone()],
    )
    .await;
    assert_ne!(child, end);
    let next = claim(client, "next", "next").await;
    assert_eq!(next.task_id, replacement);
    assert_eq!(next.payload, br#""only r1""#);
    assert!(next.last_failure.is_none());
    assert_eq!(
        client
            .deliver_task(request("worker", failure))
            .await
            .unwrap()
            .into_inner(),
        receipt
    );
    let mut done = delivery(&next, "done", Outcome::Success);
    done.outputs = Some(b"42".to_vec());
    client.deliver_task(request("next", done)).await.unwrap();
    let dependent = claim(client, "worker", "child").await;
    assert_eq!(dependent.task_id, child);
    assert_eq!(dependent.inputs.len(), 1);
    assert_eq!(dependent.inputs[&replacement], b"42");
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn streamed_bytes_and_large_inline_values_reach_a_different_slave() {
    use upload_attachment_request::Part;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("files");
    let (server, _, _, thread) = setup(move || {
        let mut s = Store::open(":memory:")?;
        s.enable_attachments(path, 8 * 1024 * 1024)?;
        Ok(s)
    })
    .await;
    let mut live = Running::start(server.clone()).await;
    let client = &mut live.client;
    // Exercise the built-in client above tonic's default receive limit.
    let payload = format!(r#""{}""#, "x".repeat(4 * 1024 * 1024)).into_bytes();
    let root = add(client, "root", payload.clone(), vec![]).await;
    let child = add(client, "child", b"null".to_vec(), vec![root.clone()]).await;
    let a = claim(client, "worker", "first").await;
    assert_eq!(a.payload, payload);
    assert_eq!(
        assigned(&server, "worker", "first").await.lease_id,
        a.lease_id
    );
    let data: Vec<u8> = (0..1_500_001).map(|i| (i % 251) as u8).collect();
    let h = stream::header(&a, "report", &data);
    let frames = |size| {
        let mut messages = vec![UploadAttachmentRequest {
            part: Some(Part::Header(h.clone())),
        }];
        messages.extend(data.chunks(size).map(|chunk| UploadAttachmentRequest {
            part: Some(Part::Chunk(chunk.to_vec())),
        }));
        request("worker", tokio_stream::iter(messages))
    };
    let file = client
        .upload_attachment(frames(65536))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        client
            .upload_attachment(frames(12345))
            .await
            .unwrap()
            .into_inner(),
        file
    );
    let mut result = delivery(&a, "publish", Outcome::Success);
    result.outputs = Some(b" true ".to_vec());
    result.attachment_ids.push(file.attachment_id.clone());
    assert_eq!(
        client
            .deliver_task(request("worker", result))
            .await
            .unwrap()
            .into_inner()
            .status(),
        TaskState::Done
    );
    let mut consumer = swarmit::service::grpc_client(
        tonic::transport::Channel::from_shared(live.raw_endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );
    let b = claim(&mut consumer, "next", "take").await;
    assert_eq!(b.task_id, child);
    assert_eq!(b.inputs[&root], b" true ");
    assert_eq!(b.input_attachments[&root].attachments[0], file);
    let download = DownloadAttachmentRequest {
        task_id: b.task_id,
        lease_id: b.lease_id,
        attachment_id: file.attachment_id,
        project_id: project(),
        request_id: "read".into(),
    };
    let mut partial = consumer
        .download_attachment(request("next", download.clone()))
        .await
        .unwrap()
        .into_inner();
    let first = partial.message().await.unwrap().unwrap().data;
    assert_eq!(first, data[..first.len()]);
    drop(partial);
    let mut stream = consumer
        .download_attachment(request("next", download))
        .await
        .unwrap()
        .into_inner();
    let mut saved = Vec::new();
    while let Some(chunk) = stream.message().await.unwrap() {
        saved.extend(chunk.data);
    }
    assert_eq!(saved, data);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_cancelled_http2_upload_can_restart_under_the_same_request_id() {
    use tokio_stream::wrappers::ReceiverStream;
    use upload_attachment_request::Part;
    let f = stream::fixture().await;
    let mut live = Running::start(f.server.clone()).await;
    let h = stream::header(&f.a, "begin", b"abc");
    let header = UploadAttachmentRequest {
        part: Some(Part::Header(h)),
    };
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tx.send(header.clone()).await.unwrap();
    tx.send(UploadAttachmentRequest {
        part: Some(Part::Chunk(vec![b'a'])),
    })
    .await
    .unwrap();
    let mut client = live.client.clone();
    let pending = tokio::spawn(async move {
        client
            .upload_attachment(request("worker", ReceiverStream::new(rx)))
            .await
    });
    f.blobs(1).await;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    drop(tx);
    f.blobs(0).await;
    let stream = tokio_stream::iter([
        header,
        UploadAttachmentRequest {
            part: Some(Part::Chunk(b"abc".to_vec())),
        },
    ]);
    let file = live
        .client
        .upload_attachment(request("worker", stream))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(file.size_bytes, 3);
    live.close().await;
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn graceful_shutdown_closes_the_listener_and_drains_an_in_flight_stream() {
    drain_upload(false).await;
}

#[tokio::test]
async fn ssh_shutdown_keeps_an_admitted_upload_alive_until_its_receipt() {
    drain_upload(true).await;
}

async fn drain_upload(ssh: bool) {
    use std::time::Duration;
    use tokio_stream::wrappers::ReceiverStream;
    use upload_attachment_request::Part;
    let f = stream::fixture().await;
    let live = Running::start(f.server.clone()).await;
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let (mut client, address) = if ssh {
        (
            swarmit::service::grpc_client(live.channel("worker").await),
            live.endpoint.strip_prefix("ssh://").unwrap(),
        )
    } else {
        (
            live.client.clone(),
            live.raw_endpoint.strip_prefix("http://").unwrap(),
        )
    };
    let pending = tokio::spawn(async move {
        client
            .upload_attachment(request("worker", ReceiverStream::new(rx)))
            .await
    });
    for part in [
        Part::Header(stream::header(&f.a, "drain", b"abc")),
        Part::Chunk(b"a".to_vec()),
    ] {
        tx.send(UploadAttachmentRequest { part: Some(part) })
            .await
            .unwrap();
    }
    f.blobs(1).await;
    live.stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::net::TcpStream::connect(address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    tx.send(UploadAttachmentRequest {
        part: Some(Part::Chunk(b"bc".to_vec())),
    })
    .await
    .unwrap();
    drop(tx);
    let reply = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(reply.size_bytes, 3);
    live.close().await;
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_narrow_receiver_cannot_reserve_or_fail_the_queue_head() {
    use swarmit::service::ResponseLimit;
    let f = stream::fixture().await;
    let mut h = stream::header(&f.a, "chart", b"abc");
    h.name = "a".repeat(2048);
    let file = stream::upload(&f.server, "worker", &h, &[b"abc"])
        .await
        .unwrap();
    let tiny = ResponseLimit::new(1024).unwrap();
    let mut live = Running::start(f.server.clone()).await;
    let channel = tonic::transport::Channel::from_shared(live.raw_endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut raw = master_service_client::MasterServiceClient::new(channel.clone());
    let mut narrow = swarmit::service::grpc_client_with_limit(channel, tiny);
    // Incompatible receivers are detected before any work is available.
    // Repeat the check after a head appears and verify the key is reusable.
    let body = ClaimTaskRequest {
        project_id: project(),
        request_id: "join".into(),
        ..Default::default()
    };
    let unconfigured = raw
        .claim_task(request("next", body.clone()))
        .await
        .unwrap_err();
    assert_eq!(unconfigured.code(), Code::ResourceExhausted);
    let waiting = narrow
        .wait_for_task(request("next", wait_request("join")))
        .await
        .unwrap_err();
    assert_eq!(waiting.code(), Code::ResourceExhausted);
    f.publish(&[&file]).await;
    let err = narrow.claim_task(request("next", body)).await.unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(err.message().contains("268435456"));
    assert!(rejection(&err).is_none());
    let a = claim(&mut live.client, "worker", "join").await;
    assert_eq!(a.input_attachments[&f.a.task_id].attachments, [file]);
    let next = live
        .client
        .claim_task(request(
            "next",
            ClaimTaskRequest {
                project_id: project(),
                request_id: "join".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(next.result, Some(Poll::Wait(_))));
    live.close().await;
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn master_limit_lists_one_failure_and_unblocks_independent_work_across_restart() {
    use swarmit::service::ResponseLimit;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = path.clone();
    let (server, _, _, thread) = setup(move || Store::open(db)).await;
    let mut small =
        Running::start(server.with_response_limit(ResponseLimit::new(1024).unwrap())).await;
    let client = &mut small.client;
    let root = add(client, "first", b"true".to_vec(), vec![]).await;
    let large = add(client, "large", b"null".to_vec(), vec![root.clone()]).await;
    let waiting = add(client, "waiting", b"true".to_vec(), vec![large.clone()]).await;
    let other = add(client, "other", b"false".to_vec(), vec![]).await;
    let first = claim(client, "worker", "one").await;
    let mut done = delivery(&first, "publish", Outcome::Success);
    let data = format!(r#""{}""#, "y".repeat(2048)).into_bytes();
    done.outputs = Some(data.clone());
    client.deliver_task(request("worker", done)).await.unwrap();
    let poll = |key: &str| {
        request(
            "next",
            ClaimTaskRequest {
                project_id: project(),
                request_id: key.into(),
                ..Default::default()
            },
        )
    };
    let deferred = client.claim_task(poll("two")).await.unwrap().into_inner();
    assert!(matches!(deferred.result, Some(Poll::Wait(_))));
    let independent = claim(client, "next", "three").await;
    assert_eq!(independent.task_id, other);
    let mut done = delivery(&independent, "publish", Outcome::Success);
    done.outputs = Some(b"true".to_vec());
    client.deliver_task(request("next", done)).await.unwrap();
    let Some(Poll::Blocked(block)) = client
        .claim_task(poll("four"))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    assert_eq!(block.blockers.len(), 1);
    assert_eq!(block.blockers[0].task_id, large);
    assert!(block.blockers[0].reason.contains("1024"));
    small.close().await;
    thread.shutdown().await.unwrap();

    let (server, _, _, thread) = setup(move || Store::open(path)).await;
    let mut live = Running::start(server).await;
    let client = &mut live.client;
    assert_eq!(
        client.claim_task(poll("two")).await.unwrap().into_inner(),
        deferred
    );
    let list = ListFailedTasksRequest {
        project_id: project(),
        request_id: "list".into(),
    };
    let failed = client
        .list_failed_tasks(request("owner", list))
        .await
        .unwrap()
        .into_inner()
        .tasks;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].task_id, large);
    assert_eq!(failed[0].successors, [waiting.as_str()]);
    assert_eq!(failed[0].attempts_used, 1);
    assert!(failed[0].failure.as_ref().unwrap().help_request.is_some());
    let fresh = client
        .claim_task(poll("after-restart"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fresh.result, Some(Poll::Blocked(block)));
    delete(client, "retire-waiting", &waiting, None).await;
    delete(client, "retire-large", &large, Some(failed[0].node_version)).await;
    let revised = add(client, "revised", b"null".to_vec(), vec![root.clone()]).await;
    assert_ne!(revised, large);
    let again = claim(client, "next", "five").await;
    assert_eq!(again.task_id, revised);
    assert_eq!(again.inputs[&root], data);
    assert!(again.last_failure.is_none());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn downloads_fit_the_smaller_limit_including_the_protobuf_envelope() {
    use prost::Message;
    use swarmit::service::ResponseLimit;
    let f = stream::fixture().await;
    let data: Vec<_> = (0..4097).map(|i| (i % 251) as u8).collect();
    let h = stream::header(&f.a, "chart", &data);
    let file = stream::upload(&f.server, "worker", &h, &[&data])
        .await
        .unwrap();
    f.publish(&[&file]).await;
    let small = ResponseLimit::new(1024).unwrap();
    let normal = swarmit::service::DEFAULT_RESPONSE_BYTES;
    for (master, receiver) in [(small, normal), (normal, small)] {
        let mut live = Running::start(f.server.clone().with_response_limit(master)).await;
        let channel = tonic::transport::Channel::from_shared(live.raw_endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = swarmit::service::grpc_client_with_limit(channel, receiver);
        let consumer = claim(&mut live.client, "next", "small").await;
        let body = DownloadAttachmentRequest {
            project_id: project(),
            request_id: "read".into(),
            task_id: consumer.task_id,
            lease_id: consumer.lease_id,
            attachment_id: file.attachment_id.clone(),
        };
        let mut download = client
            .download_attachment(request("next", body))
            .await
            .unwrap()
            .into_inner();
        let mut received = Vec::new();
        while let Some(chunk) = download.message().await.unwrap() {
            assert!(chunk.encoded_len() <= 1024);
            received.extend(chunk.data);
        }
        assert_eq!(received, data);
        live.close().await;
    }
    f.thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_limits_never_precede_authorization_or_expose_capacity() {
    use swarmit::service::ResponseLimit;
    assert!(ResponseLimit::new(1023).is_none());
    let (server, _, _, thread) = setup(|| Store::open(":memory:")).await;
    let live = Running::start(server).await;
    let channel = tonic::transport::Channel::from_shared(live.raw_endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut raw = master_service_client::MasterServiceClient::new(channel);
    for capacity in ["invalid", "1024", "512"] {
        let mut poll = tonic::Request::new(ClaimTaskRequest {
            project_id: project(),
            request_id: "claim".into(),
            ..Default::default()
        });
        let mut download = tonic::Request::new(DownloadAttachmentRequest {
            project_id: project(),
            request_id: "file".into(),
            ..Default::default()
        });
        for meta in [poll.metadata_mut(), download.metadata_mut()] {
            meta.insert("swarmit-response-bytes", capacity.parse().unwrap());
        }
        assert_eq!(
            raw.claim_task(poll).await.unwrap_err().code(),
            Code::Unauthenticated
        );
        assert_eq!(
            raw.download_attachment(download).await.unwrap_err().code(),
            Code::Unauthenticated
        );
    }
    live.close().await;
    thread.shutdown().await.unwrap();
}

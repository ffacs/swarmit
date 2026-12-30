mod common;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use axum::{
    body::{Body, Bytes},
    http::header,
};
use common::*;
use serde_json::{Value, json};
use swarmit::{
    access::Gateway,
    service::ResponseLimit,
    store::{Outcome, Store},
};
use web::*;

#[tokio::test]
async fn polls_share_the_live_writer_without_ever_consuming_an_assignment() {
    let clock = Clock::default();
    let (_, auth, writer, thread) = support::setup(move || Ok(clock.open(":memory:"))).await;
    let app = api(&auth, &writer);
    let task = writer
        .call(|s| Ok(add(s, "work", b"null", &[])))
        .await
        .unwrap();
    let first = status(&app, "member").await;
    assert_eq!(first["role"], "member");
    assert_eq!(first["caller_id"], "member");
    let view = &first["result"];
    assert_eq!(view["project_id"], "survey");
    assert_eq!(view["observed_at"], "0");
    assert_eq!(view["tasks"][0]["task_id"], task);
    assert_eq!(view["tasks"][0]["status"], "PENDING");
    assert!(view.get("requirements").is_none());
    assert_eq!(view["project_complete"], false);
    let live = writer
        .call(|s| Ok(claim(s, "worker", "take")))
        .await
        .unwrap();
    assert_eq!(live.binding.task_id, task);
    assert_eq!(
        status(&app, "member").await["result"]["tasks"][0]["status"],
        "RUNNING"
    );
    writer
        .call(move |s| Ok(success(s, "worker", "done", &live, b"null")))
        .await
        .unwrap();
    let latest = status(&app, "member").await;
    assert_eq!(latest["result"]["tasks"][0]["status"], "DONE");
    assert_eq!(latest["result"]["graph_version"], view["graph_version"]);
    assert_eq!(latest["result"]["project_complete"], true);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn activity_counts_wait_streams_and_live_leases_without_exposing_execution_details() {
    use swarmit::rpc::{WaitForTaskRequest, wait_for_task_response::Result as Event};
    use tokio_stream::StreamExt;

    let clock = Clock::default();
    let time = clock.clone();
    let (server, auth, writer, thread) = support::setup(move || Ok(time.open(":memory:"))).await;
    let app = api(&auth, &writer);
    let activity = || {
        call(
            &app,
            "member",
            "poll",
            json!({"method":"GetProjectActivity"}),
            200,
        )
    };
    let mut wait = server
        .wait_for_task(support::request(
            "worker",
            WaitForTaskRequest {
                project_id: "survey".into(),
                request_id: "idle".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        wait.next().await.unwrap().unwrap().result,
        Some(Event::Complete(_))
    ));
    assert_eq!(
        activity().await["result"],
        json!({"observed_at":"0","waiting_connections":"1","active_leases":"0"})
    );
    drop(wait);
    assert_eq!(activity().await["result"]["waiting_connections"], "0");
    clock.set(11);
    let task = writer
        .call(|s| {
            let id = add(s, "start", b"42", &[]);
            claim(s, "worker", "claim");
            Ok(id)
        })
        .await
        .unwrap();
    assert_eq!(
        activity().await["result"],
        json!({"observed_at":"11","waiting_connections":"0","active_leases":"1"})
    );
    let history = json!({"method":"GetTaskHistory","task_id":task});
    for who in ["member", "worker"] {
        call(&app, who, "history", history.clone(), 403).await;
    }
    let read = || call(&app, "owner", "history", history.clone(), 200);
    let first = read().await;
    assert_eq!(first["result"]["task_id"], task);
    assert_eq!(
        first["result"]["attempts"][0],
        json!({
            "attempt_no":1,"attempt_limit":3,"holder":"worker","started_at":"11","expires_at":"111",
            "ended_at":null,"outcome":null,"reason":null,"help_request":null,
        })
    );
    clock.set(111);
    assert_eq!(activity().await["result"]["active_leases"], "0");
    clock.set(120);
    let work = writer
        .call(|s| Ok(claim(s, "next", "claim")))
        .await
        .unwrap();
    clock.set(134);
    writer
        .call(move |s| {
            s.deliver_task(
                slave("next", "fail"),
                &work.binding,
                &Outcome::Failure {
                    reason: "no source".into(),
                    help_request: Some("which file?".into()),
                },
            )
        })
        .await
        .unwrap();
    let latest = read().await;
    let attempts = &latest["result"]["attempts"];
    assert_eq!(attempts.as_array().unwrap().len(), 2);
    assert_eq!(attempts[0]["holder"], "next");
    assert_eq!(attempts[0]["started_at"], "120");
    assert_eq!(attempts[0]["ended_at"], "134");
    assert_eq!(attempts[0]["reason"], "no source");
    assert_eq!(attempts[0]["help_request"], "which file?");
    assert_eq!(attempts[1]["outcome"], "EXPIRED");
    assert_eq!(attempts[1]["ended_at"], "111");
    let version = latest["result"]["node_version"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    writer
        .call(move |s| s.delete_task(admin("remove"), &task, Some(version)))
        .await
        .unwrap();
    assert_eq!(read().await["result"]["attempts"], *attempts);
    call(
        &app,
        "owner",
        "history",
        json!({"method":"GetTaskHistory","task_id":"absent"}),
        404,
    )
    .await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn legacy_attempts_keep_their_history_without_an_invented_start_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("before.db");
    let id = {
        let mut s = Clock::default().open(&path);
        let id = add(&mut s, "legacy", b"true", &[]);
        let task = claim(&mut s, "worker", "claim");
        success(&mut s, "worker", "success", &task, b"null");
        id
    };
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE attempt_details")
        .unwrap();
    let (_, auth, writer, thread) = support::setup(move || Store::open(path)).await;
    let app = api(&auth, &writer);
    let history = call(
        &app,
        "owner",
        "legacy",
        json!({"method":"GetTaskHistory","task_id":id}),
        200,
    )
    .await;
    let attempt = &history["result"]["attempts"][0];
    assert!(attempt["started_at"].is_null());
    assert_eq!(attempt["ended_at"], "0");
    assert_eq!(attempt["outcome"], "SUCCESS");
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn removed_requirement_operations_and_filters_are_rejected() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    for who in ["member", "owner"] {
        for op in [
            json!({"method":"SubmitRequirement","goal":"New goal"}),
            json!({"method":"ReviseRequirement","requirement_id":"r","expected_requirement_version":"1","goal":"Edit"}),
            json!({"method":"RetryPlanning","requirement_id":"r","expected_requirement_version":"1","failure_id":"f"}),
            json!({"method":"GetProjectStatus","requirement_id":"r"}),
        ] {
            assert_eq!(
                call(&app, who, "removed", op, 400).await,
                json!({"code":"INVALID_REQUEST"})
            );
        }
    }
    assert_eq!(status(&app, "owner").await["result"]["tasks"], json!([]));
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn reusing_a_status_request_after_demotion_clears_admin_only_information() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    writer
        .call(|s| {
            add(s, "task", b"true", &[]);
            let task = claim(s, "worker", "take");
            s.deliver_task(
                slave("worker", "fail"),
                &task.binding,
                &Outcome::Failure {
                    reason: "admin detail".into(),
                    help_request: Some("private question".into()),
                },
            )
        })
        .await
        .unwrap();
    let app = api(&auth, &writer);
    let admin_view = status(&app, "owner").await;
    assert_eq!(admin_view["role"], "admin");
    let list = json!({"method":"ListFailedTasks"});
    let private = call(&app, "owner", "list", list.clone(), 200).await;
    let failure = &private["result"]["tasks"][0]["failure"];
    assert_eq!(failure["reason"], "admin detail");
    assert_eq!(failure["help_request"], "private question");
    auth.replace(&support::config("member")).unwrap();
    let public = status(&app, "owner").await;
    assert_eq!(public["role"], "member");
    assert_eq!(public["result"]["tasks"][0]["status"], "FAILED");
    assert_eq!(public["result"]["tasks"][0]["needs_answer"], true);
    assert!(!public.to_string().contains("admin detail"));
    assert!(!public.to_string().contains("private question"));
    call(&app, "owner", "list", list, 403).await;
    auth.replace(br#"{"principals":[]}"#).unwrap();
    let denied = call(
        &app,
        "owner",
        "view",
        json!({"method":"GetProjectStatus"}),
        401,
    )
    .await;
    assert_eq!(denied, json!({"code":"UNAUTHENTICATED"}));
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn only_unambiguous_same_origin_authenticated_requests_reach_project_data() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let op = json!({"method":"GetProjectStatus"});
    let read = || request("owner", "poll", op.clone());
    let mut none = read();
    none.extensions_mut()
        .remove::<swarmit::access::Credential>();
    run(&app, none, 401).await;
    let mut duplicate = read();
    duplicate
        .headers_mut()
        .append(header::AUTHORIZATION, "Bearer test-owner".parse().unwrap());
    run(&app, duplicate, 401).await;
    let mut missing_origin = read();
    missing_origin.headers_mut().remove(header::ORIGIN);
    run(&app, missing_origin, 403).await;
    let mut remote = read();
    remote
        .headers_mut()
        .insert(header::HOST, "elsewhere.test:7330".parse().unwrap());
    remote.headers_mut().insert(
        header::ORIGIN,
        "http://elsewhere.test:7330".parse().unwrap(),
    );
    run(&app, remote, 403).await;
    let mut local = read();
    local
        .headers_mut()
        .insert(header::HOST, "LOCALHOST:80".parse().unwrap());
    local
        .headers_mut()
        .insert(header::ORIGIN, "http://localhost".parse().unwrap());
    run(&app, local, 200).await;
    call(&app, "worker", "poll", op.clone(), 403).await;
    let wrong = json!({"project_id":"library","request_id":"poll","operation":op});
    assert_eq!(
        run(&app, raw("owner", wrong.to_string()), 403).await,
        json!({"code":"PERMISSION_DENIED"})
    );
    for (name, value, code) in [
        ("origin", "https://elsewhere.test", 403),
        ("origin", "null", 403),
        ("sec-fetch-site", "cross-site", 403),
        ("content-type", "text/plain", 415),
    ] {
        let mut query = read();
        query.headers_mut().insert(name, value.parse().unwrap());
        run(&app, query, code).await;
    }
    for invalid in [
        r#"{"project_id":"survey","request_id":"x","role":"admin","operation":{"method":"GetProjectStatus"}}"#,
        r#"{"project_id":"survey","request_id":"x","operation":{"method":"GetProjectStatus","caller":"owner"}}"#,
        r#"{"project_id":"survey","project_id":"x","request_id":"x","operation":{"method":"GetProjectStatus"}}"#,
        r#"["survey","x",{"method":"GetProjectStatus"}]"#,
        r#"{"project_id":"survey","request_id":"","operation":{"method":"GetProjectStatus"}}"#,
    ] {
        assert_eq!(
            run(&app, raw("member", invalid), 400).await,
            json!({"code":"INVALID_REQUEST"})
        );
    }
    thread.shutdown().await.unwrap();
    assert_eq!(run(&app, read(), 503).await, json!({"code":"UNAVAILABLE"}));
}

#[tokio::test(start_paused = true)]
async fn body_timeout_and_response_limit_are_explicit_and_do_not_change_state() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );
    let body = Body::from_stream(tokio_stream::pending::<std::io::Result<Bytes>>());
    for (user, code) in [("unknown", 401), ("worker", 403)] {
        let unread = Body::from_stream(tokio_stream::pending::<std::io::Result<Bytes>>());
        run(&app, raw(user, unread), code).await;
    }
    assert_eq!(
        run(&app, raw("member", body), 408).await,
        json!({"code":"REQUEST_TIMEOUT"})
    );
    writer
        .call(|s| {
            for i in 0..10 {
                add(s, &format!("task-{i}"), b"null", &[]);
            }
            Ok(())
        })
        .await
        .unwrap();
    let op = json!({"method":"GetProjectStatus"});
    assert_eq!(
        call(&app, "owner", "same", op, 422).await,
        json!({"code":"RESPONSE_TOO_LARGE"})
    );
    assert_eq!(
        status(&api(&auth, &writer), "owner").await["result"]["tasks"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn only_a_body_over_the_limit_reports_a_size_error() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let broken = Body::from_stream(tokio_stream::once(Err::<Bytes, _>(std::io::Error::other(
        "missing data",
    ))));
    assert_eq!(
        run(&app, raw("member", broken), 400).await,
        json!({"code":"INVALID_REQUEST"})
    );
    let mut read = request("member", "read", json!({"method":"GetProjectStatus"}));
    read.headers_mut().remove("sec-fetch-site");
    read.headers_mut()
        .insert(header::ORIGIN, "https://127.0.0.1:7330".parse().unwrap());
    assert_eq!(run(&app, read, 403).await, json!({"code":"CROSS_ORIGIN"}));
    // Identical chunks share their backing allocation.
    let data = Bytes::from(vec![0; 1024 * 1024]);
    let large = Body::from_stream(tokio_stream::iter(
        (0..65).map(move |_| Ok::<_, std::io::Error>(data.clone())),
    ));
    assert_eq!(
        run(&app, raw("member", large), 413).await,
        json!({"code":"REQUEST_TOO_LARGE"})
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn outstanding_response_bytes_hold_capacity_until_released() {
    use axum::body::to_bytes;
    use tower::ServiceExt;
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let read = || request("owner", "poll", json!({"method":"GetProjectStatus"}));
    let mut held = vec![];
    for _ in 0..8 {
        let response = app.clone().oneshot(read()).await.unwrap();
        assert_eq!(response.status(), 200);
        held.push(to_bytes(response.into_body(), usize::MAX).await.unwrap());
    }
    assert_eq!(run(&app, read(), 503).await, json!({"code":"UNAVAILABLE"}));
    run(&app, raw("unknown", ""), 401).await;
    held.pop();
    run(&app, read(), 200).await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_stops_new_calls_and_aborts_incomplete_bodies_before_the_writer() {
    use std::time::Duration;
    use tokio::{sync::oneshot, time::timeout};
    use tokio_util::sync::CancellationToken;
    use tower::ServiceExt;

    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let stop = CancellationToken::new();
    let app = swarmit::web::router_with_shutdown(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(4096).unwrap(),
        stop.clone(),
    );
    let (arrived, waiting) = oneshot::channel();
    let slow = Body::from_stream(futures_util::stream::once(async move {
        arrived.send(()).unwrap();
        std::future::pending::<std::io::Result<Bytes>>().await
    }));
    let held = tokio::spawn(app.clone().oneshot(raw("member", slow)));
    waiting.await.unwrap();
    stop.cancel();
    let reply = timeout(Duration::from_secs(3), held)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply.status(), 503);
    run(&app, raw("unknown", ""), 503).await;
    let op = json!({"method":"AddTask","depends_on":[],"payload_json":"null"});
    assert_eq!(
        call(&app, "owner", "request", op, 503).await,
        json!({"code":"UNAVAILABLE"})
    );
    let view = status(&api(&auth, &writer), "owner").await;
    assert_eq!(view["result"]["tasks"], json!([]));
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn reassigning_a_key_cannot_replay_a_browser_action_as_another_caller() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let who = status(&app, "owner").await["caller_id"].clone();
    let request = |op: serde_json::Value| {
        raw(
            "owner",
            json!({
                "project_id":"survey","request_id":"new","expected_caller_id":who,"operation":op
            })
            .to_string(),
        )
    };
    let op = json!({"method":"AddTask","depends_on":[],"payload_json":"null"});
    let saved = run(&app, request(op.clone()), 200).await;
    assert_eq!(saved["result"]["status"], "PENDING");
    let mut acl: serde_json::Value = serde_json::from_slice(&support::config("admin")).unwrap();
    acl["principals"][0]["id"] = json!("replacement");
    auth.replace(&serde_json::to_vec(&acl).unwrap()).unwrap();
    assert_eq!(status(&app, "owner").await["caller_id"], "replacement");
    for action in [
        op.clone(),
        json!({"method":"GetProjectStatus"}),
        json!({"method":"ListFailedTasks"}),
    ] {
        assert_eq!(
            run(&app, request(action), 401).await,
            json!({"code":"UNAUTHENTICATED"})
        );
    }
    let snapshot = status(&app, "owner").await;
    let tasks = &snapshot["result"]["tasks"];
    assert_eq!(tasks.as_array().unwrap().len(), 1);
    assert_eq!(tasks[0]["task_id"], saved["result"]["task_id"]);
    auth.replace(&support::config("admin")).unwrap();
    assert_eq!(run(&app, request(op), 200).await, saved);
    let reload = auth.clone();
    let slow = Body::from_stream(futures_util::stream::once(async move {
        auth.replace(&serde_json::to_vec(&acl).unwrap()).unwrap();
        let body = json!({"project_id":"survey","request_id":"slow",
            "operation":{"method":"AddTask","depends_on":[],"payload_json":"true"}});
        Ok::<_, std::io::Error>(Bytes::from(body.to_string()))
    }));
    run(&app, raw("owner", slow), 401).await;
    let demoted = Body::from_stream(futures_util::stream::once(async move {
        let mut acl: serde_json::Value =
            serde_json::from_slice(&support::config("member")).unwrap();
        acl["principals"][0]["id"] = json!("different");
        reload.replace(&serde_json::to_vec(&acl).unwrap()).unwrap();
        Ok::<_, std::io::Error>(Bytes::from_static(br#"{"project_id":"survey","request_id":"slow","operation":{"method":"ListFailedTasks"}}"#))
    }));
    run(&app, raw("owner", demoted), 401).await;
    assert_eq!(&status(&app, "owner").await["result"]["tasks"], tasks);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn version_checks_never_round_or_coerce_the_reviewed_number() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let id = writer
        .call(|s| Ok(add(s, "work", b"true", &[])))
        .await
        .unwrap();
    let delete = |version: Value| json!({"method":"DeleteTask","task_id":id,"expected_node_version":version});
    for input in [
        json!(null),
        json!(true),
        json!(1.0),
        json!(1.2),
        json!(-1),
        json!("01"),
        json!(" 1"),
        json!("+1"),
        json!("1e0"),
        json!(1_u64 << 53),
        json!("18446744073709551616"),
    ] {
        call(&app, "owner", "delete", delete(input), 400).await;
    }
    for (i, input) in [
        json!((1_u64 << 53) - 1),
        json!("9007199254740993"),
        json!(u64::MAX.to_string()),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            call(&app, "owner", &format!("large-{i}"), delete(input), 409).await["code"],
            "STALE_NODE"
        );
    }
    call(&app, "owner", "delete", delete(json!("1")), 200).await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn minimum_response_capacity_always_fits_a_committed_receipt() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let mut access: Value = serde_json::from_slice(&support::config("admin")).unwrap();
    let long_id = "\n".repeat(1024) + "user";
    access["principals"][0]["id"] = json!(long_id);
    auth.replace(&serde_json::to_vec(&access).unwrap()).unwrap();
    let app = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );
    let add = json!({"method":"AddTask","depends_on":[],"payload_json":"null"});
    let receipt = call(&app, "owner", "long", add.clone(), 200).await;
    assert_eq!(receipt["role"], "admin");
    assert!(receipt.get("caller_id").is_none());
    assert_eq!(call(&app, "owner", "long", add, 200).await, receipt);
    let id = &receipt["result"]["task_id"];
    let view = status(&api(&auth, &writer), "owner").await;
    assert_eq!(view["caller_id"], long_id);
    let task = &view["result"]["tasks"][0];
    assert_eq!(&task["task_id"], id);
    assert_eq!(task["node_version"], "1");
    let op =
        json!({"method":"DeleteTask","task_id":id,"expected_node_version":task["node_version"]});
    let deleted = call(&app, "owner", "delete", op.clone(), 200).await;
    assert_eq!(call(&app, "owner", "delete", op, 200).await, deleted);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn admin_slave_details_distinguish_idle_streams_leases_and_actual_heartbeats() {
    use swarmit::rpc::WaitForTaskRequest;
    use tokio_stream::StreamExt;
    let clock = Clock::default();
    let copy = clock.clone();
    let (server, auth, writer, thread) = support::setup(move || Ok(copy.open(":memory:"))).await;
    let app = api(&auth, &writer);
    let details = json!({"method":"GetProjectActivity","details":true});
    let read = || call(&app, "owner", "observe", details.clone(), 200);
    for who in ["member", "worker"] {
        call(&app, who, "details", details.clone(), 403).await;
    }
    let mut wait = server
        .wait_for_task(support::request(
            "worker",
            WaitForTaskRequest {
                project_id: "survey".into(),
                request_id: "idle".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    wait.next().await.unwrap().unwrap();
    let ready = read().await;
    let idle = &ready["result"]["slaves"][0];
    assert_eq!(idle["holder"], "worker");
    assert_eq!(idle["waiting_connections"], "1");
    assert!(idle["task_id"].is_null());
    drop(wait);
    assert_eq!(read().await["result"]["slaves"], json!([]));
    clock.set(11);
    let work = writer
        .call(|s| {
            add(s, "new", b"true", &[]);
            Ok(claim(s, "next", "take"))
        })
        .await
        .unwrap();
    let first = read().await;
    let lease = &first["result"]["slaves"][0];
    assert_eq!(lease["holder"], "next");
    assert_eq!(lease["started_at"], "11");
    assert_eq!(lease["task_id"], work.binding.task_id);
    assert!(lease["last_heartbeat_at"].is_null());
    assert!(!first.to_string().contains(&work.binding.lease_id));
    assert!(lease.get("instance_id").is_none());
    for now in [44, 70] {
        clock.set(now);
        let binding = work.binding.clone();
        writer
            .call(move |s| s.renew_lease(slave("next", "renew"), &binding))
            .await
            .unwrap();
        let updated = read().await;
        let lease = &updated["result"]["slaves"][0];
        assert_eq!(lease["last_heartbeat_at"], "44");
        assert_eq!(lease["expires_at"], "144");
    }
    let member = call(
        &app,
        "member",
        "poll",
        json!({"method":"GetProjectActivity"}),
        200,
    )
    .await;
    assert!(member["result"].get("slaves").is_none());
    clock.set(144);
    assert_eq!(read().await["result"]["slaves"], json!([]));
    thread.shutdown().await.unwrap();
}

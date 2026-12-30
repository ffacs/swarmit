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
use serde_json::json;
use swarmit::{
    access::Gateway,
    service::ResponseLimit,
    store::{PlanFailure, Store},
};
use web::*;

#[tokio::test]
async fn polls_share_the_live_writer_without_ever_consuming_an_assignment() {
    let clock = Clock::default();
    let (_, auth, writer, thread) = support::setup(move || Ok(clock.open(":memory:"))).await;
    let app = api(&auth, &writer);
    let (id, task) = writer
        .call(|s| {
            let r = s.submit_requirement(admin("one"), "First")?;
            s.revise_requirement(admin("two"), &r.requirement_id, 1, "修订")?;
            Ok((r.requirement_id, add(s, "work", b"null", &[])))
        })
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
    assert_eq!(view["requirements"][0]["history"], json!([]));
    let history = call(
        &app,
        "member",
        "view",
        json!({"method":"GetProjectStatus","requirement_id":id}),
        200,
    )
    .await;
    let revisions = &history["result"]["requirements"][0]["history"];
    assert_eq!(revisions[0]["goal"], "First");
    assert_eq!(revisions[1]["goal"], "修订");
    assert_eq!(revisions[1]["version"], "2");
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
    assert_eq!(latest["result"]["project_complete"], false);
    let missing = call(
        &app,
        "member",
        "view",
        json!({"method":"GetProjectStatus","requirement_id":"gone"}),
        404,
    )
    .await;
    assert_eq!(missing, json!({"code":"MISSING_REQUIREMENT"}));
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn reusing_a_status_request_after_demotion_clears_admin_only_information() {
    let clock = Clock::default();
    let start = clock.clone();
    let (_, auth, writer, thread) = support::setup(move || Ok(start.open(":memory:"))).await;
    writer
        .call(move |s| {
            s.submit_requirement(admin("new"), "goal")?;
            for time in [0, 1000, 3000] {
                clock.set(time);
                let job = s.start_planning("survey")?.unwrap();
                s.planning_failed(&job, PlanFailure::Execution("admin detail".into()))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let app = api(&auth, &writer);
    let private = status(&app, "owner").await;
    assert_eq!(private["role"], "admin");
    let revision = &private["result"]["requirements"][0]["current"];
    let failure = revision["failure_id"].as_str().unwrap();
    assert_eq!(revision["last_error"], "admin detail");
    auth.replace(&support::config("member")).unwrap();
    let public = status(&app, "owner").await;
    assert_eq!(public["role"], "member");
    assert_eq!(
        public["result"]["requirements"][0]["current"]["state"],
        "PLAN_FAILED"
    );
    assert!(!public.to_string().contains("admin detail"));
    assert!(!public.to_string().contains(failure));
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
    none.headers_mut().remove(header::AUTHORIZATION);
    run(&app, none, 401).await;
    let mut duplicate = read();
    duplicate
        .headers_mut()
        .append(header::AUTHORIZATION, "Bearer test-owner".parse().unwrap());
    run(&app, duplicate, 401).await;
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
        .call(|s| s.submit_requirement(admin("big"), &"x".repeat(2000)))
        .await
        .unwrap();
    let op = json!({"method":"GetProjectStatus"});
    assert_eq!(
        call(&app, "owner", "same", op, 422).await,
        json!({"code":"RESPONSE_TOO_LARGE"})
    );
    assert_eq!(
        status(&api(&auth, &writer), "owner").await["result"]["requirements"][0]["current"]["goal"]
            .as_str()
            .unwrap()
            .len(),
        2000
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
    let op = json!({"method":"SubmitRequirement","goal":"late"});
    assert_eq!(
        call(&app, "member", "request", op, 503).await,
        json!({"code":"UNAVAILABLE"})
    );
    assert_eq!(
        status(&api(&auth, &writer), "owner").await["result"]["requirements"],
        json!([])
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn reassigning_a_token_cannot_replay_a_browser_action_as_another_member() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let who = status(&app, "member").await["caller_id"].clone();
    let request = |op: serde_json::Value| {
        raw(
            "member",
            json!({
                "project_id":"survey","request_id":"new","expected_caller_id":who,"operation":op
            })
            .to_string(),
        )
    };
    let op = json!({"method":"SubmitRequirement","goal":"First"});
    let saved = run(&app, request(op.clone()), 200).await;
    let mut acl: serde_json::Value = serde_json::from_slice(&support::config("admin")).unwrap();
    acl["principals"][1]["id"] = json!("replacement");
    auth.replace(&serde_json::to_vec(&acl).unwrap()).unwrap();
    assert_eq!(status(&app, "member").await["caller_id"], "replacement");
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
    assert_eq!(
        status(&app, "owner").await["result"]["requirements"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    auth.replace(&support::config("admin")).unwrap();
    assert_eq!(run(&app, request(op), 200).await, saved);
    let reload = auth.clone();
    let slow = Body::from_stream(futures_util::stream::once(async move {
        auth.replace(&serde_json::to_vec(&acl).unwrap()).unwrap();
        Ok::<_,std::io::Error>(Bytes::from_static(br#"{"project_id":"survey","request_id":"slow","operation":{"method":"SubmitRequirement","goal":"late"}}"#))
    }));
    run(&app, raw("member", slow), 401).await;
    let demoted = Body::from_stream(futures_util::stream::once(async move {
        let mut acl: serde_json::Value =
            serde_json::from_slice(&support::config("member")).unwrap();
        acl["principals"][0]["id"] = json!("different");
        reload.replace(&serde_json::to_vec(&acl).unwrap()).unwrap();
        Ok::<_, std::io::Error>(Bytes::from_static(br#"{"project_id":"survey","request_id":"slow","operation":{"method":"ListFailedTasks"}}"#))
    }));
    run(&app, raw("owner", demoted), 401).await;
    assert_eq!(
        status(&app, "owner").await["result"]["requirements"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    thread.shutdown().await.unwrap();
}

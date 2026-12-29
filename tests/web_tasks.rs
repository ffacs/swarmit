mod common;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use common::*;
use serde_json::{Value, json};
use swarmit::{
    access::Gateway,
    rpc,
    service::ResponseLimit,
    store::{self, Outcome, Store},
};
use tower::ServiceExt;
use web::*;

fn report(s: &mut Store, key: &str, help: Option<&str>) -> store::Result<String> {
    let task = claim(s, "worker", key);
    s.deliver_task(
        slave("worker", key),
        &task.binding,
        &Outcome::Failure {
            reason: "missing approval".into(),
            help_request: help.map(str::to_owned),
        },
    )?;
    Ok(task.binding.task_id)
}

fn list() -> Value {
    json!({"method":"ListFailedTasks"})
}
fn answer(id: &str, version: &str) -> Value {
    json!({"method":"RetryTask","task_id":id,"expected_node_version":version,
        "guidance":"Only r42."})
}
fn delete(id: &str) -> Value {
    json!({"method":"DeleteTask","task_id":id})
}

#[tokio::test]
async fn list_replay_and_answer_use_the_version_the_admin_reviewed() {
    let (grpc, auth, writer, thread) =
        support::setup(|| Ok(Clock::default().open(":memory:"))).await;
    let app = api(&auth, &writer);
    let (pick, write) = writer
        .call(|s| {
            let pick = add(s, "pick", b"1", &[]);
            let write = add(s, "write", b"2", &[&pick]);
            assert_eq!(report(s, "first", Some("Which IDs?"))?, pick);
            Ok((pick, write))
        })
        .await
        .unwrap();
    let view = call(&app, "owner", "review", list(), 200).await;
    assert_eq!(
        view["result"]["tasks"],
        json!([{
            "task_id":pick,"node_version":"3","failed_at":"0",
            "attempts_used":1,"attempts_allowed":3,"successors":[write],
            "failure":{"reason":"missing approval","help_request":"Which IDs?"},
            "guidance":null
        }])
    );
    let reply = answer(&pick, "3");
    let checked = json!({"method":"DeleteTask","task_id":pick,"expected_node_version":"2"});
    assert_eq!(
        call(&app, "owner", "stale", checked, 409).await,
        json!({"code":"STALE_FAILURE","task_state":"FAILED","related_task_ids":[write]})
    );
    let mut no_answer = reply.clone();
    no_answer.as_object_mut().unwrap().remove("guidance");
    assert_eq!(
        call(&app, "owner", "no", no_answer, 422).await["code"],
        "INVALID_GUIDANCE"
    );
    let mut blank = reply.clone();
    blank["guidance"] = json!("\n");
    call(&app, "owner", "blank", blank, 422).await;
    let saved = call(&app, "owner", "reply", reply.clone(), 200).await;
    assert_eq!(
        saved["result"],
        json!({"task_id":pick,"node_version":"4","status":"PENDING"})
    );
    let receipt = grpc
        .retry_task(support::request(
            "owner",
            rpc::RetryTaskRequest {
                project_id: "survey".into(),
                request_id: "reply".into(),
                task_id: pick.clone(),
                expected_node_version: 3,
                guidance: Some("Only r42.".into()),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.node_version, 4);
    assert_eq!(
        call(&app, "owner", "current", list(), 200).await["result"]["tasks"],
        json!([])
    );
    writer
        .call(|s| {
            let task = claim(s, "worker", "again");
            assert_eq!(task.guidance.as_deref(), Some("Only r42."));
            s.deliver_task(
                slave("worker", "report"),
                &task.binding,
                &Outcome::Failure {
                    reason: "export changed".into(),
                    help_request: Some("Approved for r2?".into()),
                },
            )?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        call(&app, "owner", "reply", reply.clone(), 200).await,
        saved
    );
    assert_eq!(call(&app, "owner", "review", list(), 200).await, view);
    assert_eq!(
        call(&app, "owner", "late", reply.clone(), 409).await["code"],
        "STALE_FAILURE"
    );
    let mut changed = reply.clone();
    changed["guidance"] = json!("r57");
    assert_eq!(
        call(&app, "owner", "reply", changed, 409).await["code"],
        "REQUEST_CONFLICT"
    );
    let fresh = call(&app, "owner", "fresh", list(), 200).await;
    let row = &fresh["result"]["tasks"][0];
    assert_eq!(row["node_version"], "6");
    assert_eq!(row["guidance"], "Only r42.");
    assert_eq!(row["failure"]["help_request"], "Approved for r2?");
    auth.replace(&support::config("member")).unwrap();
    for who in ["member", "owner", "worker"] {
        for (key, action) in [
            ("review", list()),
            ("reply", reply.clone()),
            ("delete", delete(&write)),
        ] {
            assert_eq!(
                call(&app, who, key, action, 403).await,
                json!({"code":"PERMISSION_DENIED"})
            );
        }
        if who != "worker" {
            let public = status(&app, who).await;
            assert_eq!(public["result"]["tasks"][0]["needs_answer"], true);
            assert_eq!(public["result"]["tasks"][1]["unfinished"], json!([pick]));
            assert!(!public.to_string().contains("r42"));
            assert!(!public.to_string().contains("Approved"));
        }
    }
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn racing_a_reply_and_leaf_deletion_allows_only_one_commit() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let id = writer
        .call(|s| {
            add(s, "leaf", b"1", &[]);
            report(s, "ask", Some("Which IDs?"))
        })
        .await
        .unwrap();
    assert_eq!(
        call(&app, "owner", "missing", delete(&id), 409).await["code"],
        "STALE_FAILURE"
    );
    let remove = json!({"method":"DeleteTask","task_id":id,"expected_node_version":"3"});
    let reply = answer(&id, "3");
    let (retry, deleted) = tokio::join!(
        app.clone()
            .oneshot(request("owner", "retry", reply.clone())),
        app.clone()
            .oneshot(request("owner", "delete", remove.clone())),
    );
    let outcome = (
        retry.unwrap().status().as_u16(),
        deleted.unwrap().status().as_u16(),
    );
    assert!(matches!(outcome, (200, 409) | (409, 200)));
    let reply = call(&app, "owner", "retry", reply, outcome.0).await;
    let deletion = call(&app, "owner", "delete", remove, outcome.1).await;
    let view = status(&app, "member").await;
    let state = &view["result"]["tasks"][0]["status"];
    if outcome.0 == 200 {
        assert_eq!(reply["result"]["status"], "PENDING");
        assert_eq!(deletion["code"], "STALE_NODE");
        assert_eq!(state, "PENDING");
    } else {
        assert_eq!(reply["code"], "STALE_FAILURE");
        assert_eq!(deletion["result"], json!({"task_id":id,"status":"DELETED"}));
        assert_eq!(state, "DELETED");
    }
    assert_eq!(
        call(&app, "owner", "after", list(), 200).await["result"]["tasks"],
        json!([])
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn refusal_preserves_the_original_successors_and_never_truncates_them() {
    let (grpc, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let (root, mut children) = writer
        .call(|s| {
            let root = add(s, "root", b"0", &[]);
            let children = (0..40)
                .map(|i| add(s, &format!("child{i}"), b"1", &[&root]))
                .collect::<Vec<_>>();
            Ok((root, children))
        })
        .await
        .unwrap();
    children.sort();
    let small = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );
    let op = delete(&root);
    assert_eq!(
        call(&small, "owner", "before", op.clone(), 422).await,
        json!({"code":"RESPONSE_TOO_LARGE"})
    );
    let first = call(&app, "owner", "before", op.clone(), 409).await;
    assert_eq!(
        first,
        json!({"code":"HAS_DEPENDENTS","related_task_ids":children})
    );
    let mut invalid = delete(&children[0]);
    invalid["expected_node_version"] = Value::Null;
    call(&app, "owner", "remove", invalid, 400).await;
    let saved = call(&app, "owner", "remove", delete(&children[0]), 200).await;
    assert_eq!(saved["result"]["status"], "DELETED");
    assert_eq!(
        call(&app, "owner", "remove", delete(&children[0]), 200).await,
        saved
    );
    call(&app, "owner", "gone", delete(&children[0]), 404).await;
    let replay = grpc
        .delete_task(support::request(
            "owner",
            rpc::DeleteTaskRequest {
                project_id: "survey".into(),
                request_id: "before".into(),
                task_id: root.clone(),
                expected_node_version: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay.refusal.unwrap().related_task_ids, children);
    assert_eq!(call(&app, "owner", "before", op.clone(), 409).await, first);
    let current = call(&app, "owner", "fresh", op.clone(), 409).await;
    assert_eq!(current["related_task_ids"], json!(&children[1..]));
    writer
        .call(|s| Ok(claim(s, "worker", "take")))
        .await
        .unwrap();
    let blocked = call(&app, "owner", "live", op.clone(), 409).await;
    assert_eq!(
        blocked,
        json!({"code":"NOT_DELETABLE","task_state":"RUNNING","related_task_ids":&children[1..]})
    );
    let mut stale = op;
    stale["expected_node_version"] = json!(1);
    let old = call(&app, "owner", "old", stale, 409).await;
    assert_eq!(
        old,
        json!({"code":"STALE_NODE","task_state":"RUNNING","related_task_ids":&children[1..]})
    );
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_lists_and_refusals_release_their_response_slots() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let root = writer
        .call(|s| {
            let root = add(s, "pick", b"1", &[]);
            add(s, "write", b"2", &[&root]);
            report(s, "first", Some(&"question".repeat(200)))
        })
        .await
        .unwrap();
    let small = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );
    assert_eq!(
        call(&small, "owner", "list", list(), 422).await,
        json!({"code":"RESPONSE_TOO_LARGE"})
    );
    let app = api(&auth, &writer);
    let mut held = vec![];
    for _ in 0..4 {
        for (key, op, code) in [("list", list(), 200), ("delete", delete(&root), 409)] {
            let response = app
                .clone()
                .oneshot(request("owner", key, op))
                .await
                .unwrap();
            assert_eq!(response.status(), code);
            held.push(response.into_body());
        }
    }
    call(&app, "owner", "list", list(), 503).await;
    // Simulate clients leaving before reading their response body.
    held.pop();
    let replacement = app
        .clone()
        .oneshot(request("owner", "list", list()))
        .await
        .unwrap();
    assert_eq!(replacement.status(), 200);
    call(&app, "owner", "delete", delete(&root), 503).await;
    held.pop();
    call(&app, "owner", "delete", delete(&root), 409).await;
    drop(replacement);
    drop(held);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn retry_without_guidance_requires_budget_exhaustion_and_only_reopens_the_task() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let id = writer
        .call(|s| {
            let id = add(s, "leaf", b"1", &[]);
            for key in ["one", "two", "three"] {
                assert_eq!(report(s, key, None)?, id);
            }
            Ok(id)
        })
        .await
        .unwrap();
    let mut op = json!({"method":"RetryTask","task_id":id,"expected_node_version":"7"});
    op["status"] = json!("DONE");
    call(&app, "owner", "retry", op.clone(), 400).await;
    op.as_object_mut().unwrap().remove("status");
    let receipt = call(&app, "owner", "retry", op, 200).await;
    assert_eq!(
        receipt["result"],
        json!({"task_id":id,"node_version":"8","status":"PENDING"})
    );
    assert_eq!(
        status(&app, "member").await["result"]["project_complete"],
        false
    );
    thread.shutdown().await.unwrap();
}

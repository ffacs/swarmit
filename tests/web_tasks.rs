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
fn delete(id: &str) -> Value {
    json!({"method":"DeleteTask","task_id":id})
}

#[tokio::test]
async fn reviewed_failures_and_deletions_replay_after_rebuilding_the_graph() {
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
            "failure":{"reason":"missing approval","help_request":"Which IDs?"}
        }])
    );
    let checked = json!({"method":"DeleteTask","task_id":pick,"expected_node_version":"2"});
    assert_eq!(
        call(&app, "owner", "stale", checked, 409).await,
        json!({"code":"STALE_FAILURE","task_state":"FAILED","related_task_ids":[write]})
    );
    let remove = json!({"method":"DeleteTask","task_id":pick,"expected_node_version":"3"});
    assert_eq!(
        call(&app, "owner", "blocked", remove.clone(), 409).await,
        json!({"code":"HAS_DEPENDENTS","related_task_ids":[write]})
    );
    call(&app, "owner", "remove-child", delete(&write), 200).await;
    let saved = call(&app, "owner", "retire", remove.clone(), 200).await;
    assert_eq!(saved["result"], json!({"task_id":pick,"status":"DELETED"}));
    let receipt = grpc
        .delete_task(support::request(
            "owner",
            rpc::DeleteTaskRequest {
                project_id: "survey".into(),
                request_id: "retire".into(),
                task_id: pick.clone(),
                expected_node_version: Some(3),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.status(), rpc::TaskState::Deleted);
    assert_eq!(receipt.task_id, pick);
    assert_eq!(
        call(&app, "owner", "current", list(), 200).await["result"]["tasks"],
        json!([])
    );
    let (replacement, successor) = writer
        .call(|s| {
            let replacement = add(s, "new-pick", br#""Only r42.""#, &[]);
            let successor = add(s, "new-write", b"2", &[&replacement]);
            assert_eq!(report(s, "again", Some("Approved for r2?"))?, replacement);
            Ok((replacement, successor))
        })
        .await
        .unwrap();
    assert_ne!(replacement, pick);
    assert_eq!(
        call(&app, "owner", "retire", remove.clone(), 200).await,
        saved
    );
    assert_eq!(call(&app, "owner", "review", list(), 200).await, view);
    assert_eq!(
        call(&app, "owner", "late", remove.clone(), 404).await["code"],
        "MISSING_TASK"
    );
    let mut changed = remove.clone();
    changed["expected_node_version"] = json!("2");
    assert_eq!(
        call(&app, "owner", "retire", changed, 409).await["code"],
        "REQUEST_CONFLICT"
    );
    let fresh = call(&app, "owner", "fresh", list(), 200).await;
    let row = &fresh["result"]["tasks"][0];
    assert_eq!(row["task_id"], replacement);
    assert_eq!(row["node_version"], "3");
    assert_eq!(row["failure"]["help_request"], "Approved for r2?");
    assert_eq!(row["successors"], json!([successor]));
    auth.replace(&support::config("member")).unwrap();
    for who in ["member", "owner", "worker"] {
        for (key, action) in [
            ("review", list()),
            ("retire", remove.clone()),
            ("delete", delete(&successor)),
        ] {
            assert_eq!(
                call(&app, who, key, action, 403).await,
                json!({"code":"PERMISSION_DENIED"})
            );
        }
        if who != "worker" {
            let public = status(&app, who).await;
            let tasks = &public["result"]["tasks"];
            assert_eq!(tasks[0]["status"], "DELETED");
            assert_eq!(tasks[1]["status"], "DELETED");
            assert_eq!(tasks[2]["needs_answer"], true);
            assert_eq!(tasks[3]["unfinished"], json!([replacement]));
            assert!(!public.to_string().contains("r42"));
            assert!(!public.to_string().contains("Approved"));
        }
    }
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn racing_a_new_dependency_and_failed_leaf_deletion_allows_only_one_commit() {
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
    let add = json!({"method":"AddTask","depends_on":[id],"payload_json":"true"});
    let (added, deleted) = tokio::join!(
        app.clone().oneshot(request("owner", "add", add.clone())),
        app.clone()
            .oneshot(request("owner", "delete", remove.clone())),
    );
    let outcome = (
        added.unwrap().status().as_u16(),
        deleted.unwrap().status().as_u16(),
    );
    assert!(matches!(outcome, (200, 409) | (409, 200)));
    let creation = call(&app, "owner", "add", add, outcome.0).await;
    let deletion = call(&app, "owner", "delete", remove, outcome.1).await;
    let view = status(&app, "member").await;
    let tasks = &view["result"]["tasks"];
    let failures = call(&app, "owner", "after", list(), 200).await;
    if outcome.0 == 200 {
        let child = &creation["result"]["task_id"];
        assert_eq!(creation["result"]["status"], "PENDING");
        assert_eq!(
            deletion,
            json!({"code":"HAS_DEPENDENTS","related_task_ids":[child]})
        );
        assert_eq!(tasks[0]["status"], "FAILED");
        assert_eq!(tasks[1]["task_id"], *child);
        assert_eq!(tasks[1]["unfinished"], json!([id]));
        assert_eq!(failures["result"]["tasks"][0]["successors"], json!([child]));
    } else {
        assert_eq!(creation["code"], "MISSING_PREREQUISITE");
        assert_eq!(deletion["result"], json!({"task_id":id,"status":"DELETED"}));
        assert_eq!(tasks.as_array().unwrap().len(), 1);
        assert_eq!(tasks[0]["status"], "DELETED");
        assert_eq!(failures["result"]["tasks"], json!([]));
    }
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
async fn an_exhausted_task_stays_failed_when_the_removed_retry_operation_is_requested() {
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
    for op in [
        json!({"method":"RetryTask","task_id":id,"expected_node_version":"7"}),
        json!({"method":"RetryTask","task_id":id,"expected_node_version":"7","guidance":"Use r42."}),
        json!({"method":"DeleteTask","task_id":id,"expected_node_version":"7","guidance":"Use r42."}),
        json!({"method":"DeleteTask","task_id":id,"expected_node_version":"7","status":"DONE"}),
    ] {
        assert_eq!(
            call(&app, "owner", "removed", op, 400).await,
            json!({"code":"INVALID_REQUEST"})
        );
    }
    let current = status(&app, "member").await;
    let task = &current["result"]["tasks"][0];
    assert_eq!(task["status"], "FAILED");
    assert_eq!(task["node_version"], "7");
    assert_eq!(task["needs_answer"], false);
    assert_eq!(current["result"]["project_complete"], false);
    let failures = call(&app, "owner", "review", list(), 200).await;
    let record = &failures["result"]["tasks"][0];
    assert_eq!(record["task_id"], id);
    assert_eq!(record["attempts_used"], 3);
    assert_eq!(record["attempts_allowed"], 3);
    assert!(record["failure"]["help_request"].is_null());
    thread.shutdown().await.unwrap();
}

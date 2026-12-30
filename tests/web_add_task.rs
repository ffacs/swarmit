mod common;
#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use common::*;
use serde_json::{Value, json};
use swarmit::{
    rpc,
    store::{Access, Artifact, ArtifactKind, Grant, Store},
};
use web::*;

fn manual(payload: &str) -> Value {
    json!({"method":"AddTask","depends_on":[],"payload_json":payload})
}

#[tokio::test]
async fn manual_tasks_keep_exact_editor_bytes_and_replay_across_transports() {
    let (grpc, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    let values = [
        "  9007199254740993 \r\n",
        " null",
        "false",
        r#""调查\u95ee卷""#,
        "[true, 1.0, -0]",
        r#"{"depends_on":["unknown"],"status":"DONE","scope":[{"access":"write"}]}"#,
    ];
    for (i, payload) in values.into_iter().enumerate() {
        let key = format!("task-{i}");
        let op = manual(payload);
        let saved = call(&app, "owner", &key, op.clone(), 200).await;
        let receipt = grpc
            .add_task(support::request(
                "owner",
                rpc::AddTaskRequest {
                    request_id: key.clone(),
                    project_id: "survey".into(),
                    payload: Some(payload.as_bytes().to_vec()),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let id = receipt.task_id;
        assert_eq!(saved["result"], json!({"task_id":id,"status":"PENDING"}));
        assert_eq!(
            call(&app, "owner", &key, manual(&format!("{payload} ")), 409).await["code"],
            "REQUEST_CONFLICT"
        );
        writer
            .call(move |s| {
                let work = claim(s, "worker", &key);
                assert_eq!(work.binding.task_id, id);
                assert_eq!(work.payload, payload.as_bytes());
                assert!(work.scope.is_empty());
                assert!(work.inputs.is_empty());
                success(s, "worker", &key, &work, b"null");
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            call(&app, "owner", &format!("task-{i}"), op, 200).await,
            saved
        );
    }
    let view = status(&app, "member").await;
    let tasks = view["result"]["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), values.len());
    assert!(tasks.iter().all(|t| t["status"] == "DONE"));
    assert!(view["result"].get("requirements").is_none());
    assert_eq!(view["result"]["project_complete"], true);
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn only_named_fields_define_permissions_and_active_dependencies() {
    let (grpc, auth, writer, thread) = support::setup(|| {
        let mut s = Store::open(":memory:")?;
        s.configure_project(
            "survey",
            &[Artifact {
                id: "repo".into(),
                kind: ArtifactKind::Git,
                uri: None,
                revision: None,
            }],
        )?;
        Ok(s)
    })
    .await;
    let app = api(&auth, &writer);
    let root = call(&app, "owner", "root", manual("null"), 200).await;
    let id = root["result"]["task_id"].as_str().unwrap();
    let mut op = manual("42");
    op["depends_on"] = json!([id]);
    op["scope"] =
        json!([{"id":"repo","access":"read"},{"id":"repo","access":"write","paths":["src"]}]);
    for who in ["worker", "member"] {
        assert_eq!(
            call(&app, who, "new", op.clone(), 403).await,
            json!({"code":"PERMISSION_DENIED"})
        );
    }
    let mut invalid = op.clone();
    invalid["scope"] = json!([{"id":"repo","access":"read","paths":["../escape"]}]);
    assert_eq!(
        call(&app, "owner", "bad", invalid, 422).await["code"],
        "INVALID_SCOPE"
    );
    let saved = call(&app, "owner", "new", op.clone(), 200).await;
    let leaf = saved["result"]["task_id"].as_str().unwrap().to_owned();
    let scope = vec![
        Grant {
            id: "repo".into(),
            access: Access::Read,
            paths: vec![],
        },
        Grant {
            id: "repo".into(),
            access: Access::Write,
            paths: vec!["src".into()],
        },
    ];
    let replay = grpc
        .add_task(support::request(
            "owner",
            rpc::AddTaskRequest {
                request_id: "new".into(),
                name: None,
                project_id: "survey".into(),
                payload: Some(b"42".to_vec()),
                depends_on: vec![id.into()],
                scope: scope.iter().cloned().map(Into::into).collect(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay.task_id, leaf);
    let view = status(&app, "member").await;
    assert_eq!(view["result"]["tasks"][1]["unfinished"], json!([id]));
    auth.replace(&support::config("member")).unwrap();
    call(&app, "owner", "new", op, 403).await;
    writer
        .call(move |s| {
            let first = claim(s, "worker", "get");
            success(s, "worker", "ok", &first, b"true");
            let next = claim(s, "worker", "next");
            assert_eq!(next.binding.task_id, leaf);
            assert_eq!(next.inputs[&first.binding.task_id], b"true");
            assert_eq!(next.scope, scope);
            Ok(())
        })
        .await
        .unwrap();
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_envelopes_and_durable_business_refusals_create_no_tasks() {
    let (_, auth, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let app = api(&auth, &writer);
    for op in [
        json!({"method":"AddTask","depends_on":[]}),
        json!({"method":"AddTask","payload_json":"null"}),
        json!({"method":"AddTask","depends_on":[],"payload_json":null}),
        json!({"method":"AddTask","depends_on":[],"payload_json":true}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","status":"DONE"}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","scope":null}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","scope":[{"id":"a","access":"read","paths":null}]}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","scope":[{"id":"a","access":"READ"}]}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","scope":[{"id":"a","access":""}]}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","scope":[["repo","write",[]]]}),
        json!({"method":"AddTask","depends_on":[],"payload_json":"null","scope":[{"id":"a","access":"read","bad":1}]}),
    ] {
        assert_eq!(
            call(&app, "owner", "broken", op, 400).await["code"],
            "INVALID_REQUEST"
        );
    }
    for (i, bytes) in ["", "  ", "[", "null true"].into_iter().enumerate() {
        let key = format!("invalid-{i}");
        assert_eq!(
            call(&app, "owner", &key, manual(bytes), 422).await["code"],
            "INVALID_PAYLOAD"
        );
        assert_eq!(
            call(&app, "owner", &key, manual("null"), 409).await["code"],
            "REQUEST_CONFLICT"
        );
    }
    for (key, deps, status, code) in [
        ("missing", json!(["absent"]), 409, "MISSING_PREREQUISITE"),
        (
            "duplicate",
            json!(["absent", "absent"]),
            422,
            "DUPLICATE_PREREQUISITE",
        ),
    ] {
        let mut op = manual("null");
        op["depends_on"] = deps;
        assert_eq!(
            call(&app, "owner", key, op, status).await,
            json!({"code":code})
        );
    }
    assert_eq!(status(&app, "owner").await["result"]["tasks"], json!([]));
    let saved = call(&app, "owner", "broken", manual("null"), 200).await;
    let id = &saved["result"]["task_id"];
    call(
        &app,
        "owner",
        "drop",
        json!({"method":"DeleteTask","task_id":id}),
        200,
    )
    .await;
    let mut child = manual("null");
    child["depends_on"] = json!([id]);
    assert_eq!(
        call(&app, "owner", "child", child, 409).await["code"],
        "MISSING_PREREQUISITE"
    );
    thread.shutdown().await.unwrap();
}

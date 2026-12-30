#[path = "common/service.rs"]
mod support;
#[path = "common/web.rs"]
mod web;

use serde_json::json;
use swarmit::{
    access::Gateway,
    rpc::{DeliverTaskRequest, Outcome},
    service::ResponseLimit,
    store::{Artifact, ArtifactKind, Store},
};

#[tokio::test]
async fn web_task_definition_and_timeline_enforce_admin_access_exact_json_and_response_limits() {
    let payload = "  {\"big\":9007199254740993,\"note\":\"keep whitespace\"}\n";
    let (server, auth, writer, thread) = support::setup(move || {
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

    let app = web::api(&auth, &writer);
    let small = swarmit::web::router(
        Gateway::new(writer.clone(), auth.clone()),
        ResponseLimit::new(1024).unwrap(),
    );

    let first_id = web::call(
        &app,
        "owner",
        "add-1",
        json!({
            "method": "AddTask",
            "name": "First task",
            "depends_on": [],
            "payload_json": payload,
            "scope": [{"id": "repo", "access": "write", "paths": ["src/web"]}]
        }),
        200,
    )
    .await["result"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();

    for i in 2..=6 {
        web::call(
            &app,
            "owner",
            &format!("add-{i}"),
            json!({
                "method": "AddTask",
                "name": format!("Task {i}"),
                "depends_on": [],
                "payload_json": "true",
                "scope": []
            }),
            200,
        )
        .await;
    }

    // Claim and complete 4 tasks and leave the 5th running.
    for i in 0..5 {
        let a = support::assigned(&server, "worker", &format!("claim-{i}")).await;
        if i < 4 {
            server
                .deliver_task(support::request(
                    "worker",
                    DeliverTaskRequest {
                        project_id: "survey".into(),
                        request_id: format!("done-{i}"),
                        task_id: a.task_id,
                        lease_id: a.lease_id,
                        snapshot_id: Some(a.snapshot_id),
                        outcome: Outcome::Success.into(),
                        outputs: Some(b"true".to_vec()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }
    }

    let get_task = json!({"method": "GetTask", "task_id": first_id});
    let get_timeline = json!({"method": "GetProjectTimeline"});

    // Non-admins are denied both GetTask and GetProjectTimeline.
    for who in ["member", "worker"] {
        web::call(&app, who, "deny-task", get_task.clone(), 403).await;
        web::call(&app, who, "deny-tl", get_timeline.clone(), 403).await;
    }

    // Admin inspects exact payload_json and scope.
    let def = web::call(&app, "owner", "def", get_task, 200).await;
    let task_res = &def["result"];
    assert_eq!(task_res["task_id"], first_id);
    assert_eq!(task_res["name"], "First task");
    assert_eq!(task_res["payload_json"], payload);
    assert_eq!(
        task_res["scope"],
        json!([{"id": "repo", "access": "write", "paths": ["src/web"]}])
    );

    // Missing task returns 404.
    web::call(
        &app,
        "owner",
        "missing",
        json!({"method": "GetTask", "task_id": "absent"}),
        404,
    )
    .await;

    // Admin reads complete project timeline in chronological order.
    let full = web::call(&app, "owner", "tl-full", get_timeline.clone(), 200).await;
    let entries = full["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 5);
    assert_eq!(full["result"]["truncated"], false);
    assert_eq!(full["result"]["project_id"], "survey");
    assert!(entries[0]["queued_at"].is_string());
    assert!(entries[0]["started_at"].is_string());
    assert_eq!(entries[0]["outcome"], "SUCCESS");
    assert!(
        entries
            .iter()
            .any(|e| e["ended_at"].is_null() && e["outcome"].is_null())
    );

    // Under a 1 KiB limit, timeline truncates gracefully instead of failing with 422.
    let bounded = web::call(&small, "owner", "tl-small", get_timeline, 200).await;
    let small_entries = bounded["result"]["entries"].as_array().unwrap();
    assert!(!small_entries.is_empty());
    assert!(small_entries.len() < entries.len());
    assert_eq!(bounded["result"]["truncated"], true);

    thread.shutdown().await.unwrap();
}

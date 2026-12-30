#![cfg(unix)]
#[path = "common/cli.rs"]
mod cli;
#[path = "common/daemon.rs"]
mod daemon;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use std::fs;

use daemon::{Running, config};
use master::Home;
use serde_json::Value;
use support::request;
use swarmit::rpc::{AddTaskRequest, GetProjectStatusRequest, ListFailedTasksRequest};

const SUCCESS: &str = "SSH keys reloaded";
const INVALID: &str = "SSH key reload failed, keeping previous list";

async fn reload(live: &mut Running, home: &Home, bytes: &[u8], expected: &str) -> Value {
    let next = home.config().join("next");
    fs::write(&next, bytes).unwrap();
    fs::rename(next, home.config().join("authorized_keys")).unwrap();
    live.signal(libc::SIGHUP);
    live.event(expected).await
}

#[tokio::test]
async fn existing_connections_lose_admin_details_and_replay_rights_after_reload() {
    let home = Home::new();
    let mut live = Running::start(&home, &config(&home)).await;
    let mut rpc = live.rpc().await;
    let read = || {
        request(
            "owner",
            GetProjectStatusRequest {
                project_id: "survey".into(),
                request_id: "same".into(),
                ..Default::default()
            },
        )
    };
    let failures = || {
        request(
            "owner",
            ListFailedTasksRequest {
                project_id: "survey".into(),
                request_id: "list".into(),
            },
        )
    };
    let add = || {
        request(
            "owner",
            AddTaskRequest {
                project_id: "survey".into(),
                request_id: "add".into(),
                payload: Some(b"true".to_vec()),
                ..Default::default()
            },
        )
    };
    let initial = rpc.get_project_status(read()).await.unwrap().into_inner();
    assert!(initial.tasks.is_empty());
    rpc.list_failed_tasks(failures()).await.unwrap();
    let task = rpc.add_task(add()).await.unwrap().into_inner();

    reload(
        &mut live,
        &home,
        support::keys(&["owner"]).as_bytes(),
        SUCCESS,
    )
    .await;
    let status = rpc.get_project_status(read()).await.unwrap().into_inner();
    assert_eq!(status.tasks.len(), 1);
    assert_eq!(status.tasks[0].task_id, task.task_id);
    reload(&mut live, &home, b"", SUCCESS).await;
    rpc.list_failed_tasks(failures()).await.unwrap_err();
    rpc.add_task(add()).await.unwrap_err();
    rpc.get_project_status(read()).await.unwrap_err();
    assert!(live.target("owner").connect().await.is_err());
    reload(
        &mut live,
        &home,
        support::keys(&["owner"]).as_bytes(),
        SUCCESS,
    )
    .await;
    assert_eq!(
        live.rpc().await.add_task(add()).await.unwrap().into_inner(),
        task
    );
    assert_eq!(live.status().await.tasks.len(), 1);
    live.shutdown().await;
}

#[tokio::test]
async fn invalid_reload_is_atomic_redacted_and_recoverable() {
    let home = Home::new();
    let mut live = Running::start(&home, &config(&home)).await;
    for bytes in [
        support::keys(&["owner", "owner"]).into_bytes(),
        br#"{"principals":[{"id":"do-not-log"}]}"#.to_vec(),
    ] {
        let event = reload(&mut live, &home, &bytes, INVALID).await;
        assert!(!event.to_string().contains("do-not-log"));
        cli::json(live.cli(&home, "owner").args(["task", "failures"])).await;
    }
    fs::remove_file(home.config().join("authorized_keys")).unwrap();
    live.signal(libc::SIGHUP);
    let event = live.event(INVALID).await;
    assert!(
        event["error"]
            .as_str()
            .unwrap()
            .starts_with("cannot inspect authorized_keys: ")
    );
    fs::File::create(home.config().join("authorized_keys"))
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    live.signal(libc::SIGHUP);
    let event = live.event(INVALID).await;
    assert_eq!(event["error"], "authorized_keys exceeds 16 MiB");
    cli::json(live.cli(&home, "owner").args(["task", "failures"])).await;
    reload(
        &mut live,
        &home,
        support::keys(&["other"]).as_bytes(),
        SUCCESS,
    )
    .await;
    cli::failure(
        live.cli(&home, "owner").args(["task", "failures"]),
        "SSH authentication rejected",
    )
    .await;
    live.shutdown().await;
}

#[tokio::test]
async fn access_policy_enforces_roles_and_reloads_on_sighup() {
    let home = Home::new();
    let policy_path = home.config().join("access.json");
    let initial = serde_json::json!({
        "principals": [
            {
                "id": "owner",
                "public_key": support::key("owner").public_key().to_openssh().unwrap(),
                "grants": [{"project_id": "survey", "role": "admin"}]
            },
            {
                "id": "reader",
                "key_sha256": support::credential("member").sha256(),
                "grants": [{"project_id": "survey", "role": "member"}]
            }
        ]
    });
    fs::write(&policy_path, initial.to_string()).unwrap();

    let mut cfg = config(&home);
    cfg.as_object_mut().unwrap().remove("authorized_keys");
    cfg["access_policy"] = serde_json::json!("access.json");

    let mut live = Running::start(&home, &cfg).await;

    // Owner (admin) can add tasks; reader (member) can read status but cannot add tasks.
    cli::json(
        live.cli(&home, "owner")
            .args(["task", "add", "--payload", "true"]),
    )
    .await;
    cli::json(live.cli(&home, "member").arg("status")).await;
    cli::failure(
        live.cli(&home, "member")
            .args(["task", "add", "--payload", "true"]),
        "PermissionDenied",
    )
    .await;

    // Hot-reload policy to demote owner to member and revoke reader.
    let updated = serde_json::json!({
        "principals": [
            {
                "id": "owner",
                "key_sha256": support::credential("owner").sha256(),
                "grants": [{"project_id": "survey", "role": "member"}]
            }
        ]
    });
    let next = home.config().join("access.next");
    fs::write(&next, updated.to_string()).unwrap();
    fs::rename(next, &policy_path).unwrap();
    live.signal(libc::SIGHUP);
    live.event("access policy reloaded").await;

    cli::json(live.cli(&home, "owner").arg("status")).await;
    cli::failure(
        live.cli(&home, "owner").args(["task", "failures"]),
        "PermissionDenied",
    )
    .await;
    cli::failure(
        live.cli(&home, "member").arg("status"),
        "SSH authentication rejected",
    )
    .await;
    live.shutdown().await;
}

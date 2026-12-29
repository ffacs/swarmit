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

use daemon::{Running, config, process};
use master::Home;
use serde_json::{Value, json};
use support::request;
use swarmit::rpc::{
    AddTaskRequest, GetProjectStatusRequest, ListFailedTasksRequest, PlanningState,
    SubmitRequirementRequest,
};
use tonic::Code;

const SUCCESS: &str = "Access list reloaded";
const INVALID: &str = "Access reload failed, keeping previous list";

async fn reload(live: &mut Running, home: &Home, bytes: &[u8], expected: &str) -> Value {
    let next = home.config().join("next");
    fs::write(&next, bytes).unwrap();
    fs::rename(next, home.config().join("access.json")).unwrap();
    live.signal(libc::SIGHUP);
    live.event(expected).await
}

#[tokio::test]
async fn existing_connections_lose_admin_details_and_replay_rights_after_reload() {
    let home = Home::new();
    let mut settings = config(&home);
    settings["projects"][0]["planner"] = process("cat >/dev/null; exit 1");
    let mut live = Running::start(&home, &settings).await;
    let mut rpc = live.rpc().await;
    let read = || {
        request(
            "owner",
            GetProjectStatusRequest {
                project_id: "survey".into(),
                request_id: "same".into(),
                requirement_id: None,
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
    rpc.submit_requirement(request(
        "owner",
        SubmitRequirementRequest {
            project_id: "survey".into(),
            request_id: "submit".into(),
            goal: "plan".into(),
        },
    ))
    .await
    .unwrap();
    live.until(|s| {
        s.requirements[0].current.as_ref().unwrap().state() == PlanningState::PlanFailed
    })
    .await;
    let status = rpc.get_project_status(read()).await.unwrap().into_inner();
    let current = status.requirements[0].current.as_ref().unwrap();
    assert!(current.last_error.is_some() && current.failure_id.is_some());
    rpc.list_failed_tasks(failures()).await.unwrap();
    let task = rpc.add_task(add()).await.unwrap().into_inner();

    reload(&mut live, &home, &support::config("member"), SUCCESS).await;
    let status = rpc.get_project_status(read()).await.unwrap().into_inner();
    let current = status.requirements[0].current.as_ref().unwrap();
    assert!(current.last_error.is_none() && current.failure_id.is_none());
    assert_eq!(
        rpc.list_failed_tasks(failures()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rpc.add_task(add()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    reload(&mut live, &home, br#"{"principals":[]}"#, SUCCESS).await;
    assert_eq!(
        rpc.get_project_status(read()).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    reload(&mut live, &home, &support::config("admin"), SUCCESS).await;
    assert_eq!(rpc.add_task(add()).await.unwrap().into_inner(), task);
    assert_eq!(live.status().await.tasks.len(), 1);
    live.shutdown().await;
}

#[tokio::test]
async fn invalid_reload_is_atomic_redacted_and_recoverable() {
    let home = Home::new();
    let mut live = Running::start(&home, &config(&home)).await;
    let mut invalid: Value = serde_json::from_slice(&support::config("member")).unwrap();
    invalid["principals"][4]["grants"][0]["project_id"] = json!("another");
    for bytes in [
        serde_json::to_vec(&invalid).unwrap(),
        br#"{"principals":[{"id":"do-not-log"}]}"#.to_vec(),
    ] {
        let event = reload(&mut live, &home, &bytes, INVALID).await;
        assert!(!event.to_string().contains("do-not-log"));
        cli::json(live.cli(&home, "owner").args(["task", "failures"])).await;
    }
    fs::remove_file(home.config().join("access.json")).unwrap();
    live.signal(libc::SIGHUP);
    let event = live.event(INVALID).await;
    assert!(
        event["error"]
            .as_str()
            .unwrap()
            .starts_with("cannot inspect access_file: ")
    );
    fs::File::create(home.config().join("access.json"))
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    live.signal(libc::SIGHUP);
    let event = live.event(INVALID).await;
    assert_eq!(event["error"], "access_file exceeds 16 MiB");
    cli::json(live.cli(&home, "owner").args(["task", "failures"])).await;
    reload(&mut live, &home, &support::config("member"), SUCCESS).await;
    cli::failure(
        live.cli(&home, "owner").args(["task", "failures"]),
        "PermissionDenied",
    )
    .await;
    live.shutdown().await;
}

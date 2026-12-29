#![cfg(unix)]
#[path = "common/cli.rs"]
mod cli;
#[path = "common/daemon.rs"]
mod daemon;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use daemon::{Running, config, process};
use master::Home;
use serde_json::{Value, json};
use std::{fs, time::Duration};
use swarmit::rpc::{PlanningState, SubmitRequirementRequest};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

/// Keep the connection open to exercise authorization on every request.
struct Browser {
    host: String,
    stream: BufReader<TcpStream>,
}

impl Browser {
    async fn connect(live: &Running) -> Self {
        let host = live.ready["web"].as_str().unwrap().to_owned();
        assert_ne!(live.ready["grpc"], host);
        let stream = BufReader::new(TcpStream::connect(&host).await.unwrap());
        Self { host, stream }
    }

    async fn call(&mut self, who: &str, key: &str, op: Value, status: u16) -> Value {
        let body = json!({"project_id":"survey","request_id":key,"operation":op}).to_string();
        let host = &self.host;
        let input = format!(
            "POST /api HTTP/1.1\r\nHost: {host}\r\nOrigin: http://{host}\r\nSec-Fetch-Site: same-origin\r\nAuthorization: Bearer test-{who}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        timeout(Duration::from_secs(10), async {
            self.stream.write_all(input.as_bytes()).await.unwrap();
            let mut headers = String::new();
            while !headers.ends_with("\r\n\r\n") {
                assert_ne!(self.stream.read_line(&mut headers).await.unwrap(), 0);
            }
            assert!(
                headers.starts_with(&format!("HTTP/1.1 {status} ")),
                "{headers}"
            );
            let headers = headers.to_ascii_lowercase();
            assert!(headers.contains("cache-control: no-store"));
            assert!(headers.contains("content-type: application/json"));
            let length = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap();
            let mut bytes = vec![0; length.parse().unwrap()];
            self.stream.read_exact(&mut bytes).await.unwrap();
            serde_json::from_slice(&bytes).unwrap()
        })
        .await
        .expect("HTTP reply")
    }
}

#[tokio::test]
async fn a_web_goal_schedules_once_and_survives_restart_across_both_listeners() {
    let home = Home::new();
    let mut cfg = config(&home);
    cfg["projects"][0]["planner"] = process(
        r#"cat >/dev/null; echo '{"tasks":[{"id":"pick","depends_on":[],"payload":"pick"}]}'"#,
    );
    master::configure_tls(&home, &mut cfg);
    let live = Running::start(&home, &cfg).await;
    assert!(live.endpoint.starts_with("https://"));
    let mut browser = Browser::connect(&live).await;
    let op = json!({"method":"SubmitRequirement","goal":"选取示例"});
    let accepted = browser.call("member", "new", op.clone(), 200).await;
    assert_eq!(accepted["result"]["state"], "PENDING_PLAN");
    let view = live.until(|s| s.tasks.len() == 1).await;
    let grpc = live
        .rpc()
        .await
        .submit_requirement(support::request(
            "member",
            SubmitRequirementRequest {
                project_id: "survey".into(),
                request_id: "new".into(),
                goal: "选取示例".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(accepted["result"]["requirement_id"], grpc.requirement_id);
    assert_eq!(grpc.state(), PlanningState::PendingPlan);
    let query = json!({"method":"GetProjectStatus","requirement_id":grpc.requirement_id});
    let current = browser.call("member", "poll", query.clone(), 200).await;
    let revision = &current["result"]["requirements"][0]["current"];
    assert_eq!(revision["state"], "PLANNED");
    assert_eq!(revision["active_task_ids"], json!([view.tasks[0].task_id]));
    live.shutdown().await;

    let live = Running::start(&home, &cfg).await;
    let mut browser = Browser::connect(&live).await;
    assert_eq!(browser.call("member", "new", op, 200).await, accepted);
    let recovered = browser.call("member", "poll", query, 200).await;
    assert_eq!(
        recovered["result"]["requirements"],
        current["result"]["requirements"]
    );
    assert_eq!(recovered["result"]["tasks"], current["result"]["tasks"]);
    assert_eq!(live.status().await.tasks.len(), 1);
    live.shutdown().await;
}

#[tokio::test]
async fn the_live_http_connection_rechecks_project_access_and_response_capacity() {
    let home = Home::new();
    let mut cfg = config(&home);
    cfg["response_bytes"] = json!(1024);
    let mut live = Running::start(&home, &cfg).await;
    let mut browser = Browser::connect(&live).await;
    let admin = json!({"method":"ListFailedTasks"});
    let view = json!({"method":"GetProjectStatus"});
    browser.call("owner", "list", admin.clone(), 200).await;
    assert_eq!(
        browser.call("owner", "poll", view.clone(), 200).await["role"],
        "admin"
    );
    fs::write(home.config().join("access.json"), support::config("member")).unwrap();
    live.signal(libc::SIGHUP);
    live.event("Access list reloaded").await;
    assert_eq!(
        browser.call("owner", "poll", view.clone(), 200).await["role"],
        "member"
    );
    assert_eq!(
        browser.call("owner", "list", admin, 403).await,
        json!({"code":"PERMISSION_DENIED"})
    );
    let op = json!({"method":"SubmitRequirement","goal":"x".repeat(2048)});
    browser.call("owner", "new", op, 200).await;
    assert_eq!(
        browser.call("owner", "poll", view.clone(), 422).await,
        json!({"code":"RESPONSE_TOO_LARGE"})
    );
    fs::write(home.config().join("access.json"), br#"{"principals":[]}"#).unwrap();
    live.signal(libc::SIGHUP);
    live.event("Access list reloaded").await;
    assert_eq!(
        browser.call("owner", "poll", view, 401).await,
        json!({"code":"UNAUTHENTICATED"})
    );
    live.shutdown().await;
}

#[tokio::test]
async fn binding_precedes_recovery_and_web_can_be_disabled() {
    let home = Home::new();
    let mut cfg = config(&home);
    let busy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg["web"] = json!(busy.local_addr().unwrap());
    cli::failure(
        &mut home.command("master", &cfg),
        "cannot bind Web listener",
    )
    .await;
    assert!(!home.state().exists());
    cfg["web"] = Value::Null;
    assert!(
        cli::success(&mut home.command("check", &cfg))
            .await
            .contains("Web disabled")
    );
    let live = Running::start(&home, &cfg).await;
    assert!(live.ready["web"].is_null());
    assert!(live.status().await.project_complete);
    live.shutdown().await;
}

#[tokio::test]
async fn an_incomplete_web_body_cannot_hold_the_state_lock_indefinitely() {
    let home = Home::new();
    let cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    let mut client = Browser::connect(&live).await;
    let input = format!(
        "POST /api HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer test-owner\r\nContent-Type: application/json\r\nContent-Length: 4096\r\nExpect: 100-continue\r\n\r\n",
        client.host
    );
    client.stream.write_all(input.as_bytes()).await.unwrap();
    let mut line = String::new();
    timeout(Duration::from_secs(5), client.stream.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(line.starts_with("HTTP/1.1 100"), "{line}");
    assert!(live.status().await.project_complete);
    let logs = live.shutdown_events().await;
    assert!(
        !logs
            .iter()
            .any(|e| e["message"] == "closing remaining Web streams"),
        "{logs:?}"
    );
    let live = Running::start(&home, &cfg).await;
    assert!(live.status().await.requirements.is_empty());
    live.shutdown().await;
}

#![cfg(unix)]
#[path = "common/cli.rs"]
mod cli;
#[path = "common/daemon.rs"]
mod daemon;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use daemon::{Running, config};
use master::Home;
use serde_json::{Value, json};
use std::{fs, time::Duration};
use swarmit::rpc::{AddTaskRequest, TaskState};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

/// Keep the connection open to exercise authorization on every request.
struct Browser {
    host: String,
    stream: BufReader<TcpStream>,
    _forward: tokio::process::Child,
}

impl Browser {
    async fn forward(live: &Running, home: &Home) -> (String, tokio::process::Child) {
        let mut child = live
            .cli(home, "owner")
            .args(["web", "--port", "0"])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let line = timeout(
            Duration::from_secs(10),
            BufReader::new(child.stdout.take().unwrap())
                .lines()
                .next_line(),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        let url = url::Url::parse(&line).unwrap();
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.query(), Some("project=survey"));
        let host = url[url::Position::BeforeHost..url::Position::AfterPort].to_owned();
        (host, child)
    }

    async fn connect(live: &Running, home: &Home) -> Self {
        let (host, child) = Self::forward(live, home).await;
        let stream = BufReader::new(TcpStream::connect(&host).await.unwrap());
        Self {
            host,
            stream,
            _forward: child,
        }
    }

    async fn call(&mut self, key: &str, op: Value, status: u16) -> Value {
        let body = json!({"project_id":"survey","request_id":key,"operation":op}).to_string();
        let host = &self.host;
        let input = format!(
            "POST /api HTTP/1.1\r\nHost: {host}\r\nOrigin: http://{host}\r\nSec-Fetch-Site: same-origin\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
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
async fn web_shutdown_sends_the_receipt_of_an_already_committed_task() {
    use swarmit::{access::Gateway, service::DEFAULT_RESPONSE_BYTES, ssh, store::Store, web};
    use tokio_util::sync::CancellationToken;

    let (master, authority, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let stop = CancellationToken::new();
    let shutdown = stop.clone();
    let app = web::router_with_shutdown(
        Gateway::new(writer, authority),
        DEFAULT_RESPONSE_BYTES,
        stop.clone(),
    )
    .layer(axum::middleware::map_response(
        move |response: axum::response::Response| {
            let shutdown = shutdown.clone();
            async move {
                // Pause between the transaction completing and Hyper sending the response.
                shutdown.cancel();
                tokio::time::sleep(Duration::from_millis(50)).await;
                response
            }
        },
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = ssh::Target::new(
        listener.local_addr().unwrap().to_string(),
        support::key("owner"),
        support::credential("host").sha256().to_owned(),
    )
    .unwrap();
    let job = tokio::spawn(ssh::serve(
        listener,
        support::key("host"),
        master,
        Some(app),
        stop,
    ));
    let mut channel = target.web().await.unwrap();
    let body = json!({"project_id":"survey","request_id":"commit","operation":{
        "method":"AddTask","payload_json":"42","depends_on":[]
    }})
    .to_string();
    let request = format!(
        "POST /api HTTP/1.1\r\nHost: localhost\r\nOrigin: http://localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    channel.write_all(request.as_bytes()).await.unwrap();
    let mut reply = String::new();
    timeout(Duration::from_secs(5), channel.read_to_string(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert!(reply.starts_with("HTTP/1.1 200 "), "{reply:?}");
    let (_, body) = reply.split_once("\r\n\r\n").unwrap();
    let receipt: Value = serde_json::from_str(body).unwrap();
    assert_eq!(receipt["result"]["status"], "PENDING");
    job.await.unwrap().unwrap();
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_same_web_forward_recovers_before_the_first_visit_and_after_use() {
    let home = Home::new();
    let mut cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    cfg["ssh"] = live.ready["ssh"].clone();
    let (host, child) = Browser::forward(&live, &home).await;
    live.crash().await;

    let live = Running::start(&home, &cfg).await;
    let stream = BufReader::new(TcpStream::connect(&host).await.unwrap());
    let mut browser = Browser {
        host,
        stream,
        _forward: child,
    };
    let view = json!({"method":"GetProjectStatus"});
    browser.call("first", view.clone(), 200).await;
    live.shutdown().await;

    let live = Running::start(&home, &cfg).await;
    browser.stream = BufReader::new(TcpStream::connect(&browser.host).await.unwrap());
    browser.call("again", view, 200).await;
    live.shutdown().await;
}

#[tokio::test]
async fn a_web_task_is_created_once_and_survives_restart_across_both_channels() {
    let home = Home::new();
    let cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    assert!(live.endpoint.starts_with("ssh://"));
    let mut browser = Browser::connect(&live, &home).await;
    let payload = r#""选取示例""#;
    let op = json!({"method":"AddTask","depends_on":[],"payload_json":payload});
    let accepted = browser.call("add", op.clone(), 200).await;
    assert_eq!(accepted["result"]["status"], "PENDING");
    let grpc = live
        .rpc()
        .await
        .add_task(support::request(
            "owner",
            AddTaskRequest {
                project_id: "survey".into(),
                request_id: "add".into(),
                payload: Some(payload.as_bytes().to_vec()),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(accepted["result"]["task_id"], grpc.task_id);
    assert_eq!(grpc.status(), TaskState::Pending);
    let query = json!({"method":"GetProjectStatus"});
    let current = browser.call("poll", query.clone(), 200).await;
    let tasks = current["result"]["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["task_id"], grpc.task_id);
    assert_eq!(tasks[0]["status"], "PENDING");
    live.shutdown().await;

    let live = Running::start(&home, &cfg).await;
    let mut browser = Browser::connect(&live, &home).await;
    assert_eq!(browser.call("add", op, 200).await, accepted);
    let recovered = browser.call("poll", query, 200).await;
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
    let mut browser = Browser::connect(&live, &home).await;
    let admin = json!({"method":"ListFailedTasks"});
    let view = json!({"method":"GetProjectStatus"});
    browser.call("list", admin.clone(), 200).await;
    assert_eq!(
        browser.call("poll", view.clone(), 200).await["role"],
        "admin"
    );
    fs::write(
        home.config().join("authorized_keys"),
        support::keys(&["owner"]),
    )
    .unwrap();
    live.signal(libc::SIGHUP);
    live.event("SSH keys reloaded").await;
    assert_eq!(
        browser.call("poll", view.clone(), 200).await["role"],
        "admin"
    );
    let op = json!({"method":"AddTask","depends_on":[],"payload_json":"true"});
    for i in 0..8 {
        browser.call(&format!("add-{i}"), op.clone(), 200).await;
    }
    assert_eq!(
        browser.call("poll", view.clone(), 422).await,
        json!({"code":"RESPONSE_TOO_LARGE"})
    );
    fs::write(home.config().join("authorized_keys"), "").unwrap();
    live.signal(libc::SIGHUP);
    live.event("SSH keys reloaded").await;
    let mut byte = [0];
    assert_eq!(
        timeout(Duration::from_secs(3), browser.stream.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(live.target("owner").web().await.is_err());
    live.shutdown().await;
}

#[tokio::test]
async fn binding_precedes_recovery_and_web_can_be_disabled() {
    let home = Home::new();
    let mut cfg = config(&home);
    let busy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg["ssh"] = json!(busy.local_addr().unwrap());
    cli::failure(
        &mut home.command("master", &cfg),
        "cannot bind SSH listener",
    )
    .await;
    assert!(!home.state().exists());
    cfg["ssh"] = json!("127.0.0.1:0");
    cfg["web"] = json!(false);
    assert!(
        cli::success(&mut home.command("check", &cfg))
            .await
            .contains("Web disabled")
    );
    let live = Running::start(&home, &cfg).await;
    assert_eq!(live.ready["web"], false);
    assert!(live.target("owner").web().await.is_err());
    assert!(live.status().await.project_complete);
    live.shutdown().await;
}

#[tokio::test]
async fn an_incomplete_web_body_cannot_hold_the_state_lock_indefinitely() {
    let home = Home::new();
    let cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    let mut client = Browser::connect(&live, &home).await;
    let input = format!(
        "POST /api HTTP/1.1\r\nHost: {0}\r\nOrigin: http://{0}\r\nContent-Type: application/json\r\nContent-Length: 4096\r\nExpect: 100-continue\r\n\r\n",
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
            .any(|e| e["message"] == "closing remaining SSH sessions"),
        "{logs:?}"
    );
    let live = Running::start(&home, &cfg).await;
    assert!(live.status().await.tasks.is_empty());
    live.shutdown().await;
}

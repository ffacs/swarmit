#![cfg(unix)]
#[path = "common/cli.rs"]
mod cli;
#[path = "common/daemon.rs"]
mod daemon;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use master::Home;
use serde_json::json;
use std::{fs, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    time::timeout,
};

#[tokio::test]
async fn slave_reconnects_on_startup_and_restart_but_exits_on_key_removal() {
    async fn event(
        lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStderr>>,
        name: &str,
    ) {
        timeout(Duration::from_secs(15), async {
            while let Some(line) = lines.next_line().await.unwrap() {
                let log: serde_json::Value = serde_json::from_str(&line).unwrap();
                if log["fields"]["message"].as_str().unwrap().contains(name) {
                    return;
                }
            }
            panic!("Slave exited before {name}");
        })
        .await
        .unwrap();
    }

    let home = Home::new();
    let mut cfg = daemon::config(&home);
    let live = daemon::Running::start(&home, &cfg).await;
    cfg["ssh"] = live.ready["ssh"].clone();
    let worker = daemon::process(r#"cat >/dev/null; echo '{"outcome":"SUCCESS","outputs":null}'"#);
    let mut cmd = cli::slave_command(
        home.root(),
        &live.endpoint,
        "worker",
        json!({"worker":worker}),
    );
    live.shutdown().await;

    let mut child = cmd.stderr(Stdio::piped()).spawn().unwrap();
    let mut logs = BufReader::new(child.stderr.take().unwrap()).lines();
    event(&mut logs, "reconnecting to Master").await;
    let live = daemon::Running::start(&home, &cfg).await;
    event(&mut logs, "project complete").await;
    live.crash().await;
    event(&mut logs, "reconnecting to Master").await;

    let mut live = daemon::Running::start(&home, &cfg).await;
    let task = cli::json(
        live.cli(&home, "owner")
            .args(["task", "add", "--payload", "42"]),
    )
    .await;
    let done = live
        .until(|s| s.project_complete && s.tasks.len() == 1)
        .await;
    assert_eq!(done.tasks[0].task_id, task["task_id"]);
    assert_eq!(done.tasks[0].status(), swarmit::rpc::TaskState::Done);
    event(&mut logs, "delivery confirmed").await;
    event(&mut logs, "project complete").await;

    fs::write(
        home.config().join("authorized_keys"),
        support::keys(&["owner"]),
    )
    .unwrap();
    live.signal(libc::SIGHUP);
    live.event("SSH keys reloaded").await;
    event(&mut logs, "Unauthenticated").await;
    assert!(
        !timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    live.shutdown().await;
}

#[tokio::test]
async fn remote_listener_accepts_only_ssh_and_restarts_with_the_same_identity() {
    let home = Home::new();
    let mut cfg = daemon::config(&home);
    for address in ["0.0.0.0:7331", "[::]:7331", "127.0.0.1:0"] {
        cfg["ssh"] = json!(address);
        cli::success(&mut home.command("check", &cfg)).await;
    }
    assert!(!home.state().exists());
    let live = daemon::Running::start(&home, &cfg).await;
    let address = live.ready["ssh"].as_str().unwrap().to_owned();
    let fingerprint = live.ready["host_key"].as_str().unwrap().to_owned();
    assert_eq!(fingerprint, swarmit::ssh::discover(&address).await.unwrap());
    assert!(fingerprint.starts_with("SHA256:"));
    let socket = tokio::net::TcpStream::connect(&address).await.unwrap();
    let mut lines = BufReader::new(socket).lines();
    assert!(
        timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .starts_with("SSH-2.0-")
    );
    assert!(
        timeout(Duration::from_secs(5), live.status())
            .await
            .unwrap()
            .project_complete
    );
    live.shutdown().await;
    let live = daemon::Running::start(&home, &cfg).await;
    assert_eq!(live.ready["host_key"], fingerprint);
    assert!(
        swarmit::ssh::Target::new(
            live.ready["ssh"].as_str().unwrap().to_owned(),
            support::key("owner"),
            support::credential("wrong").sha256().to_owned()
        )
        .unwrap()
        .connect()
        .await
        .is_err()
    );
    live.shutdown().await;
}

#[tokio::test]
async fn mismatched_or_missing_master_key_is_not_silently_replaced() {
    let home = Home::new();
    let cfg = daemon::config(&home);
    daemon::Running::start(&home, &cfg).await.shutdown().await;
    let host = home.state().join("host_ed25519");
    fs::write(host.with_extension("pub"), support::keys(&["unrelated"])).unwrap();
    cli::failure(&mut home.command("master", &cfg), "does not match").await;
    fs::remove_file(&host).unwrap();
    cli::failure(&mut home.command("master", &cfg), "private key missing").await;
    assert!(!host.exists());
}

#[tokio::test]
async fn saved_ssh_identity_survives_a_working_directory_change() {
    let home = Home::new();
    let live = daemon::Running::start(&home, &daemon::config(&home)).await;
    support::identity(home.root(), "owner");
    cli::success(cli::app(home.root()).args([
        "login",
        "--master",
        &live.endpoint,
        "--host-key",
        live.ready["host_key"].as_str().unwrap(),
        "--identity",
        "id-owner",
        "--project",
        "survey",
    ]))
    .await;
    let status = cli::json(
        cli::app(home.root())
            .current_dir(home.config())
            .arg("status"),
    )
    .await;
    assert_eq!(status["project_id"], "survey");
    live.shutdown().await;
}

#[tokio::test]
async fn ssh_master_serves_cli_and_enrolls_an_independent_slave_key() {
    let home = Home::new();
    let mut live = daemon::Running::start(&home, &daemon::config(&home)).await;
    let created = cli::json(
        live.cli(&home, "owner")
            .args(["task", "add", "--payload", "42"]),
    )
    .await;
    let http = live.endpoint.replacen("ssh:", "http:", 1);
    cli::failure(
        cli::client(home.root(), &http, "owner").arg("status"),
        "expected ssh://",
    )
    .await;
    let slave = || {
        let mut cmd = cli::app(home.root());
        cmd.args(["slave", "--config", "conf/slave.json"]);
        cmd
    };
    let worker = daemon::process(r#"cat >/dev/null; echo '{"outcome":"SUCCESS","outputs":null}'"#);
    let path = home.config().join("slave.json");
    let mut config = json!({"worker":worker,"project":"survey","master":live.endpoint,"host_key":support::credential("other-host").sha256()});
    fs::write(&path, config.to_string()).unwrap();
    cli::failure(&mut slave(), "host key mismatch").await;
    config["host_key"] = live.ready["host_key"].clone();
    fs::write(&path, config.to_string()).unwrap();
    let error = cli::failure(&mut slave(), "SSH authentication rejected").await;
    let public = fs::read_to_string(home.config().join("slave_ed25519.pub")).unwrap();
    assert!(error.contains(public.trim()));
    assert!(!error.contains("PRIVATE KEY"));
    assert!(live.target("unknown").web().await.is_err());
    fs::write(
        home.config().join("authorized_keys"),
        support::keys(&["owner"]) + &public,
    )
    .unwrap();
    live.signal(libc::SIGHUP);
    live.event("SSH keys reloaded").await;
    let done = cli::run_slave(&mut slave()).await;
    assert!(
        done.status.success(),
        "{}",
        String::from_utf8_lossy(&done.stderr)
    );
    let status = cli::json(live.cli(&home, "owner").arg("status")).await;
    assert_eq!(status["tasks"][0]["task_id"], created["task_id"]);
    assert_eq!(status["tasks"][0]["status"], "DONE");
    assert_eq!(status["project_complete"], true);
    live.shutdown().await;
}

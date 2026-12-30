#[path = "common/cli.rs"]
mod cli;
#[cfg(unix)]
#[path = "common/daemon.rs"]
mod daemon;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use master::{Home, configure_tls};
use serde_json::json;
use std::fs;

#[tokio::test]
async fn remote_listeners_need_a_valid_matching_identity_before_recovery() {
    let home = Home::new();
    let mut cfg = home.settings();
    cfg["grpc"] = json!("0.0.0.0:7331");
    cli::failure(&mut home.command("master", &cfg), "loopback").await;
    configure_tls(&home, &mut cfg);
    let check = cli::success(&mut home.command("check", &cfg)).await;
    assert!(check.contains("0.0.0.0:7331 (TLS)"));
    let mut collision = cfg.clone();
    collision["web"] = json!("127.0.0.1:7331");
    for grpc in [
        "0.0.0.0:7331",
        "[::]:7331",
        "[::ffff:127.0.0.1]:7331",
        "[::ffff:0.0.0.0]:7331",
    ] {
        collision["grpc"] = json!(grpc);
        cli::failure(&mut home.command("check", &collision), "distinct addresses").await;
    }
    collision["web"] = json!("[::1]:7331");
    collision["grpc"] = json!("[::]:7331");
    cli::failure(&mut home.command("check", &collision), "distinct addresses").await;
    collision["grpc"] = json!("0.0.0.0:7331");
    cli::success(&mut home.command("check", &collision)).await;
    collision["web"] = json!("0.0.0.0:7330");
    cli::failure(
        &mut home.command("check", &collision),
        "Web HTTP requires a loopback",
    )
    .await;
    let path = home.config().join("key.pem");
    let other = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    fs::write(&path, other.signing_key.serialize_pem()).unwrap();
    for cmd in ["check", "master"] {
        let error = cli::failure(&mut home.command(cmd, &cfg), "invalid gRPC TLS").await;
        assert!(!error.contains("PRIVATE KEY"));
    }
    fs::write(&path, b"private-input-must-not-appear").unwrap();
    let error = cli::failure(&mut home.command("check", &cfg), "invalid gRPC TLS").await;
    assert!(!error.contains("private-input"));
    fs::remove_file(&path).unwrap();
    cli::failure(&mut home.command("master", &cfg), "tls.key_file").await;
    cfg["tls"]["key_file"] = json!("");
    cli::failure(&mut home.command("check", &cfg), "invalid tls.key_file").await;
    cfg["tls"]["key_file"] = json!(".");
    cli::failure(&mut home.command("check", &cfg), "regular tls.key_file").await;
    cfg["tls"]["unexpected"] = json!("field");
    cli::failure(&mut home.command("check", &cfg), "unknown field").await;
    assert!(!home.state().exists());
}

#[tokio::test]
async fn a_matching_key_does_not_make_an_expired_or_future_leaf_usable() {
    use time::{Duration, OffsetDateTime};
    let home = Home::new();
    let mut cfg = home.settings();
    configure_tls(&home, &mut cfg);
    let key = rcgen::KeyPair::generate().unwrap();
    fs::write(home.config().join("key.pem"), key.serialize_pem()).unwrap();
    let now = OffsetDateTime::now_utc();
    for offset in [-2, 1] {
        let mut params = rcgen::CertificateParams::new(vec!["127.0.0.1".into()]).unwrap();
        params.not_before = now + Duration::days(offset);
        params.not_after = params.not_before + Duration::days(1);
        let cert = params.self_signed(&key).unwrap();
        fs::write(home.config().join("cert.pem"), cert.pem()).unwrap();
        for cmd in ["check", "master"] {
            cli::failure(&mut home.command(cmd, &cfg), "expired or not yet valid").await;
        }
    }
    assert!(!home.state().exists());
}

#[cfg(unix)]
#[tokio::test]
async fn login_keeps_the_private_ca_when_the_working_directory_changes() {
    let home = Home::new();
    let mut cfg = daemon::config(&home);
    configure_tls(&home, &mut cfg);
    let live = daemon::Running::start(&home, &cfg).await;
    fs::write(home.root().join("member"), "test-member").unwrap();
    cli::json(cli::app(home.root()).args([
        "login",
        "--master",
        &live.endpoint,
        "--project",
        "survey",
        "--token-file",
        "member",
        "--ca-cert",
        "conf/cert.pem",
    ]))
    .await;
    let status = cli::json(
        cli::app(home.root())
            .current_dir(home.config())
            .arg("status"),
    )
    .await;
    assert_eq!(status["project_id"], "survey");
    live.shutdown_events().await;
}

#[cfg(unix)]
#[tokio::test]
async fn tls_master_serves_cli_and_slave_without_plaintext_fallback() {
    let home = Home::new();
    let mut cfg = daemon::config(&home);
    configure_tls(&home, &mut cfg);
    let live = daemon::Running::start(&home, &cfg).await;
    assert_eq!(live.ready["tls"], true);
    let ca = ["--ca-cert", "conf/cert.pem"];
    let created = cli::json(
        live.cli(&home, "owner")
            .args(["task", "add", "--payload", "true"])
            .args(ca),
    )
    .await;
    let wrong = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    fs::write(home.root().join("wrong.pem"), wrong.cert.pem()).unwrap();
    let err = cli::failure(
        live.cli(&home, "member")
            .args(["status", "--ca-cert", "wrong.pem"]),
        "request",
    )
    .await;
    assert!(!err.contains("test-member"));
    let plaintext = live.endpoint.replacen("https:", "http:", 1);
    cli::failure(
        cli::client(home.root(), &plaintext, "member").arg("status"),
        "request",
    )
    .await;
    cli::failure(
        live.cli(&home, "worker").arg("status").args(ca),
        "PermissionDenied",
    )
    .await;
    let worker = daemon::process(r#"cat >/dev/null; echo '{"outcome":"SUCCESS","outputs":null}'"#);
    fs::write(
        home.root().join("worker.json"),
        json!({"worker":worker}).to_string(),
    )
    .unwrap();
    let done = cli::run_slave(
        cli::slave_command(home.root(), &live.endpoint, "worker")
            .args(["--config", "worker.json"])
            .args(ca),
    )
    .await;
    assert!(
        done.status.success(),
        "{}",
        String::from_utf8_lossy(&done.stderr)
    );
    let status = cli::json(live.cli(&home, "member").arg("status").args(ca)).await;
    assert_eq!(status["tasks"][0]["task_id"], created["task_id"]);
    assert_eq!(status["tasks"][0]["status"], "DONE");
    assert_eq!(status["project_complete"], true);
    // An incomplete handshake must not serialize accepts or force shutdown.
    let socket = tokio::net::TcpStream::connect(live.ready["grpc"].as_str().unwrap())
        .await
        .unwrap();
    let concurrent = tokio::time::timeout(std::time::Duration::from_secs(5), live.status())
        .await
        .unwrap();
    assert!(concurrent.project_complete);
    let logs = live.shutdown_events().await;
    assert!(
        !logs
            .iter()
            .any(|e| e["message"] == "closing remaining gRPC streams"),
        "{logs:?}"
    );
    drop(socket);
}

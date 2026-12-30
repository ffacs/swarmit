#[path = "common/cli.rs"]
mod cli;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::{app, failure, json, success};
use serde_json::{Value, json};
use std::fs;
use swarmit::store::Store;

#[tokio::test]
async fn login_json_distinguishes_ssh_refusal_from_a_temporary_outage() {
    let (master, _, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let endpoint = live.endpoint.clone();
    let dir = tempfile::tempdir().unwrap();
    let login = |pin: Option<&str>| {
        let mut cmd = app(dir.path());
        cmd.args([
            "login",
            "--json",
            "--master",
            &endpoint,
            "--project",
            "survey",
        ]);
        if let Some(pin) = pin {
            cmd.args(["--host-key", pin]);
        }
        cmd
    };
    let pin = support::credential("host");
    for (host, message) in [
        (support::credential("wrong"), "host key mismatch"),
        (pin.clone(), "SSH authentication rejected"),
    ] {
        let err = failure(&mut login(Some(host.sha256())), message).await;
        let reply: Value = serde_json::from_str(&err).unwrap();
        assert_eq!(reply["error"]["code"], "Unauthenticated");
        assert_eq!(reply["error"]["retryable"], false);
    }
    live.close().await;
    for host in [Some(pin.sha256()), None] {
        let err = failure(&mut login(host), "Unavailable").await;
        let reply: Value = serde_json::from_str(&err).unwrap();
        assert_eq!(reply["error"]["code"], "Unavailable");
        assert_eq!(reply["error"]["retryable"], true);
    }
    assert!(!dir.path().join(".swarmit/config.json").exists());
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn login_verifies_access_then_switches_the_default_only_on_success() {
    let (master, auth, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let config = home.join(".swarmit/config.json");
    let source = support::identity(home, "owner");
    let pin = support::credential("host");
    let login = |project: &str| {
        let mut cmd = app(home);
        cmd.args(["login", "--project", project]);
        cmd
    };

    failure(
        login("survey").args(["--master", &live.endpoint]),
        "--host-key",
    )
    .await;
    assert!(!config.exists());
    let receipt = json(
        login("survey")
            .args([
                "--master",
                &live.endpoint,
                "--host-key",
                pin.sha256(),
                "--identity",
            ])
            .arg(&source),
    )
    .await;
    assert_eq!(receipt, json!({"master":live.endpoint,"project":"survey"}));
    let original = fs::read_to_string(&config).unwrap();
    assert!(!original.contains("test-owner"));
    let saved: Value = serde_json::from_str(&original).unwrap();
    assert_eq!(saved["identity"], json!(source));
    assert_eq!(saved["host_key"], pin.sha256());
    assert!(!original.contains("PRIVATE KEY"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [
            &config,
            &home.join(".swarmit/id_ed25519"),
            &home.join(".swarmit"),
        ] {
            assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o077, 0);
        }
    }
    assert_eq!(json(app(home).arg("status")).await["project_id"], "survey");

    let error = failure(login("library").arg("--json"), "PermissionDenied").await;
    assert_eq!(
        serde_json::from_str::<Value>(&error).unwrap()["error"]["code"],
        "PermissionDenied"
    );
    assert_eq!(fs::read_to_string(&config).unwrap(), original);
    let mut access: Value = serde_json::from_slice(&support::config("admin")).unwrap();
    access["principals"][0]["grants"]
        .as_array_mut()
        .unwrap()
        .push(json!({"project_id":"library","role":"member"}));
    auth.replace(&serde_json::to_vec(&access).unwrap()).unwrap();

    assert_eq!(
        json(app(home).args(["status", "--project", "library"])).await["project_id"],
        "library"
    );
    assert_eq!(fs::read_to_string(&config).unwrap(), original);
    assert!(success(&mut login("library")).await.contains("library"));
    assert_eq!(json(app(home).arg("status")).await["project_id"], "library");
    assert_eq!(
        json(app(home).args(["artifact", "list"])).await["project_id"],
        "library"
    );
    failure(app(home).args(["task", "failures"]), "PermissionDenied").await;
    json(app(home).args(["task", "failures", "--project", "survey"])).await;
    assert_eq!(json(app(home).arg("status")).await["project_id"], "library");
    assert!(source.exists());
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn changing_masters_requires_fresh_credentials_and_cannot_damage_a_working_login() {
    let (master, _, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let first = grpc::Running::start(master.clone()).await;
    let second = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    for who in ["owner", "member", "unknown"] {
        support::identity(home, who);
    }
    let pin = support::credential("host");
    let login = |address: &str| {
        let mut cmd = app(home);
        cmd.args(["login", "--master", address, "--project", "survey"]);
        cmd
    };
    let config = home.join(".swarmit/config.json");
    let verify = |address: &str, who: &str| {
        let mut cmd = login(address);
        cmd.args(["--host-key", pin.sha256(), "--identity", who]);
        cmd
    };
    failure(
        &mut verify(&first.endpoint, "id-unknown"),
        "SSH authentication rejected",
    )
    .await;
    assert!(!config.exists());
    json(&mut verify(&first.endpoint, "id-owner")).await;
    let previous = fs::read(&config).unwrap();
    failure(&mut login(&second.endpoint), "--host-key").await;
    failure(
        app(home).args(["status", "--master", &second.endpoint]),
        "a different Master",
    )
    .await;
    failure(
        &mut verify(&second.endpoint, "id-unknown"),
        "SSH authentication rejected",
    )
    .await;
    failure(
        login(&first.endpoint).args(["--host-key", support::credential("wrong").sha256()]),
        "host key mismatch",
    )
    .await;
    assert_eq!(fs::read(&config).unwrap(), previous);
    json(app(home).args(["task", "failures"])).await;
    let saved = json(&mut verify(&second.endpoint, "id-member")).await;
    assert_eq!(saved["master"], second.endpoint);
    first.close().await;
    json(app(home).arg("status")).await;
    failure(app(home).args(["task", "failures"]), "PermissionDenied").await;
    assert_eq!(
        swarmit::ssh::read_key(&home.join("id-owner"))
            .unwrap()
            .public_key(),
        support::key("owner").public_key()
    );
    second.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn cli_ignores_connection_environment_even_without_a_saved_login() {
    let (master, _, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    support::identity(home, "owner");
    let legacy = || {
        let mut cmd = app(home);
        cmd.env("SWARMIT_MASTER", &live.endpoint)
            .env("SWARMIT_PROJECT", "survey")
            .env("SWARMIT_TOKEN_FILE", "owner");
        cmd
    };
    failure(legacy().arg("status"), "swarmit login").await;
    failure(
        legacy().args(["token", "digest"]),
        "unrecognized subcommand",
    )
    .await;
    fs::write(
        home.join("slave.json"),
        json!({"worker":{"program":"unused"}}).to_string(),
    )
    .unwrap();
    failure(
        legacy().args(["slave", "--config", "slave.json"]),
        "missing field `project`",
    )
    .await;
    failure(
        legacy().args([
            "artifact",
            "import-file",
            "a",
            "--source",
            "a",
            "--shared",
            ".",
        ]),
        "--project",
    )
    .await;
    let cmd = || {
        let mut cmd = legacy();
        cmd.env("SWARMIT_MASTER", "invalid")
            .env("SWARMIT_PROJECT", "unknown")
            .env("SWARMIT_TOKEN_FILE", "missing")
            .env("SWARMIT_CA_CERT", "missing")
            .env("SWARMIT_RESPONSE_BYTES", "invalid");
        cmd
    };
    json(cmd().args([
        "login",
        "--master",
        &live.endpoint,
        "--project",
        "survey",
        "--host-key",
        support::credential("host").sha256(),
        "--identity",
        "id-owner",
    ]))
    .await;
    assert_eq!(json(cmd().arg("status")).await["project_id"], "survey");
    fs::write(
        home.join("slave.json"),
        json!({"worker":{"program":"unused"},"project":"survey"}).to_string(),
    )
    .unwrap();
    failure(
        legacy().args(["slave", "--config", "slave.json"]),
        "missing field `host_key`",
    )
    .await;
    live.close().await;
    thread.shutdown().await.unwrap();
}

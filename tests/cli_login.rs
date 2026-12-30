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
async fn login_verifies_access_then_switches_the_default_only_on_success() {
    let (master, auth, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let config = home.join(".swarmit/config.json");
    let source = home.join("original.swarmit-token");
    fs::write(&source, "test-owner\n").unwrap();
    let login = |project: &str| {
        let mut cmd = app(home);
        cmd.args(["login", "--project", project]);
        cmd
    };

    failure(&mut login("survey"), "--token-file").await;
    let receipt = json(
        login("survey")
            .args(["--master", &live.endpoint, "--token-file"])
            .arg(&source),
    )
    .await;
    assert_eq!(receipt, json!({"master":live.endpoint,"project":"survey"}));
    let original = fs::read_to_string(&config).unwrap();
    assert!(!original.contains("test-owner"));
    let saved: Value = serde_json::from_str(&original).unwrap();
    let copy = home
        .join(".swarmit")
        .join(saved["token_file"].as_str().unwrap());
    assert_ne!(copy, source);
    assert_eq!(fs::read(&source).unwrap(), fs::read(&copy).unwrap());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [&config, &copy, &home.join(".swarmit/credentials")] {
            assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o077, 0);
        }
    }
    fs::remove_file(&source).unwrap();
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
    assert!(copy.exists());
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
    let root = home.join(".swarmit");
    let original = home.join("owner");
    fs::write(&original, "test-owner").unwrap();
    fs::write(home.join("member"), "test-member").unwrap();
    fs::write(home.join("bad"), "never-print-this-token").unwrap();
    let login = |master: &str| {
        let mut cmd = app(home);
        cmd.args(["login", "--project", "survey", "--master", master]);
        cmd
    };
    let rejected = failure(
        login(&first.endpoint).args(["--token-file", "bad"]),
        "Unauthenticated",
    )
    .await;
    assert!(!rejected.contains("never-print-this-token"));
    assert!(!root.exists());
    json(login(&first.endpoint).args(["--token-file", "owner"])).await;
    let previous = fs::read_to_string(root.join("config.json")).unwrap();

    failure(&mut login(&second.endpoint), "--token-file").await;
    failure(
        app(home).args(["status", "--master", &second.endpoint]),
        "--token-file",
    )
    .await;
    failure(
        login(&second.endpoint).args(["--token-file", "bad"]),
        "Unauthenticated",
    )
    .await;
    json(app(home).args([
        "status",
        "--master",
        &second.endpoint,
        "--project",
        "survey",
        "--token-file",
        "member",
    ]))
    .await;
    assert_eq!(
        fs::read_to_string(root.join("config.json")).unwrap(),
        previous
    );
    json(app(home).args(["task", "failures"])).await;

    let saved = json(login(&second.endpoint).args(["--token-file", "member"])).await;
    assert_eq!(saved["master"], second.endpoint);
    first.close().await;
    json(app(home).arg("status")).await;
    failure(app(home).args(["task", "failures"]), "PermissionDenied").await;
    assert_eq!(fs::read_to_string(original).unwrap(), "test-owner");
    assert_eq!(fs::read_dir(root.join("credentials")).unwrap().count(), 1);
    second.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn cli_ignores_connection_environment_even_without_a_saved_login() {
    let (master, _, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    fs::write(home.join("owner"), "test-owner").unwrap();
    let legacy = || {
        let mut cmd = app(home);
        cmd.env("SWARMIT_MASTER", &live.endpoint)
            .env("SWARMIT_PROJECT", "survey")
            .env("SWARMIT_TOKEN_FILE", "owner");
        cmd
    };
    failure(legacy().arg("status"), "swarmit login").await;
    failure(legacy().args(["token", "digest"]), "--token-file").await;
    fs::write(
        home.join("slave.json"),
        json!({"worker":{"program":"unused"},"token_file":"owner"}).to_string(),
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
        "--token-file",
        "owner",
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
        "missing field `token_file`",
    )
    .await;
    live.close().await;
    thread.shutdown().await.unwrap();
}

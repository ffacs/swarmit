#[path = "common/cli.rs"]
mod cli;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use cli::*;
use master::Home;
use serde_json::json;
use std::fs;
use swarmit::artifact::Shared;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn the_check_verifies_project_and_storage_without_opening_a_live_database() {
    let home = Home::new();
    let mut cfg = home.settings();
    let summary = success(&mut home.command("check", &cfg)).await;
    assert!(
        summary.contains("projects 1")
            && summary.contains("artifacts 0")
            && summary.contains("127.0.0.1:7331")
            && summary.contains("Web enabled")
    );
    assert!(!home.state().exists());

    let mount = home.config().join("volume");
    fs::create_dir(&mount).unwrap();
    let storage = Shared::open(&mount).unwrap();
    let source = home.root().join("raw.csv");
    fs::write(&source, "survey").unwrap();
    let dataset = storage
        .import_file("survey", "raw", &source, &CancellationToken::new())
        .unwrap();
    cfg["projects"][0]["artifacts"] = json!([dataset,{"id":"brief","kind":"file"}]);
    failure(&mut home.command("check", &cfg), "shared directory").await;
    cfg["shared"] = json!("volume");
    cfg["ssh"] = json!("[::1]:0");
    let mut other = home.settings()["projects"][0].clone();
    other["id"] = json!("library");
    cfg["projects"].as_array_mut().unwrap().push(other);
    fs::create_dir(home.state()).unwrap();
    fs::write(home.state().join("master.db"), b"untouched").unwrap();
    let summary = success(&mut home.command("check", &cfg)).await;
    assert!(
        summary.contains("projects 2")
            && summary.contains("artifacts 2")
            && summary.contains("[::1]:0")
    );
    assert_eq!(
        fs::read(home.state().join("master.db")).unwrap(),
        b"untouched"
    );
    assert_eq!(fs::read_dir(home.state()).unwrap().count(), 1);
    cfg["projects"][1]["artifacts"] = json!([dataset]);
    failure(
        &mut home.command("check", &cfg),
        "invalid project artifacts",
    )
    .await;
    cfg["projects"][1]["artifacts"] = json!([]);
    cfg["projects"][0]["artifacts"] = json!([dataset, dataset]);
    failure(
        &mut home.command("check", &cfg),
        "invalid project artifacts",
    )
    .await;
    cfg["projects"][0]["artifacts"] = json!([dataset]);
    cfg["projects"][0]["artifacts"][0]["revision"] = json!("0".repeat(64));
    failure(
        &mut home.command("check", &cfg),
        "invalid project artifacts",
    )
    .await;
    cfg["projects"][0]["artifacts"][0]["id"] = json!("raw\n\u{1b}[31m");
    let err = failure(
        &mut home.command("check", &cfg),
        "invalid project artifacts",
    )
    .await;
    assert!(err.contains(r"raw\n\u{1b}[31m"));
    assert!(!err.contains('\u{1b}'));
}

#[cfg(unix)]
#[tokio::test]
async fn a_missing_parent_can_be_created_but_a_dangling_link_cannot() {
    let home = Home::new();
    let mut cfg = home.settings();
    cfg["state_dir"] = json!("later/child");
    success(&mut home.command("check", &cfg)).await;
    std::os::unix::fs::symlink("missing", home.config().join("later")).unwrap();
    failure(&mut home.command("check", &cfg), "state_dir").await;
    cfg["state_dir"] = json!("later");
    failure(&mut home.command("check", &cfg), "state_dir").await;
}

#[tokio::test]
async fn network_storage_and_clock_settings_fail_fast() {
    let home = Home::new();
    for (key, value, message) in [
        ("grpc", json!("0.0.0.0:7331"), "grpc"),
        ("ssh", json!("bad"), "invalid"),
        ("web", json!("127.0.0.1:7330"), "invalid"),
        ("tls", json!({}), "tls"),
        ("response_bytes", json!(1023), "response_bytes"),
        (
            "max_attachment_bytes",
            json!(u64::MAX),
            "max_attachment_bytes",
        ),
        ("lease_ms", json!(i64::MAX), "lease_ms"),
        ("lease_ms", json!(i64::MAX / 2), "lease_ms"),
        ("lease_ms", json!(0), "lease_ms"),
        ("lease_ms", json!(1), "lease_ms"),
        ("max_attempts", json!(0), "max_attempts"),
        ("shared", json!(""), "shared directory"),
        ("shared", json!("missing"), "shared directory"),
        ("state_dir", json!(""), "state_dir"),
        ("state_dir", json!("authorized_keys"), "state_dir"),
        ("authorized_keys", json!("."), "authorized_keys"),
        ("acess_file", json!("authorized_keys"), "acess_file"),
        ("projects", json!([]), "at least one project"),
    ] {
        let mut cfg = home.settings();
        cfg[key] = value;
        failure(&mut home.command("check", &cfg), message).await;
    }
    assert!(!home.state().exists());
}

#[tokio::test]
async fn access_errors_do_not_expose_principals_or_token_fields() {
    let home = Home::new();
    let access = home.config().join("authorized_keys");
    let cfg = home.settings();
    fs::write(
        &access,
        br#"{"principals":[{"id":"user-321","token_sha256":"private-text","grants":[]}]}"#,
    )
    .unwrap();
    let message = failure(&mut home.command("check", &cfg), "invalid authorized_keys").await;
    assert!(!message.contains("user-321") && !message.contains("private-text"));
    fs::write(&access, support::keys(&["owner"])).unwrap();
    let mut cfg = cfg;
    cfg["projects"][0]["id"] = json!("other");
    success(&mut home.command("check", &cfg)).await;
    assert!(!home.state().exists());
}

#[tokio::test]
async fn malformed_nested_records_and_invalid_processes_fail_before_startup() {
    let home = Home::new();
    let mut cfg = home.settings();
    let agent = std::env::current_exe().unwrap();
    cfg["projects"] = json!([cfg["projects"][0], cfg["projects"][0]]);
    failure(&mut home.command("check", &cfg), "unique").await;
    for (key, value, message) in [
        ("id", json!(" "), "nonblank"),
        ("maintenance_ms", json!(0), "maintenance_ms"),
        ("maintenance_ms", json!(u64::MAX), "maintenance_ms"),
        ("planner", json!({"program":agent}), "unknown field"),
        ("maintainer", json!({"program":"./missing"}), "Maintainer"),
        (
            "maintainer",
            json!({"program":agent,"timeout_ms":0}),
            "Maintainer",
        ),
        (
            "maintainer",
            json!({"program":agent,"env":["name=value"]}),
            "Maintainer",
        ),
        (
            "maintainer",
            json!([agent, [], [], 1000, 100]),
            "invalid configuration",
        ),
        (
            "artifacts",
            json!([["a", "file", null, null]]),
            "invalid configuration",
        ),
        (
            "artifacts",
            json!([{"id":"raw","kind":"file","source":"missing"}]),
            "invalid configuration",
        ),
    ] {
        let mut cfg = home.settings();
        cfg["projects"][0][key] = value;
        failure(&mut home.command("check", &cfg), message).await;
    }
    assert!(!home.state().exists());
}

#[cfg(unix)]
#[tokio::test]
async fn relative_executables_are_resolved_but_never_invoked() {
    use std::os::unix::fs::PermissionsExt;
    let home = Home::new();
    let path = home.config().join("my maintainer");
    fs::write(&path, b"#!/bin/sh\ntouch \"$1\"\n").unwrap();
    let marker = home.root().join("started");
    let mut cfg = home.settings();
    cfg["projects"][0]["maintainer"] = json!({"program":"./my maintainer","args":[marker]});
    failure(&mut home.command("check", &cfg), "not executable").await;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    success(&mut home.command("check", &cfg)).await;
    assert!(!marker.exists());
    assert!(!home.state().exists());
}

#[tokio::test]
async fn check_json_emits_structured_success_and_error_objects() {
    let home = Home::new();
    let mut cfg = home.settings();
    let ok = json(&mut home.command("check", &cfg)).await;
    assert_eq!(ok["valid"], true);
    assert_eq!(ok["projects"], 1);
    assert_eq!(ok["project_ids"], json!(["survey"]));
    assert_eq!(ok["artifacts"], 0);
    assert_eq!(ok["ssh"], "127.0.0.1:7331");
    assert_eq!(ok["web"], true);

    cfg["ssh"] = json!("0.0.0.0:7331");
    success(&mut home.command("check", &cfg)).await;
    cfg["authorized_keys"] = json!("");
    let failed = output(home.command("check", &cfg).arg("--json")).await;
    assert!(!failed.status.success());
    assert!(failed.stdout.is_empty());
    let err: serde_json::Value = serde_json::from_slice(&failed.stderr).unwrap();
    assert_eq!(err["error"]["code"], "CLI_ERROR");
    assert_eq!(err["error"]["retryable"], false);
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("authorized_keys")
    );
}

#[tokio::test]
async fn access_policy_supports_per_project_roles_with_public_key_or_fingerprint() {
    let home = Home::new();
    let policy_path = home.config().join("access.json");
    let owner_pub = support::key("owner").public_key().to_openssh().unwrap();
    let policy = json!({
        "principals": [
            {
                "id": "owner",
                "public_key": owner_pub,
                "grants": [{"project_id": "survey", "role": "admin"}]
            },
            {
                "id": "reader",
                "key_sha256": support::credential("member").sha256(),
                "grants": [{"project_id": "survey", "role": "member"}]
            },
            {
                "id": "runner",
                "key_sha256": support::credential("worker").sha256(),
                "grants": [{"project_id": "survey", "role": "slave"}]
            }
        ]
    });
    fs::write(&policy_path, policy.to_string()).unwrap();

    // Configuring both authorized_keys and access_policy is rejected.
    let mut both = home.settings();
    both["access_policy"] = json!("access.json");
    failure(
        &mut home.command("check", &both),
        "exactly one of authorized_keys or access_policy",
    )
    .await;

    // Configuring neither is rejected.
    let mut neither = home.settings();
    neither.as_object_mut().unwrap().remove("authorized_keys");
    failure(
        &mut home.command("check", &neither),
        "exactly one of authorized_keys or access_policy",
    )
    .await;

    // Valid access_policy passes check.
    let mut cfg = neither;
    cfg["access_policy"] = json!("access.json");
    let ok = json(&mut home.command("check", &cfg)).await;
    assert_eq!(ok["valid"], true);

    // Specifying both key_sha256 and public_key on one principal is rejected.
    let invalid = json!({
        "principals": [{
            "id": "bad",
            "public_key": owner_pub,
            "key_sha256": support::credential("owner").sha256(),
            "grants": [{"project_id": "survey", "role": "admin"}]
        }]
    });
    fs::write(&policy_path, invalid.to_string()).unwrap();
    failure(&mut home.command("check", &cfg), "invalid access_policy").await;
}

#[tokio::test]
async fn init_bootstraps_valid_master_rbac_and_slave_configs() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("workspace");
    let created = json(app(dir.path()).args([
        "init",
        "--dir",
        target.to_str().unwrap(),
        "--project",
        "alpha",
        "--backend",
        "codex",
        "--concurrency",
        "3",
    ]))
    .await;
    assert_eq!(created["project"], "alpha");
    assert_eq!(created["backend"], "codex");
    assert!(created["host_key"].as_str().unwrap().starts_with("SHA256:"));

    // The generated master.json + access.json must pass `swarmit check --json` immediately.
    let master_cfg = created["master_config"].as_str().unwrap();
    let checked = json(app(dir.path()).args(["check", "--config", master_cfg])).await;
    assert_eq!(checked["valid"], true);
    assert_eq!(checked["project_ids"], json!(["alpha"]));

    // Re-running init without --force refuses to clobber existing configs.
    failure(
        app(dir.path()).args(["init", "--dir", target.to_str().unwrap()]),
        "already exists",
    )
    .await;

    // Generated slave.json has git_metadata, concurrency, stage_ignore, and env passthrough wired.
    let slave_cfg: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(created["slave_config"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(slave_cfg["project"], "alpha");
    assert_eq!(slave_cfg["concurrency"], 3);
    assert_eq!(slave_cfg["git_metadata"], true);
    assert_eq!(slave_cfg["worker"]["inherit_common_env"], true);
    assert_eq!(
        slave_cfg["worker"]["env_prefixes"],
        json!(["OPENAI_", "CODEX_"])
    );
}

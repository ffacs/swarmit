#![cfg(unix)]
#[path = "common/cli.rs"]
mod cli;
#[path = "common/daemon.rs"]
mod daemon;
#[path = "common/master.rs"]
mod master;
#[path = "common/service.rs"]
mod support;

use cli::{failure, json, output};
use daemon::{Running, config, process};
use master::Home;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use swarmit::{
    artifact::Shared,
    rpc::{
        ClaimTaskRequest, PlanningState, RenewLeaseRequest, TaskState,
        claim_task_response::Result as Poll,
    },
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn real_processes_plan_pass_files_and_complete_while_the_timer_runs() {
    let home = Home::new();
    let mut cfg = config(&home);
    let project = &mut cfg["projects"][0];
    let timer = home.root().join("maintained");
    let track_timer = |project: &mut serde_json::Value, path: &std::path::Path| {
        project["maintenance_ms"] = json!(250);
        project["maintainer"] =
            process(r#"cat >/dev/null; echo yes > "$1"; echo '{"operations":[]}'"#);
        project["maintainer"]["args"]
            .as_array_mut()
            .unwrap()
            .push(json!(path));
    };
    track_timer(project, &timer);
    project["planner"] = process(
        r#"cat >/dev/null
echo '{"tasks":[{"id":"make","depends_on":[],"payload":"make"},{"id":"read","depends_on":["make"],"payload":"read"}]}'"#,
    );
    let mut other = config(&home)["projects"][0].clone();
    other["id"] = json!("library");
    let library_timer = home.root().join("other-maintained");
    track_timer(&mut other, &library_timer);
    cfg["projects"].as_array_mut().unwrap().push(other);
    let mut access: serde_json::Value = serde_json::from_slice(&support::config("admin")).unwrap();
    access["principals"][0]["grants"]
        .as_array_mut()
        .unwrap()
        .push(json!({"project_id":"library","role":"admin"}));
    fs::write(home.config().join("access.json"), access.to_string()).unwrap();
    let live = Running::start(&home, &cfg).await;
    assert_eq!(live.ready["projects"], 2);
    let library = json(live.cli(&home, "owner").args([
        "requirement",
        "submit",
        "--project",
        "library",
        "--goal",
        "Index",
    ]))
    .await;
    let submitted =
        json(
            live.cli(&home, "member")
                .args(["requirement", "submit", "--goal", "Report"]),
        )
        .await;
    let plan = live.until(|s| s.tasks.len() == 2).await;
    assert_eq!(plan.requirements.len(), 1);
    let current = plan.requirements[0].current.as_ref().unwrap();
    assert_eq!(current.state(), PlanningState::Planned);
    assert_eq!(
        submitted["requirement_id"],
        plan.requirements[0].requirement_id
    );
    assert_eq!(current.active_task_ids.len(), 2);
    assert!(!plan.project_complete);
    let worker = process(
        r#"set -e
cat > request
if grep -q '"payload":"make"' request; then
    printf 'verified' > report
    echo '{"outcome":"SUCCESS","outputs":42,"files":["report"]}'
else
    test "$(cat inputs-*/*/*)" = verified
    echo '{"outcome":"SUCCESS","outputs":{"read":true}}'
fi"#,
    );
    fs::write(
        home.root().join("worker.json"),
        json!({"worker":worker}).to_string(),
    )
    .unwrap();
    let child = output(
        live.cli(&home, "worker")
            .args(["slave", "--config", "worker.json"]),
    )
    .await;
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let finished = live.until(|s| s.project_complete).await;
    assert!(finished.tasks.iter().all(|t| t.status() == TaskState::Done));
    timeout(Duration::from_secs(5), async {
        while !timer.is_file() || !library_timer.is_file() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let status = live.until_in("library", |s| s.project_complete).await;
    assert_eq!(status.requirements.len(), 1);
    assert_eq!(
        status.requirements[0].requirement_id,
        library["requirement_id"]
    );
    assert_eq!(
        status.requirements[0].current.as_ref().unwrap().state(),
        PlanningState::Planned
    );
    assert!(status.tasks.is_empty());
    live.shutdown().await;
    assert_eq!(
        fs::metadata(home.state()).unwrap().permissions().mode() & 0o077,
        0
    );
    assert_eq!(
        fs::metadata(home.state().join("master.db"))
            .unwrap()
            .permissions()
            .mode()
            & 0o077,
        0
    );
    let live = Running::start(&home, &cfg).await;
    let recovered = live.until(|s| s.project_complete).await;
    assert_eq!(finished.tasks, recovered.tasks);
    live.shutdown().await;
}

#[tokio::test]
async fn exclusive_ownership_protects_a_live_planner_and_shutdown_reaps_it() {
    let home = Home::new();
    let mut cfg = config(&home);
    let file = home.root().join("planner");
    let mut held = process(r#"cat >/dev/null; echo $$ > "$1"; exec sleep 45"#);
    held["args"].as_array_mut().unwrap().push(json!(file));
    cfg["projects"][0]["planner"] = held;
    let live = Running::start(&home, &cfg).await;
    let args = [
        "requirement",
        "submit",
        "--goal",
        "report",
        "--request-id",
        "original",
    ];
    let saved = json(live.cli(&home, "member").args(args)).await;
    let pid = timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(s) = fs::read_to_string(&file)
                && let Ok(pid) = s.trim().parse::<i32>()
            {
                break pid;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(pid > 0);
    failure(&mut home.command("master", &cfg), "another Master").await;
    let active = live.status().await;
    assert_eq!(
        active.requirements[0].current.as_ref().unwrap().state(),
        PlanningState::Planning
    );
    live.shutdown().await;
    // SAFETY: signal zero checks for existence without sending a signal.
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
    let live = Running::start(&home, &config(&home)).await;
    assert_eq!(json(live.cli(&home, "member").args(args)).await, saved);
    let done = live.until(|s| s.project_complete).await;
    assert_eq!(done.requirements.len(), 1);
    assert_eq!(
        done.requirements[0].current.as_ref().unwrap().state(),
        PlanningState::Planned
    );
    live.shutdown().await;
}

#[tokio::test]
async fn crash_recovery_replays_the_committed_renewal_and_lease() {
    let home = Home::new();
    let cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    let created = json(
        live.cli(&home, "owner")
            .args(["task", "add", "--payload", "true"]),
    )
    .await;
    let claim = || {
        support::request(
            "worker",
            ClaimTaskRequest {
                project_id: "survey".into(),
                request_id: "claim".into(),
            },
        )
    };
    let mut rpc = live.rpc().await;
    let Poll::Assigned(first) = rpc
        .claim_task(claim())
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(created["task_id"], first.task_id);
    let renew = || {
        support::request(
            "worker",
            RenewLeaseRequest {
                project_id: "survey".into(),
                request_id: "renew".into(),
                task_id: first.task_id.clone(),
                lease_id: first.lease_id.clone(),
            },
        )
    };
    sleep(Duration::from_millis(5)).await;
    let expiry = rpc
        .renew_lease(renew())
        .await
        .unwrap()
        .into_inner()
        .expires_at;
    assert!(expiry > first.expires_at);
    live.crash().await;
    let live = Running::start(&home, &cfg).await;
    let mut rpc = live.rpc().await;
    let Poll::Assigned(resumed) = rpc
        .claim_task(claim())
        .await
        .unwrap()
        .into_inner()
        .result
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(first.lease_id, resumed.lease_id);
    assert_eq!(resumed.expires_at, expiry);
    assert_eq!(
        rpc.renew_lease(renew())
            .await
            .unwrap()
            .into_inner()
            .expires_at,
        expiry
    );
    live.shutdown().await;
}

#[tokio::test]
async fn missing_revisions_stop_recovery_even_when_the_mount_is_removed_from_config() {
    let home = Home::new();
    let mut cfg = config(&home);
    let source = home.root().join("data.csv");
    fs::write(&source, b"input").unwrap();
    let mount = home.config().join("volume");
    fs::create_dir(&mount).unwrap();
    let file = Shared::open(&mount)
        .unwrap()
        .import_file("survey", "raw", &source, &CancellationToken::new())
        .unwrap();
    let path = url::Url::parse(file.uri.as_deref().unwrap())
        .unwrap()
        .to_file_path()
        .unwrap();
    cfg["shared"] = json!("volume");
    cfg["projects"][0]["artifacts"] = json!([file]);
    Running::start(&home, &cfg).await.shutdown().await;
    let saved = home.root().join("saved");
    fs::rename(&path, &saved).unwrap();
    let message = failure(&mut home.command("master", &cfg), "survey/raw").await;
    assert!(!message.contains("Master ready"));
    fs::rename(saved, path).unwrap();
    failure(&mut home.command("master", &config(&home)), "survey/raw").await;
    Running::start(&home, &cfg).await.shutdown().await;
}

#[tokio::test]
async fn shutdown_does_not_wait_for_an_idle_upload_header() {
    let home = Home::new();
    let cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    let mut rpc = live.rpc().await;
    let mut upload = tokio::spawn(async move {
        let body = tokio_stream::pending::<swarmit::rpc::UploadAttachmentRequest>();
        rpc.upload_attachment(support::request("worker", body))
            .await
    });
    assert!(
        timeout(Duration::from_millis(200), &mut upload)
            .await
            .is_err()
    );
    live.shutdown().await;
    assert!(
        timeout(Duration::from_secs(5), upload)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    Running::start(&home, &cfg).await.shutdown().await;
}

#[tokio::test]
async fn a_busy_listener_or_aliased_database_does_not_mutate_state() {
    let home = Home::new();
    let mut cfg = config(&home);
    let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg["grpc"] = json!(busy.local_addr().unwrap());
    failure(
        &mut home.command("master", &cfg),
        "cannot bind gRPC listener",
    )
    .await;
    assert!(!home.state().exists());
    fs::create_dir(home.state()).unwrap();
    let file = home.root().join("existing");
    fs::write(&file, b"protected").unwrap();
    std::os::unix::fs::symlink(&file, home.state().join("master.db")).unwrap();
    failure(
        &mut home.command("master", &config(&home)),
        "regular Master state file",
    )
    .await;
    assert_eq!(fs::read(&file).unwrap(), b"protected");
}

#[tokio::test]
async fn a_wrong_mount_cannot_permanently_register_new_sources() {
    let home = Home::new();
    let source = home.root().join("input");
    fs::write(&source, b"input").unwrap();
    let settings = |name: &str, id: &str| {
        let root = home.config().join(name);
        fs::create_dir(&root).unwrap();
        let seed = Shared::open(root)
            .unwrap()
            .import_file("survey", id, &source, &CancellationToken::new())
            .unwrap();
        let mut cfg = config(&home);
        cfg["shared"] = json!(name);
        cfg["projects"][0]["artifacts"] = json!([seed]);
        cfg
    };
    let original = settings("original", "a");
    let wrong = settings("wrong", "b");
    Running::start(&home, &original).await.shutdown().await;
    failure(&mut home.command("master", &wrong), "survey/a").await;
    Running::start(&home, &original).await.shutdown().await;
}

#[tokio::test]
async fn even_an_unpublished_file_needs_its_mount_on_restart() {
    let home = Home::new();
    let mut cfg = config(&home);
    fs::create_dir(home.config().join("volume")).unwrap();
    cfg["shared"] = json!("volume");
    cfg["projects"][0]["artifacts"] = json!([{"id":"brief","kind":"file"}]);
    let live = Running::start(&home, &cfg).await;
    let task = json(live.cli(&home, "owner").args([
        "task",
        "add",
        "--payload",
        "true",
        "--grant",
        r#"{"id":"brief","access":"write"}"#,
    ]))
    .await;
    live.shutdown().await;
    failure(&mut home.command("master", &config(&home)), "survey/brief").await;
    cfg["projects"][0]["artifacts"] = json!([]);
    let live = Running::start(&home, &cfg).await;
    assert_eq!(task["task_id"], live.status().await.tasks[0].task_id);
    live.shutdown().await;
}

#[tokio::test]
async fn a_missing_or_truncated_database_cannot_reset_a_previous_master() {
    let home = Home::new();
    let cfg = config(&home);
    let live = Running::start(&home, &cfg).await;
    let task = json(
        live.cli(&home, "owner")
            .args(["task", "add", "--payload", "true"]),
    )
    .await;
    live.shutdown().await;
    let db = home.state().join("master.db");
    let saved = home.root().join("saved");
    fs::rename(&db, &saved).unwrap();
    failure(
        &mut home.command("master", &cfg),
        "missing or empty database",
    )
    .await;
    assert!(!db.exists());
    fs::write(&db, b"").unwrap();
    failure(
        &mut home.command("master", &cfg),
        "missing or empty database",
    )
    .await;
    assert_eq!(fs::metadata(&db).unwrap().len(), 0);
    fs::rename(saved, db).unwrap();
    let live = Running::start(&home, &cfg).await;
    assert_eq!(task["task_id"], live.status().await.tasks[0].task_id);
    live.shutdown().await;
}

#[tokio::test]
async fn every_persisted_project_requires_a_planner_and_a_maintenance_timer() {
    let home = Home::new();
    let mut cfg = config(&home);
    let mut other = cfg["projects"][0].clone();
    other["id"] = json!("library");
    cfg["projects"].as_array_mut().unwrap().push(other);
    Running::start(&home, &cfg).await.shutdown().await;
    let mut wrong = cfg.clone();
    wrong["projects"][1]["id"] = json!("typo");
    failure(
        &mut home.command("master", &wrong),
        "omits existing project library",
    )
    .await;
    Running::start(&home, &cfg).await.shutdown().await;
}

#[tokio::test]
async fn attachment_recovery_must_succeed_before_enrolling_more_projects() {
    for legacy in [false, true] {
        let home = Home::new();
        let mut cfg = config(&home);
        fs::create_dir(home.config().join("volume")).unwrap();
        cfg["shared"] = json!("volume");
        cfg["projects"][0]["artifacts"] = json!([{"id":"a","kind":"file"}]);
        Running::start(&home, &cfg).await.shutdown().await;
        let db = home.state().join("master.db");
        if legacy {
            rusqlite::Connection::open(&db)
                .unwrap()
                .execute_batch(
                    "DROP TABLE attempt_snapshots;
             DROP TABLE integration_snapshots;
             DROP VIEW current_artifacts;
             DROP TABLE artifact_sources;
             PRAGMA user_version=0;",
                )
                .unwrap();
        }
        let dir = fs::read_dir(home.state().join("attachments"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let saved = home.root().join("saved");
        fs::rename(&dir, &saved).unwrap();
        fs::write(&dir, b"offline").unwrap();
        let mut changed = cfg.clone();
        changed["projects"][0]["artifacts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"b","kind":"file"}));
        let mut other = changed["projects"][0].clone();
        other["id"] = json!("other");
        changed["projects"].as_array_mut().unwrap().push(other);
        failure(
            &mut home.command("master", &changed),
            "attachment store is incomplete",
        )
        .await;
        fs::remove_file(&dir).unwrap();
        fs::rename(saved, dir).unwrap();
        Running::start(&home, &cfg).await.shutdown().await;
        let db = rusqlite::Connection::open(db).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM artifacts", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}

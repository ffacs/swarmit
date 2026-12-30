#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::*;
use serde_json::{Value, json};
use std::{fs, path::Path};
use swarmit::store::Store;
use tokio::process::Command;

fn slave(root: &Path, live: &grpc::Running, who: &str, config: Value) -> Command {
    slave_command(root, &live.endpoint, who, config)
}

#[tokio::test]
async fn slave_only_accepts_connection_settings_in_the_config_file() {
    let dir = tempfile::tempdir().unwrap();
    for option in [
        "--master",
        "--project",
        "--token-file",
        "--ca-cert",
        "--response-bytes",
    ] {
        failure(
            app(dir.path()).args(["slave", "--config", "slave.json", option, "ignored"]),
            &format!("unexpected argument '{option}'"),
        )
        .await;
    }
}

#[tokio::test]
async fn bad_local_configuration_and_wrong_role_never_consume_an_attempt() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    writer
        .call(|s| Ok(common::add(s, "task", b"1", &[])))
        .await
        .unwrap();
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let program = std::env::current_exe().unwrap();
    for (config, message) in [
        (json!([{"program":program}]), "invalid configuration"),
        (
            json!({"worker":[program,[],[],5000,100]}),
            "invalid configuration",
        ),
        (json!({"worker":{"program":program},"scrtch":"."}), "scrtch"),
        (
            json!({"worker":{"program":program},"project":"  "}),
            "a project ID is required",
        ),
        (
            json!({"worker":{"program":program},"token_file":""}),
            "invalid token_file",
        ),
        (
            json!({"worker":{"program":program},"ca_cert":""}),
            "invalid ca_cert",
        ),
        (
            json!({"worker":{"program":program},"master":"http://example.com:7331"}),
            "use HTTPS for a remote Master",
        ),
        (
            json!({"worker":{"program":program},"response_bytes":1023}),
            "response_bytes must be at least 1024",
        ),
        (
            json!({"worker":{"program":program},"response_bytes":1024}),
            "ResourceExhausted",
        ),
        (json!({"worker":{"program":program,"timeot":2}}), "timeot"),
        (
            json!({"worker":{"program":program,"timeout_ms":0}}),
            "worker configuration",
        ),
        (json!({"worker":{"program":"./missing"}}), "not executable"),
        (
            json!({"worker":{"program":program},"scratch":""}),
            "scratch directory",
        ),
        (
            json!({"worker":{"program":program},"shared":""}),
            "shared storage",
        ),
        (
            json!({"worker":{"program":program},"scratch":"slave.json"}),
            "scratch directory",
        ),
        (
            json!({"worker":{"program":program},"shared":"missing"}),
            "shared storage",
        ),
    ] {
        failure(&mut slave(dir.path(), &live, "worker", config), message).await;
    }
    let rejected = failure(
        &mut slave(
            dir.path(),
            &live,
            "member",
            json!({"worker":{"program":program}}),
        ),
        "PermissionDenied",
    )
    .await;
    assert!(!rejected.contains("test-member"));
    let view = writer
        .call(|s| s.project_status(common::admin("read")))
        .await
        .unwrap();
    assert_eq!(view.tasks[0].node_version, 1);
    assert_eq!(view.tasks[0].status, swarmit::schedule::Status::Pending);
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn the_slave_runs_a_fresh_program_in_the_configured_directory_and_logs_receipts() {
    use std::os::unix::fs::PermissionsExt;
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let (first, last) = writer
        .call(|s| {
            let first = common::add(s, "one", br#"{"question":"private payload"}"#, &[]);
            let last = common::add(s, "two", b"false", &[&first]);
            Ok((first, last))
        })
        .await
        .unwrap();
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let scratch = root.join("config/workspace");
    fs::create_dir_all(&scratch).unwrap();
    let worker = root.join("config/worker");
    fs::write(
        &worker,
        r#"#!/bin/sh
set -eu
test -z "${SWARMIT_TOKEN_FILE+x}"
test -z "${SWARMIT_MASTER+x}"
test "$OPTION" = "literal value"
pwd >> "$1/paths"
cat > "$1/request"
printf '%s' '{"outcome":"SUCCESS","outputs":{"count":9007199254740993}}'
"#,
    )
    .unwrap();
    fs::set_permissions(&worker, fs::Permissions::from_mode(0o700)).unwrap();
    let config = json!({"worker":{"program":"./worker","args":[root],"env":["OPTION"]},"scratch":"workspace","shared":"."});
    let result = run_slave(
        slave(root, &live, "worker", config)
            .env("SWARMIT_TOKEN_FILE", "not-for-workers")
            .env("SWARMIT_MASTER", "not-for-workers")
            .env("OPTION", "literal value"),
    )
    .await;
    let logs = String::from_utf8(result.stderr).unwrap();
    assert!(result.status.success(), "{logs}");
    assert!(result.stdout.is_empty());
    assert!(!logs.contains("test-worker") && !logs.contains("private payload"));
    let events: Vec<Value> = logs
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let confirmed: Vec<_> = events
        .iter()
        .map(|e| &e["fields"])
        .filter(|f| f["message"] == "delivery confirmed")
        .collect();
    assert_eq!(confirmed.len(), 2, "{logs}");
    for (event, id) in confirmed.iter().zip([&first, &last]) {
        assert_eq!(&event["task_id"], id);
        assert_eq!(event["project_id"], "survey");
        assert!(event["lease_id"].is_string() && event["delivery_id"].is_string());
    }
    assert_eq!(
        events[events.len() - 2]["fields"]["message"],
        "project complete"
    );
    assert_eq!(events.last().unwrap()["fields"]["message"], "Slave stopped");
    let paths = fs::read_to_string(root.join("paths")).unwrap();
    let paths: Vec<_> = paths.lines().map(Path::new).collect();
    assert_eq!(paths.len(), 2);
    assert_ne!(paths[0], paths[1]);
    for path in paths {
        assert_eq!(path.parent().unwrap(), scratch.canonicalize().unwrap());
    }
    assert_eq!(fs::read_dir(scratch).unwrap().count(), 0);
    let request: Value = serde_json::from_slice(&fs::read(root.join("request")).unwrap()).unwrap();
    assert_eq!(request["role"], "worker");
    assert_eq!(
        request["context"]["inputs"][&first]["count"],
        9007199254740993_u64
    );
    assert!(
        writer
            .call(|s| s.project_status(common::admin("read")))
            .await
            .unwrap()
            .project_complete
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_reaps_the_active_worker_and_finishes_cleanup_without_delivery() {
    use std::{process::Stdio, time::Duration};
    use tokio::time::{sleep, timeout};
    let (master, _, writer, thread) =
        support::setup(|| Ok(common::Clock::default().open(":memory:"))).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let scratch = root.join("scratch");
    fs::create_dir(&scratch).unwrap();
    for signal in [libc::SIGTERM, libc::SIGINT] {
        writer
            .call(move |s| Ok(common::add(s, &signal.to_string(), b"true", &[])))
            .await
            .unwrap();
        let pid = root.join(format!("pid-{signal}"));
        let config = json!({"worker":{"program":"sh","args":["-c",r#"cat >/dev/null; echo $$ > "$1"; exec sleep 45"#,"worker",pid]},"scratch":scratch});
        let who = if signal == libc::SIGTERM {
            "worker"
        } else {
            "next"
        };
        let child = slave(root, &live, who, config)
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let worker_pid = timeout(Duration::from_secs(8), async {
            loop {
                if let Ok(value) = fs::read_to_string(&pid)
                    && let Ok(p) = value.trim().parse::<i32>()
                {
                    break p;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let slave_pid = child.id().unwrap() as i32;
        assert!(slave_pid > 0 && worker_pid > 0);
        // SAFETY: only this test's child receives a shutdown signal.
        assert_eq!(unsafe { libc::kill(slave_pid, signal) }, 0);
        let result = timeout(Duration::from_secs(8), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let logs = String::from_utf8(result.stderr).unwrap();
        let last: Value = serde_json::from_str(logs.lines().last().unwrap()).unwrap();
        assert!(result.status.success(), "{logs}");
        assert_eq!(last["fields"]["message"], "Slave stopped");
        assert_eq!(last["fields"]["project_id"], "survey");
        // SAFETY: signal zero only checks whether the Worker still exists.
        assert_eq!(unsafe { libc::kill(worker_pid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
        assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
        let view = writer
            .call(|s| s.project_status(common::admin("read")))
            .await
            .unwrap();
        assert!(
            view.tasks
                .iter()
                .all(|t| t.status == swarmit::schedule::Status::Running)
        );
    }
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_full_stderr_pipe_cannot_stop_shutdown() {
    use std::{process::Stdio, time::Duration};
    use tokio::{io::AsyncReadExt, time::timeout};
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    writer
        .call(|s| {
            common::add(s, "task", b"true", &[]);
            let failed = common::claim(s, "worker", "take");
            s.deliver_task(
                common::slave("worker", "failure"),
                &failed.binding,
                &swarmit::store::Outcome::Failure {
                    reason: "blocked ".repeat(256 * 1024),
                    help_request: Some("Can I continue?".into()),
                },
            )
        })
        .await
        .unwrap();
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let config = json!({"worker":{"program":"sh"}});
    let mut child = slave(dir.path(), &live, "next", config)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Observe the start of the large BLOCKED event, then stop reading.
    let mut logs = child.stderr.take().unwrap();
    timeout(Duration::from_secs(10), logs.read_exact(&mut [0; 1]))
        .await
        .unwrap()
        .unwrap();
    let pid = child.id().unwrap() as i32;
    assert!(pid > 0);
    // SAFETY: only the child process just launched receives SIGTERM.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    let result = timeout(Duration::from_secs(5), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(result.success());
    drop(logs);
    live.close().await;
    thread.shutdown().await.unwrap();
}

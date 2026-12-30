#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::*;
use common::{Clock, add, admin, claim, slave};
use swarmit::store::*;

#[tokio::test]
async fn reading_the_same_key_is_live_and_never_reserves_work() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let status = |who| {
        let mut cmd = client(dir.path(), &live.endpoint, who);
        cmd.args(["status", "--request-id", "view"]);
        cmd
    };
    let id = writer
        .call(|s| Ok(add(s, "work", b"null", &[])))
        .await
        .unwrap();
    failure(&mut status("worker"), "PermissionDenied").await;
    failure(
        status("member").args(["--project", "library"]),
        "PermissionDenied",
    )
    .await;
    failure(
        status("member").args(["--requirement", "missing"]),
        "unexpected argument '--requirement'",
    )
    .await;
    failure(
        app(dir.path()).arg("requirement"),
        "unrecognized subcommand 'requirement'",
    )
    .await;
    let first = json(&mut status("member")).await;
    assert_eq!(first["tasks"][0]["task_id"], id);
    assert_eq!(first["tasks"][0]["status"], "PENDING");
    assert!(!first["project_complete"].as_bool().unwrap());
    assert!(
        success(&mut status("member"))
            .await
            .contains("PENDING  Ready")
    );
    let take = writer
        .call(|s| Ok(claim(s, "worker", "claim")))
        .await
        .unwrap();
    assert_eq!(take.binding.task_id, id);
    assert_eq!(
        json(&mut status("member")).await["tasks"][0]["status"],
        "RUNNING"
    );
    writer
        .call(move |s| Ok(common::success(s, "worker", "done", &take, b"true")))
        .await
        .unwrap();
    let latest = json(&mut status("member")).await;
    assert_eq!(first["graph_version"], latest["graph_version"]);
    assert_eq!(latest["tasks"][0]["status"], "DONE");
    assert_eq!(latest["project_complete"], true);
    assert!(
        success(&mut status("member"))
            .await
            .contains("  COMPLETE  1/1 tasks done")
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn task_history_maps_splits_and_blocked_successors() {
    let (master, _, writer, thread) =
        support::setup(|| Ok(Clock::default().open(":memory:"))).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let (parent, child, expected) = writer
        .call(|s| {
            let label = "Original\n\x1b[31mpart";
            let proposal = ProposedTask {
                id: label.into(),
                name: None,
                task: NewTask {
                    payload: b"true".to_vec(),
                    depends_on: vec![],
                    scope: vec![],
                },
                options: Default::default(),
            };
            add(s, "task", b"true", &[]);
            let assignment = claim(s, "worker", "take");
            let parent = assignment.binding.task_id.clone();
            add(s, "wait", b"null", &[&parent]);
            let replaced = s.deliver_task(
                slave("worker", "replace"),
                &assignment.binding,
                &Outcome::Split {
                    tasks: vec![proposal],
                },
            )?;
            let child = replaced.replacements[label].clone();
            let part = claim(s, "worker", "part");
            s.deliver_task(
                slave("worker", "fail"),
                &part.binding,
                &Outcome::Failure {
                    reason: "private reason".into(),
                    help_request: Some("private question".into()),
                },
            )?;
            let deleted = add(s, "obsolete", b"[]", &[&child]);
            s.delete_task(admin("retire"), &deleted, None)?;
            let expected = s.project_status(Call {
                role: Role::Member,
                caller: "member",
                ..admin("expected")
            })?;
            Ok((parent, child, expected))
        })
        .await
        .unwrap();
    let member = || client(dir.path(), &live.endpoint, "member");
    let full = json(member().arg("status")).await;
    assert_eq!(full, serde_json::to_value(&expected).unwrap());
    let result = success(member().arg("status")).await;
    for message in [
        "0/2 tasks done",
        "FAILED  Needs help",
        r"Original\n\u{1b}[31mpart",
        "Task history",
        "DELETED",
        "REPLACED",
    ] {
        assert!(result.contains(message), "{message:?} absent from {result}");
    }
    for message in [
        format!("{parent}  version "),
        format!("Needs help  {child}"),
        format!("Waiting for {child}"),
        format!("DELETED  Depends on {child}"),
        format!("part -> {child}"),
    ] {
        assert!(
            result.contains(&message),
            "{message:?} absent from {result}"
        );
    }
    assert!(!result.contains("private"));
    assert!(!result.contains('\x1b'));
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn status_supports_current_only_incremental_cursor_and_wait() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();

    let (active_id, deleted_id) = writer
        .call(|s| {
            let active = add(s, "active", b"1", &[]);
            let retired = add(s, "retired", b"2", &[]);
            s.delete_task(admin("del"), &retired, None)?;
            Ok((active, retired))
        })
        .await
        .unwrap();

    // --current-only omits historical tasks and returns a cursor
    let cur =
        json(client(dir.path(), &live.endpoint, "member").args(["status", "--current-only"])).await;
    assert_eq!(cur["current_only"], true);
    assert_eq!(cur["delta"], false);
    let cursor = cur["cursor"].as_str().unwrap().to_owned();
    let ids: Vec<&str> = cur["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![active_id.as_str()]);
    assert!(!ids.contains(&deleted_id.as_str()));

    // --since with unchanged cursor returns empty delta
    let same = json(client(dir.path(), &live.endpoint, "member").args([
        "status",
        "--current-only",
        "--since",
        &cursor,
    ]))
    .await;
    assert_eq!(same["delta"], true);
    assert_eq!(same["cursor"], cursor);
    assert!(same["tasks"].as_array().unwrap().is_empty());

    // --wait times out cleanly when task remains pending
    let timed = json(client(dir.path(), &live.endpoint, "member").args([
        "status",
        "--wait",
        "--current-only",
        "--task",
        &active_id,
        "--timeout-ms",
        "120",
    ]))
    .await;
    assert_eq!(timed["timed_out"], true);
    assert_eq!(timed["project_complete"], false);

    // --wait wakes immediately when the watched task completes
    let writer_bg = writer.clone();
    let bg = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        writer_bg
            .call(|s| {
                let take = claim(s, "worker", "take");
                common::success(s, "worker", "done", &take, b"{\"ok\":true}");
                Ok(())
            })
            .await
            .unwrap();
    });
    let woken = json(client(dir.path(), &live.endpoint, "member").args([
        "status",
        "--wait",
        "--current-only",
        "--task",
        &active_id,
        "--timeout-ms",
        "5000",
    ]))
    .await;
    bg.await.unwrap();
    assert_eq!(woken["timed_out"], false);
    assert_eq!(woken["project_complete"], true);
    assert_eq!(woken["tasks"][0]["status"], "DONE");
    assert_ne!(woken["cursor"].as_str().unwrap(), cursor);

    // --wait --since <latest_cursor> --until-complete must still return immediately
    // when an existing FAILED task is already present (even on an empty delta).
    writer
        .call(|s| {
            let _ = add(s, "broken", b"3", &[]);
            let taken = claim(s, "worker", "take-broken");
            s.deliver_task(
                slave("worker", "fail-broken"),
                &taken.binding,
                &Outcome::Failure {
                    reason: "boom".into(),
                    help_request: Some("help".into()),
                },
            )?;
            Ok(())
        })
        .await
        .unwrap();
    let failed_cur =
        json(client(dir.path(), &live.endpoint, "member").args(["status", "--current-only"])).await;
    let failed_cursor = failed_cur["cursor"].as_str().unwrap().to_owned();
    let immediate = json(client(dir.path(), &live.endpoint, "member").args([
        "status",
        "--wait",
        "--current-only",
        "--since",
        &failed_cursor,
        "--until-complete",
        "--timeout-ms",
        "2000",
    ]))
    .await;
    assert_eq!(immediate["timed_out"], false);
    assert_eq!(immediate["cursor"], failed_cursor);

    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn activity_and_task_history_expose_slaves_and_all_attempts() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();

    let task_id = writer
        .call(|s| {
            let id = add(s, "flaky", b"{\"step\":1}", &[]);
            let first = claim(s, "worker", "c1");
            s.deliver_task(
                slave("worker", "f1"),
                &first.binding,
                &Outcome::Failure {
                    reason: "transient network timeout".into(),
                    help_request: None,
                },
            )?;
            let second = claim(s, "worker", "c2");
            assert_eq!(second.binding.task_id, id);
            Ok(id)
        })
        .await
        .unwrap();

    let summary =
        json(client(dir.path(), &live.endpoint, "member").args(["status", "--activity"])).await;
    assert_eq!(summary["active_leases"], 1);
    assert!(summary.get("slaves").is_none());

    failure(
        client(dir.path(), &live.endpoint, "member").args(["status", "--activity", "--details"]),
        "PermissionDenied",
    )
    .await;

    let detailed = json(client(dir.path(), &live.endpoint, "owner").args([
        "status",
        "--activity",
        "--details",
    ]))
    .await;
    assert_eq!(detailed["active_leases"], 1);
    let slaves = detailed["slaves"].as_array().unwrap();
    assert_eq!(slaves.len(), 1);
    assert_eq!(slaves[0]["holder"], "worker");
    assert_eq!(slaves[0]["task_id"], task_id);

    let hist =
        json(client(dir.path(), &live.endpoint, "owner").args(["task", "history", &task_id])).await;
    assert_eq!(hist["task_id"], task_id);
    let attempts = hist["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["attempt_no"], 2);
    assert!(attempts[0]["outcome"].is_null());
    assert_eq!(attempts[1]["attempt_no"], 1);
    assert_eq!(attempts[1]["outcome"], "FAILURE");
    assert_eq!(attempts[1]["reason"], "transient network timeout");

    let text_hist =
        success(client(dir.path(), &live.endpoint, "owner").args(["task", "history", &task_id]))
            .await;
    assert!(text_hist.contains("2 attempt(s)"));
    assert!(text_hist.contains("transient network timeout"));

    failure(
        client(dir.path(), &live.endpoint, "member").args(["task", "history", &task_id]),
        "PermissionDenied",
    )
    .await;

    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn persistent_cli_session_reuses_ssh_connection_and_handles_stdin_and_errors() {
    use std::process::Stdio;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (master, _, _, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();

    let mut cmd = client(dir.path(), &live.endpoint, "owner");
    cmd.arg("session")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();

    let ready: serde_json::Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(ready["ready"], true);

    // 1. Add a task piping JSON payload over stdin.
    stdin
        .write_all(
            br#"{"id":1,"argv":["task","add","--payload-file","-","--name","From Session","--json"],"stdin":"{\"n\":42}"}
"#,
        )
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let r1: serde_json::Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(r1["id"], 1);
    assert_eq!(r1["exit_code"], 0);
    let added: serde_json::Value = serde_json::from_str(r1["stdout"].as_str().unwrap()).unwrap();
    let task_id = added["task_id"].as_str().unwrap().to_owned();

    // 2. Query status and projects over the same persistent session.
    stdin
        .write_all(
            br#"{"id":2,"argv":["status","--current-only","--json"]}
{"id":3,"argv":["project","list","--json"]}
"#,
        )
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let mut replies = std::collections::HashMap::new();
    for _ in 0..2 {
        let msg: serde_json::Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        replies.insert(msg["id"].as_i64().unwrap(), msg);
    }
    assert_eq!(replies[&2]["exit_code"], 0);
    let st: serde_json::Value =
        serde_json::from_str(replies[&2]["stdout"].as_str().unwrap()).unwrap();
    assert_eq!(st["tasks"][0]["task_id"], task_id);

    assert_eq!(replies[&3]["exit_code"], 0);
    let proj: serde_json::Value =
        serde_json::from_str(replies[&3]["stdout"].as_str().unwrap()).unwrap();
    assert_eq!(proj["projects"][0]["project_id"], "survey");

    // 3. Structured JSON error returned cleanly without killing session.
    stdin
        .write_all(
            br#"{"id":4,"argv":["task","show","missing-id","--json"]}
"#,
        )
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let r4: serde_json::Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(r4["id"], 4);
    assert_eq!(r4["exit_code"], 1);
    let err: serde_json::Value = serde_json::from_str(r4["stderr"].as_str().unwrap()).unwrap();
    assert_eq!(err["error"]["code"], "MISSING_TASK");

    drop(stdin);
    let status = child.wait().await.unwrap();
    assert!(status.success());

    live.close().await;
    thread.shutdown().await.unwrap();
}

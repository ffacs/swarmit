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
        "MISSING_REQUIREMENT",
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
async fn selected_history_maps_splits_conflicts_and_blocked_successors() {
    let (master, _, writer, thread) =
        support::setup(|| Ok(Clock::default().open(":memory:"))).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let (id, other, parent, child, expected) = writer
        .call(|s| {
            let proposal = |label: &str| ProposedTask {
                id: label.into(),
                task: NewTask {
                    payload: b"true".to_vec(),
                    depends_on: vec![],
                    scope: vec![],
                },
            };
            let id = s
                .submit_requirement(admin("first"), "Original\n\x1b[31mgoal")?
                .requirement_id;
            let job = s.start_planning("survey")?.unwrap();
            s.adopt_plan(
                &job,
                &Plan {
                    tasks: vec![proposal("task")],
                    ..Default::default()
                },
            )?;
            let assignment = claim(s, "worker", "take");
            let parent = assignment.binding.task_id.clone();
            add(s, "wait", b"null", &[&parent]);
            let replaced = s.deliver_task(
                slave("worker", "replace"),
                &assignment.binding,
                &Outcome::Split {
                    tasks: vec![proposal("part")],
                },
            )?;
            let child = replaced.replacements["part"].clone();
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
            s.revise_requirement(admin("revise"), &id, 1, "Current goal")?;
            let other = s
                .submit_requirement(admin("second"), "Other goal")?
                .requirement_id;
            let job = s.start_maintenance("survey")?.unwrap();
            s.finish_maintenance(
                &job,
                Some(&MaintenanceProposal {
                    conflicts: vec![ConflictReport {
                        requirement_ids: vec![id.clone(), other.clone()],
                        question: "Which one?".into(),
                    }],
                    ..Default::default()
                }),
            )?;
            let expected = s.project_status(
                Call {
                    role: Role::Member,
                    caller: "member",
                    ..admin("expected")
                },
                Some(&id),
            )?;
            Ok((id, other, parent, child, expected))
        })
        .await
        .unwrap();
    let member = || client(dir.path(), &live.endpoint, "member");
    let args = ["status", "--requirement", &id];
    let full = json(member().args(args)).await;
    assert_eq!(full, serde_json::to_value(&expected).unwrap());
    let result = success(member().args(args)).await;
    for message in [
        "0/2 tasks done",
        "Needs a reply",
        "Current goal",
        r"Original\n\u{1b}[31mgoal",
        "Earlier versions",
        "Which one?",
        "Task history",
        "DELETED",
        "REPLACED",
    ] {
        assert!(result.contains(message), "{message:?} absent from {result}");
    }
    for message in [
        format!("Plan  {parent}"),
        format!("Current tasks  {child}"),
        format!("Waiting for {child}"),
        format!("DELETED  Depends on {child}"),
        format!("part -> {child}"),
        format!("{id} v2"),
        format!("{other} v1"),
    ] {
        assert!(
            result.contains(&message),
            "{message:?} absent from {result}"
        );
    }
    assert!(!result.contains("private"));
    assert!(!result.contains('\x1b'));
    assert!(!success(member().arg("status")).await.contains("Original"));
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn planning_diagnostics_and_retry_id_follow_current_permissions() {
    let clock = Clock::default();
    let start = clock.clone();
    let (master, auth, writer, thread) = support::setup(move || Ok(start.open(":memory:"))).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let id = writer
        .call(|s| s.submit_requirement(admin("first"), "Original"))
        .await
        .unwrap()
        .requirement_id;
    let status = || {
        let mut cmd = client(dir.path(), &live.endpoint, "owner");
        cmd.args(["status", "--requirement", &id, "--request-id", "read"]);
        cmd
    };
    for n in 0..3 {
        clock.set(n * 3000);
        writer
            .call(|s| {
                let job = s.start_planning("survey")?.unwrap();
                s.planning_failed(&job, PlanFailure::Execution("private error".into()))
            })
            .await
            .unwrap();
        if n < 2 {
            assert!(success(&mut status()).await.contains("Retry at "));
        }
    }
    let current = json(&mut status()).await;
    let failure_id = current["requirements"][0]["current"]["failure_id"]
        .as_str()
        .unwrap();
    let admin = success(&mut status()).await;
    assert!(
        admin.contains(failure_id)
            && admin.contains("private error")
            && admin.contains("PLAN_FAILED")
    );
    auth.replace(&support::config("member")).unwrap();
    let limited = json(&mut status()).await.to_string();
    assert!(
        !limited.contains("failure_id")
            && !limited.contains("last_error")
            && !limited.contains("private error")
    );
    let summary = success(&mut status()).await;
    assert!(
        summary.contains("Planning failed")
            && !summary.contains(failure_id)
            && !summary.contains("private error")
    );
    auth.replace(&support::config("admin")).unwrap();
    let retried = json(client(dir.path(), &live.endpoint, "owner").args([
        "requirement",
        "retry-planning",
        &id,
        "--expected-requirement-version",
        "1",
        "--failure-id",
        failure_id,
    ]))
    .await;
    assert_eq!(retried["state"], "PENDING_PLAN");
    assert!(!success(&mut status()).await.contains("Planning failed"));
    live.close().await;
    thread.shutdown().await.unwrap();
}

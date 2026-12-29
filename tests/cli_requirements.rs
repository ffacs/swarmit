#[path = "common/cli.rs"]
mod cli;
mod common;
#[path = "common/grpc.rs"]
mod grpc;
#[path = "common/service.rs"]
mod support;

use cli::*;
use std::fs;
use swarmit::store::{PlanFailure, Store};

#[tokio::test]
async fn revisions_preserve_text_ownership_and_the_original_receipt() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let user = |who| client(dir.path(), &live.endpoint, who);
    let first = "  第一步\r\n整理问卷  \n";
    let path = dir.path().join("goal.txt");
    fs::write(&path, first).unwrap();
    let submit = [
        "requirement",
        "submit",
        "--request-id",
        "original",
        "--goal-file",
    ];
    failure(
        user("worker").args(submit).arg("goal.txt"),
        "PermissionDenied",
    )
    .await;
    let saved = json(user("member").args(submit).arg("goal.txt")).await;
    let id = saved["requirement_id"].as_str().unwrap();
    assert_eq!(saved["requirement_version"], 1);
    assert_eq!(saved["state"], "PENDING_PLAN");
    let revise = [
        "requirement",
        "revise",
        id,
        "--expected-requirement-version",
        "1",
        "--goal=- Include quotes",
    ];
    failure(user("other").args(revise), "PermissionDenied").await;
    assert_eq!(
        success(user("member").args(revise)).await,
        format!("{id}  version 2  PENDING_PLAN\n")
    );
    failure(user("owner").args(revise), "STALE_REQUIREMENT").await;
    let admin = json(user("owner").args([
        "requirement",
        "revise",
        id,
        "--expected-requirement-version",
        "2",
        "--goal",
        "Count answers",
    ]))
    .await;
    assert_eq!(admin["requirement_version"], 3);
    let replay = json(
        user("member")
            .args(submit)
            .arg("-")
            .stdin(fs::File::open(&path).unwrap()),
    )
    .await;
    assert_eq!(saved, replay);
    fs::write(&path, first.trim()).unwrap();
    failure(
        user("member").args(submit).arg("goal.txt"),
        "REQUEST_CONFLICT",
    )
    .await;
    let selected = id.to_owned();
    let view = writer
        .call(move |s| s.project_status(common::admin("read"), Some(&selected)))
        .await
        .unwrap();
    assert_eq!(view.requirements.len(), 1);
    let history = &view.requirements[0].history;
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].goal, first);
    assert_eq!(history[1].goal, "- Include quotes");
    assert_eq!(history[2].author, "owner");
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn retry_requires_the_open_failure_and_replays_without_resetting_a_new_one() {
    let clock = common::Clock::default();
    let start = clock.clone();
    let (master, _, writer, thread) = support::setup(move || Ok(start.open(":memory:"))).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let user = |who| client(dir.path(), &live.endpoint, who);
    let saved = json(user("member").args(["requirement", "submit", "--goal=- Report"])).await;
    let id = saved["requirement_id"].as_str().unwrap();
    let mut previous = String::new();
    for cycle in 0..2 {
        for n in 0..3 {
            clock.set((cycle * 3 + n) * 3000);
            writer
                .call(|s| {
                    let job = s.start_planning("survey")?.unwrap();
                    s.planning_failed(&job, PlanFailure::Execution("invalid answer".into()))
                })
                .await
                .unwrap();
        }
        let view = writer
            .call(|s| s.project_status(common::admin("read"), None))
            .await
            .unwrap();
        assert_eq!(view.requirements[0].current.goal, "- Report");
        let failure_id = view.requirements[0].current.failure_id.as_ref().unwrap();
        let args = [
            "requirement",
            "retry-planning",
            id,
            "--expected-requirement-version",
            "1",
            "--failure-id",
        ];
        if cycle == 0 {
            previous = failure_id.clone();
            failure(
                user("member").args(args).arg(failure_id),
                "PermissionDenied",
            )
            .await;
        }
        let reopened = json(
            user("owner")
                .args(args)
                .args([&previous, "--request-id", "reopen"]),
        )
        .await;
        assert_eq!(saved, reopened);
        if cycle == 1 {
            assert_ne!(&previous, failure_id);
            failure(user("owner").args(args).arg(&previous), "STALE_FAILURE").await;
            let latest = writer
                .call(|s| s.project_status(common::admin("read"), None))
                .await
                .unwrap();
            assert_eq!(
                &latest.requirements[0].current.failure_id,
                &Some(failure_id.clone())
            );
        }
    }
    live.close().await;
    thread.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_or_empty_goals_cannot_create_requirements() {
    let (master, _, writer, thread) = support::setup(|| Store::open(":memory:")).await;
    let live = grpc::Running::start(master).await;
    let dir = tempfile::tempdir().unwrap();
    let input = || {
        let mut c = client(dir.path(), &live.endpoint, "member");
        c.args(["requirement", "submit"]);
        c
    };
    fs::write(dir.path().join("bytes"), [0xff, 0xfe]).unwrap();
    failure(input().args(["--goal-file", "bytes"]), "UTF-8").await;
    failure(input().args(["--goal", "  \n"]), "BLANK_GOAL").await;
    failure(
        input().args(["--goal", "goal", "--goal-file", "bytes"]),
        "--goal-file",
    )
    .await;
    failure(&mut input(), "--goal").await;
    let large = dir.path().join("large");
    let limit = swarmit::service::MAX_REQUEST_BYTES as u64;
    let file = fs::File::create(&large).unwrap();
    file.set_len(limit + 1).unwrap();
    failure(input().args(["--goal-file", "large"]), "goal exceeds").await;
    failure(
        input()
            .args(["--goal-file", "-"])
            .stdin(fs::File::open(&large).unwrap()),
        "goal exceeds",
    )
    .await;
    // The goal fits by itself, but its protobuf envelope does not.
    file.set_len(limit).unwrap();
    failure(input().args(["--goal-file", "large"]), "request exceeds").await;
    assert!(
        writer
            .call(|s| s.project_status(common::admin("read"), None))
            .await
            .unwrap()
            .requirements
            .is_empty()
    );
    live.close().await;
    thread.shutdown().await.unwrap();
}
